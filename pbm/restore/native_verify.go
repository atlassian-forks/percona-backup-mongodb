package restore

import (
	"context"
	"net"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"

	"github.com/percona/percona-backup-mongodb/pbm/errors"
)

type nativeReplicaSetAddress struct {
	name  string
	hosts []string
}

func parseNativeReplicaSetAddress(value string) (nativeReplicaSetAddress, error) {
	name, seeds, ok := strings.Cut(value, "/")
	if !ok || name == "" || strings.ContainsAny(name, ", \t\r\n") || strings.Contains(seeds, "/") {
		return nativeReplicaSetAddress{}, errors.New("expected replica-set-name/host[:port],...")
	}
	result := nativeReplicaSetAddress{name: name}
	seen := make(map[string]bool)
	for _, seed := range strings.Split(seeds, ",") {
		if seed == "" || strings.ContainsAny(seed, " \t\r\n") {
			return nativeReplicaSetAddress{}, errors.New("empty or invalid replica set seed")
		}
		host, port, err := net.SplitHostPort(seed)
		if err != nil {
			if strings.Contains(seed, ":") {
				return nativeReplicaSetAddress{}, errors.Wrap(err, "invalid replica set seed")
			}
			host, port = seed, "27017"
		}
		if host == "" || port == "" {
			return nativeReplicaSetAddress{}, errors.New("empty replica set host or port")
		}
		portNumber, err := strconv.Atoi(port)
		if err != nil || portNumber < 1 || portNumber > 65535 {
			return nativeReplicaSetAddress{}, errors.New("invalid replica set port")
		}
		seed = net.JoinHostPort(host, port)
		if !seen[seed] {
			result.hosts = append(result.hosts, seed)
			seen[seed] = true
		}
	}
	return result, nil
}

// VerifyNativeCluster waits for native distributed transaction recovery on an isolated restored cluster.
func VerifyNativeCluster(ctx context.Context, uri, restoreName string) error {
	if restoreName == "" {
		return errors.New("native cluster verification requires a restore name")
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		return errors.New("native cluster verification requires a context deadline")
	}
	router, err := mongo.Connect(options.Client().ApplyURI(uri).SetServerSelectionTimeout(time.Until(deadline)))
	if err != nil {
		return errors.Wrap(err, "connect to restored mongos")
	}
	defer router.Disconnect(context.Background())
	var hello struct {
		Msg string `bson:"msg"`
	}
	err = router.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello)
	if err != nil {
		return errors.Wrap(err, "restored router hello")
	}
	if hello.Msg != "isdbgrid" {
		return errors.New("native cluster verification requires a mongos URI")
	}
	var cmdline struct {
		Parsed struct {
			Sharding struct {
				ConfigDB string `bson:"configDB"`
			} `bson:"sharding"`
		} `bson:"parsed"`
	}
	err = router.Database("admin").RunCommand(ctx, bson.D{{Key: "getCmdLineOpts", Value: 1}}).Decode(&cmdline)
	if err != nil {
		return errors.Wrap(err, "read restored config server address")
	}
	config, err := parseNativeReplicaSetAddress(cmdline.Parsed.Sharding.ConfigDB)
	if err != nil {
		return errors.Wrap(err, "parse restored config server address")
	}
	var shards struct {
		Shards []struct {
			ID   string `bson:"_id"`
			Host string `bson:"host"`
		} `bson:"shards"`
	}
	err = router.Database("admin").RunCommand(ctx, bson.D{{Key: "listShards", Value: 1}}).Decode(&shards)
	if err != nil {
		return errors.Wrap(err, "list restored shards")
	}
	if len(shards.Shards) == 0 {
		return errors.New("restored cluster has no shards")
	}
	sets := []nativeReplicaSetAddress{config}
	names := map[string][]string{config.name: config.hosts}
	for _, shard := range shards.Shards {
		if shard.ID == "" {
			return errors.New("restored shard has no identity")
		}
		address, err := parseNativeReplicaSetAddress(shard.Host)
		if err != nil {
			return errors.Wrapf(err, "parse restored shard %s", shard.ID)
		}
		if existing, ok := names[address.name]; ok {
			a, b := slices.Clone(existing), slices.Clone(address.hosts)
			slices.Sort(a)
			slices.Sort(b)
			if !slices.Equal(a, b) {
				return errors.Errorf("conflicting addresses for replica set %s", address.name)
			}
		} else {
			sets = append(sets, address)
			names[address.name] = address.hosts
		}
	}
	clients := make([]*mongo.Client, 0, len(sets))
	defer func() {
		for _, client := range clients {
			client.Disconnect(context.Background())
		}
	}()
	var expected nativeClusterMarker
	for _, set := range sets {
		client, err := mongo.Connect(options.Client().ApplyURI(uri).
			SetHosts(set.hosts).SetReplicaSet(set.name).SetDirect(false).
			SetReadPreference(readpref.Primary()).SetServerSelectionTimeout(time.Until(deadline)))
		if err != nil {
			return errors.Wrapf(err, "connect to restored replica set %s", set.name)
		}
		clients = append(clients, client)
		var primary struct {
			Primary bool   `bson:"isWritablePrimary"`
			SetName string `bson:"setName"`
		}
		err = client.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&primary)
		if err != nil {
			return errors.Wrapf(err, "restored replica set %s unavailable", set.name)
		}
		if !primary.Primary || primary.SetName != set.name {
			return errors.Errorf("restored replica set %s has no selected primary", set.name)
		}
		marker, err := readNativeMarker(ctx, client)
		if err != nil {
			return errors.Wrapf(err, "replica set %s", set.name)
		}
		if len(clients) == 1 {
			expected = marker
			if expected.Name != restoreName || len(expected.Shards) != len(shards.Shards) {
				return errors.New("config server native restore name or expected topology mismatch")
			}
			expectedConfig, err := parseNativeReplicaSetAddress(expected.ConfigServer)
			if err != nil || expectedConfig.name != config.name {
				return errors.New("config server native topology mismatch")
			}
			for _, shard := range shards.Shards {
				if expected.Shards[shard.ID] != shard.Host {
					return errors.Errorf("unexpected restored shard %s", shard.ID)
				}
			}
		}
		if err = validateNativeMarker(marker, expected, set.name); err != nil {
			return err
		}
		err = nativeMajorityBarrier(ctx, client)
		if err != nil {
			return errors.Wrapf(err, "restored replica set %s majority barrier", set.name)
		}
	}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		var pending int64
		for i, client := range clients {
			prepared, err := client.Database("config").Collection("transactions").CountDocuments(ctx,
				bson.D{{Key: "state", Value: "prepared"}})
			if err != nil {
				return errors.Wrapf(err, "read prepared transactions on %s", sets[i].name)
			}
			coordinators, err := client.Database("config").Collection("transaction_coordinators").CountDocuments(ctx, bson.D{})
			if err != nil {
				return errors.Wrapf(err, "read transaction coordinators on %s", sets[i].name)
			}
			pending += prepared + coordinators
		}
		if pending == 0 {
			for i, client := range clients {
				if err := nativeMajorityBarrier(ctx, client); err != nil {
					return errors.Wrapf(err, "durable completion on %s", sets[i].name)
				}
			}
			return nil
		}
		select {
		case <-ctx.Done():
			return errors.Wrapf(ctx.Err(), "native cluster recovery still has %d prepared/coordinator records", pending)
		case <-ticker.C:
		}
	}
}

func nativeMajorityBarrier(ctx context.Context, client *mongo.Client) error {
	return client.Database("admin").RunCommand(ctx, bson.D{
		{Key: "appendOplogNote", Value: 1},
		{Key: "data", Value: bson.D{{Key: "pbmNativeRecoveryVerification", Value: true}}},
		{Key: "writeConcern", Value: bson.D{{Key: "w", Value: "majority"}, {Key: "j", Value: true}}},
	}).Err()
}
