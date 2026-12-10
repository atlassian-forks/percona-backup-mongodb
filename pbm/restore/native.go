package restore

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/percona/percona-backup-mongodb/pbm/backup"
	"github.com/percona/percona-backup-mongodb/pbm/ctrl"
	"github.com/percona/percona-backup-mongodb/pbm/defs"
	"github.com/percona/percona-backup-mongodb/pbm/errors"
	"github.com/percona/percona-backup-mongodb/pbm/log"
	"github.com/percona/percona-backup-mongodb/pbm/topo"
	"github.com/percona/percona-backup-mongodb/pbm/version"
)

const nativeStateFile = "pbm.native-recovery.json"

// nativeRecoveryState contains only local recovery inputs; MongoDB owns batch progress.
type nativeRecoveryState struct {
	Version      int
	Phase        string
	Name         string
	Target       bson.Timestamp
	DBPath       string
	Port         int
	Mongod       string
	Config       string
	RSConfig     *topo.RSConfig
	NodeInfo     *topo.NodeInfo
	Shards       map[string]string
	ConfigServer string
	RSMap        map[string]string
	Backup       *backup.BackupMeta
	ShardMap     map[string]string
}

func (r *PhysRestore) validateNativePITR(ctx context.Context, cmd *ctrl.RestoreCmd, target bson.Timestamp) error {
	if target.IsZero() || cmd.External || cmd.BackupName == "" {
		return errors.New("native replay requires a full physical backup and PITR target")
	}
	v, err := version.GetMongoVersion(ctx, r.node)
	if err != nil {
		return errors.Wrap(err, "native replay buildInfo")
	}
	if v.PSMDBVersion == "" || len(v.Version) < 2 || v.Version[0] != 8 || v.Version[1] != 0 {
		return errors.New("native replay requires Percona Server for MongoDB 8.0")
	}
	if r.nodeInfo.IsSharded() {
		configShard, err := topo.HasConfigShard(ctx, r.leadConn)
		if err != nil {
			return errors.Wrap(err, "native config-shard preflight")
		}
		if configShard {
			return errors.New("native replay does not yet support config shards")
		}
	}
	return r.normalizeNativeTopology()
}

// PBM getShardMap includes a synthetic config entry; config.shards does not.
func (r *PhysRestore) normalizeNativeTopology() error {
	if !r.nodeInfo.IsSharded() {
		return nil
	}
	if config, ok := r.shards["config"]; ok {
		r.cfgConn = config
		shards := make(map[string]string, len(r.shards)-1)
		for id, host := range r.shards {
			if id != "config" {
				shards[id] = host
			}
		}
		r.shards = shards
	}
	if r.cfgConn == "" || len(r.shards) == 0 {
		return errors.New("native restore requires config server and data-shard topology")
	}
	return nil
}

func (r *PhysRestore) patchNativePITR(ctx context.Context, target bson.Timestamp, ranges []oplogRange) error {
	defer r.stopNativeProcess()
	if r.bcp.Type != defs.PhysicalBackup {
		return errors.New("native replay supports full physical backups only")
	}
	if err := r.normalizeNativeTopology(); err != nil {
		return err
	}
	r.nativeShardMap = r.getShardMapping(r.bcp)
	// Preparation must truncate at the final target, before any replication recovery.
	snapshotTS := r.restoreTS
	r.restoreTS = target
	err := r.prepareData()
	r.restoreTS = snapshotTS
	if err != nil {
		return errors.Wrap(err, "prepare native recovery")
	}
	err = r.startMongo("--dbpath", r.dbpath,
		"--setParameter", "disableLogicalSessionCacheRefresh=true",
		"--setParameter", "allowDocumentsGreaterThanMaxUserSize=true")
	if err != nil {
		return err
	}
	c, err := r.nativeConnection(ctx)
	if err != nil {
		return err
	}
	stageErr := resetNativeBookkeeping(ctx, c)
	if stageErr == nil {
		stageErr = checkNativeDiskSpace(ctx, r.dbpath, ranges, snapshotTS, target)
	}
	if stageErr == nil {
		stageErr = stageNativeOplog(ctx, c, ranges, snapshotTS, target)
	}
	shutdownErr := r.shutdown(c)
	_ = c.Disconnect(ctx)
	if stageErr != nil {
		return errors.Wrap(stageErr, "stage native oplog")
	}
	if shutdownErr != nil {
		return shutdownErr
	}
	config, err := os.ReadFile(r.tmpConf.Name())
	if err != nil {
		return err
	}
	configPath := filepath.Join(r.dbpath, "pbm.native-recovery.yaml")
	err = writeNativeFile(configPath, config)
	if err != nil {
		return err
	}
	state := nativeRecoveryState{
		Version: 1, Phase: "recovering", Name: r.name, Target: target,
		DBPath: r.dbpath, Port: r.tmpPort, Mongod: r.mongod, Config: configPath,
		RSConfig: r.rsConf, NodeInfo: r.nodeInfo, Shards: r.shards, ConfigServer: r.cfgConn, RSMap: r.rsMap,
		Backup:   &backup.BackupMeta{Name: r.bcp.Name, Type: r.bcp.Type},
		ShardMap: r.nativeShardMap,
	}
	statePath := filepath.Join(r.dbpath, nativeStateFile)
	lock, err := lockNativeRecovery(statePath)
	if err != nil {
		return err
	}
	defer lock.Close()
	err = saveNativeState(statePath, &state)
	if err != nil {
		return err
	}
	r.nativeRecoverable = true
	err = runNativeRecovery(ctx, r, &state, statePath)
	return err
}

func writeNativeFile(name string, data []byte) error {
	f, err := os.CreateTemp(filepath.Dir(name), ".native-state-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	if err = f.Chmod(0600); err == nil {
		_, err = f.Write(data)
	}
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err = os.Rename(tmp, name); err != nil {
		return err
	}
	d, err := os.Open(filepath.Dir(name))
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
func saveNativeState(name string, s *nativeRecoveryState) error {
	data, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	return writeNativeFile(name, data)
}

func runNativeRecovery(ctx context.Context, r *PhysRestore, state *nativeRecoveryState, statePath string) error {
	defer r.stopNativeProcess()
	r.name, r.nativeTarget = state.Name, state.Target
	if state.Phase == "recovering" {
		err := r.startMongo("--dbpath", r.dbpath,
			"--setParameter", "recoverFromOplogAsStandalone=true",
			"--setParameter", "startupRecoveryForRestore=true",
			"--setParameter", "takeUnstableCheckpointOnShutdown=true",
			"--setParameter", "disableLogicalSessionCacheRefresh=true")
		if err != nil {
			return err
		}
		c, err := r.nativeConnection(ctx)
		if err != nil {
			return err
		}
		var last struct {
			TS bson.Timestamp `bson:"ts"`
		}
		err = c.Database("local").Collection("oplog.rs").FindOne(ctx, bson.D{}, lastOplogOptions()).Decode(&last)
		if err == nil && last.TS.Compare(state.Target) > 0 {
			err = errors.New("native oplog exceeds target")
		}
		var markers struct {
			AppliedThrough struct {
				TS bson.Timestamp `bson:"ts"`
			} `bson:"begin"`
		}
		if err == nil {
			err = c.Database("local").Collection("replset.minvalid").FindOne(ctx, bson.D{}).Decode(&markers)
			if err == nil && markers.AppliedThrough.TS != last.TS {
				err = errors.New("native recovery did not persist appliedThrough at the staged oplog endpoint")
			}
		}
		if err == nil && !r.nodeInfo.IsSharded() {
			var pending int64
			pending, err = c.Database("config").Collection("transactions").CountDocuments(ctx, bson.M{"state": "prepared"})
			if err == nil && pending != 0 {
				err = errors.New("target leaves prepared transactions without a replica-set coordinator; recovery state preserved")
			}
		}
		shutdownErr := r.shutdown(c)
		_ = c.Disconnect(context.Background())
		if err != nil {
			return err
		}
		if shutdownErr != nil {
			return shutdownErr
		}
		state.Phase = "finalizing"
		if err = saveNativeState(statePath, state); err != nil {
			return err
		}
	}
	if state.Phase == "finalizing" {
		if err := r.resetRS(); err != nil {
			return err
		}
		state.Phase = "ready"
		if err := saveNativeState(statePath, state); err != nil {
			return err
		}
	}
	r.log.Info("native local recovery ready at %v; start the restored replica set", state.Target)
	return nil
}

// ResumeNativeRecovery restarts a staged local restore without resetting MongoDB's recovery markers.
func ResumeNativeRecovery(statePath string, l log.LogEvent) error {
	data, err := os.ReadFile(statePath)
	if err != nil {
		return err
	}
	var s nativeRecoveryState
	if err = json.Unmarshal(data, &s); err != nil {
		return err
	}
	if s.Version != 1 || s.DBPath == "" || s.Mongod == "" || s.Config == "" ||
		s.RSConfig == nil || s.NodeInfo == nil || s.Backup == nil || s.Target.IsZero() {
		return errors.New("invalid native recovery state")
	}
	if s.NodeInfo.IsSharded() && s.ShardMap == nil {
		return errors.New("native sharded recovery state is missing resolved shard mapping")
	}
	if s.Phase != "recovering" && s.Phase != "finalizing" && s.Phase != "ready" {
		return errors.New("invalid native recovery phase")
	}
	lock, err := lockNativeRecovery(statePath)
	if err != nil {
		return err
	}
	defer lock.Close()
	latest, err := os.ReadFile(statePath)
	if err != nil {
		return err
	}
	if !bytes.Equal(data, latest) {
		return errors.New("native recovery state changed while acquiring lock; retry")
	}
	conn, err := net.Dial("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(s.Port)))
	if err == nil {
		conn.Close()
		return errors.New("native recovery port is in use; stop the existing process first")
	}
	conf, err := os.Open(s.Config)
	if err != nil {
		return err
	}
	defer conf.Close()
	r := &PhysRestore{
		nativePITR: true, dbpath: s.DBPath, tmpPort: s.Port, mongod: s.Mongod, tmpConf: conf,
		rsConf: s.RSConfig, nodeInfo: s.NodeInfo, shards: s.Shards, cfgConn: s.ConfigServer,
		rsMap: s.RSMap, bcp: s.Backup, log: l, nativeShardMap: s.ShardMap,
	}
	return runNativeRecovery(context.Background(), r, &s, statePath)
}

// Keep the recovery endpoint lookup identical to the source oplog ordering.
func lastOplogOptions() *options.FindOneOptionsBuilder {
	return options.FindOne().SetSort(bson.D{{Key: "$natural", Value: -1}})
}

func lockNativeRecovery(statePath string) (*os.File, error) {
	f, err := os.OpenFile(statePath+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, errors.Wrap(err, "native recovery already running")
	}
	return f, nil
}

func (r *PhysRestore) stopNativeProcess() {
	if r.nativeProcess == nil {
		return
	}
	_ = r.nativeProcess.Signal(syscall.SIGTERM)
	select {
	case <-r.nativeExited:
	case <-time.After(30 * time.Second):
		_ = r.nativeProcess.Kill()
		<-r.nativeExited
	}
	r.nativeProcess = nil
}

func checkNativeDiskSpace(ctx context.Context, dbpath string, ranges []oplogRange, from, to bson.Timestamp) error {
	var bytes uint64
	err := walkNativeRanges(ctx, ranges, func(raw bson.Raw) error {
		ts, e := nativeTimestamp(raw)
		if e != nil {
			return e
		}
		if ts.Compare(from) > 0 && ts.Compare(to) <= 0 {
			bytes += uint64(len(raw)) + 32
		}
		return nil
	})
	if err != nil {
		return err
	}
	var stat syscall.Statfs_t
	if err = syscall.Statfs(dbpath, &stat); err != nil {
		return err
	}
	// Reserve both oplog storage and journal/checkpoint headroom; index growth can require more.
	required := bytes*2 + 256*1024*1024
	if stat.Bavail*uint64(stat.Bsize) < required {
		return errors.Errorf("native staging needs at least %d free bytes plus index-build space", required)
	}
	return nil
}

func (r *PhysRestore) nativeConnection(ctx context.Context) (*mongo.Client, error) {
	uri := "mongodb://127.0.0.1:" + strconv.Itoa(r.tmpPort)
	opts := options.Client().ApplyURI(uri).SetServerSelectionTimeout(time.Second).SetConnectTimeout(time.Second)
	c, err := mongo.Connect(opts)
	if err != nil {
		return nil, err
	}
	for {
		select {
		case <-ctx.Done():
			c.Disconnect(context.Background())
			return nil, ctx.Err()
		case <-r.nativeExited:
			c.Disconnect(context.Background())
			return nil, errors.Errorf("native mongod exited; inspect %s", filepath.Join(r.dbpath, internalMongodLog))
		default:
		}
		if err = c.Ping(ctx, nil); err == nil {
			return c, nil
		}
		select {
		case <-ctx.Done():
		case <-r.nativeExited:
		case <-time.After(time.Second):
		}
	}
}
