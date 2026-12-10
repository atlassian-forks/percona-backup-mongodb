package restore

import (
	"context"
	"maps"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"

	"github.com/percona/percona-backup-mongodb/pbm/errors"
)

// A local marker survives topology reset and binds post-startup checks to staged inputs.
type nativeClusterMarker struct {
	Name         string            `bson:"name"`
	Target       bson.Timestamp    `bson:"target"`
	RSName       string            `bson:"rsName"`
	ConfigServer string            `bson:"configServer"`
	Shards       map[string]string `bson:"shards"`
}

func (r *PhysRestore) writeNativeMarker(ctx context.Context, c *mongo.Client) error {
	marker := nativeClusterMarker{Name: r.name, Target: r.nativeTarget, RSName: r.rsConf.ID,
		ConfigServer: r.cfgConn, Shards: r.shards}
	if marker.Name == "" || marker.Target.IsZero() || len(marker.Shards) == 0 || marker.ConfigServer == "" {
		return errors.New("incomplete native sharded recovery identity")
	}
	coll := c.Database("local").Collection("pbmNativeRecovery",
		options.Collection().SetWriteConcern(writeconcern.Journaled()))
	_, err := coll.ReplaceOne(
		ctx, bson.M{"_id": "ready"}, marker, options.Replace().SetUpsert(true))
	return errors.Wrap(err, "persist native local readiness marker")
}

func readNativeMarker(ctx context.Context, c *mongo.Client) (nativeClusterMarker, error) {
	var marker nativeClusterMarker
	err := c.Database("local").Collection("pbmNativeRecovery").FindOne(ctx, bson.M{"_id": "ready"}).Decode(&marker)
	return marker, errors.Wrap(err, "read native local readiness marker")
}

func validateNativeMarker(marker, expected nativeClusterMarker, rsName string) error {
	if marker.Name == "" || marker.Name != expected.Name || marker.Target.IsZero() || marker.Target != expected.Target ||
		marker.RSName != rsName || marker.ConfigServer != expected.ConfigServer ||
		!maps.Equal(marker.Shards, expected.Shards) {
		return errors.Errorf("replica set %s native restore identity, target or topology mismatch", rsName)
	}
	return nil
}
