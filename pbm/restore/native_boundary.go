package restore

import (
	"context"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"

	"github.com/percona/percona-backup-mongodb/pbm/errors"
)

// sealNativeCoordinatorBoundary prevents coordinator failover from making a new commit
// decision after the restore target. MongoDB still delivers decisions and resolves participants.
func sealNativeCoordinatorBoundary(ctx context.Context, c *mongo.Client, target bson.Timestamp) error {
	coll := c.Database("config").Collection("transaction_coordinators",
		options.Collection().SetWriteConcern(writeconcern.Journaled()))
	cur, err := coll.Find(ctx, bson.M{"decision": bson.M{"$exists": true}})
	if err != nil {
		return err
	}
	defer cur.Close(ctx)
	for cur.Next(ctx) {
		var doc struct {
			Decision bson.Raw `bson:"decision"`
		}
		if err = cur.Decode(&doc); err != nil {
			return err
		}
		if err = validateNativeCoordinatorDecision(doc.Decision, target); err != nil {
			return err
		}
	}
	if err = cur.Err(); err != nil {
		return err
	}
	// A persisted participant list precedes sending prepare. For recovered 2PC, the
	// coordinator document is consequently available even if no participant has committed.
	// $exists makes this idempotent and preserves every decision present at the cutoff.
	_, err = coll.UpdateMany(ctx, bson.M{"decision": bson.M{"$exists": false}}, bson.M{"$set": bson.M{
		"decision": bson.D{
			{Key: "decision", Value: "abort"},
			{Key: "abortStatus", Value: bson.D{
				{Key: "code", Value: int32(251)}, {Key: "codeName", Value: "NoSuchTransaction"},
				{Key: "errmsg", Value: "PBM native PITR: no durable coordinator decision at restore target"},
			}},
		},
	}})
	return errors.Wrap(err, "seal native transaction boundary")
}

func validateNativeCoordinatorDecision(decision bson.Raw, target bson.Timestamp) error {
	kind, ok := decision.Lookup("decision").StringValueOK()
	if !ok {
		return errors.New("invalid native coordinator decision")
	}
	switch kind {
	case "abort":
		return nil
	case "commit":
		seconds, increment, ok := decision.Lookup("commitTimestamp").TimestampOK()
		ts := bson.Timestamp{T: seconds, I: increment}
		if !ok || ts.IsZero() || ts.Compare(target) > 0 {
			return errors.New("native coordinator commit timestamp exceeds target or is invalid")
		}
		return nil
	default:
		return errors.Errorf("unknown native coordinator decision %q", kind)
	}
}
