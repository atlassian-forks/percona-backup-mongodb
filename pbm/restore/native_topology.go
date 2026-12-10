package restore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"

	"github.com/percona/percona-backup-mongodb/pbm/errors"
)

type nativeCoordinatorLedger struct {
	Original []string `bson:"original"`
	Target   []string `bson:"target"`
	Mapping  string   `bson:"mapping"`
}

// remapNativeCoordinators preserves durable decisions while replacing destination shard references.
func remapNativeCoordinators(ctx context.Context, c *mongo.Client, mapping map[string]string) error {
	if len(mapping) == 0 {
		return nil
	}
	coll := c.Database("config").Collection("transaction_coordinators")
	journal := true
	ledger := c.Database("local").Collection("pbmNativeTopology",
		options.Collection().SetWriteConcern(&writeconcern.WriteConcern{W: 1,
			Journal: &journal}))
	encoded, err := json.Marshal(mapping)
	if err != nil {
		return err
	}
	digest := sha256.Sum256(encoded)
	fingerprint := hex.EncodeToString(digest[:])
	cursor, err := coll.Find(ctx, bson.D{})
	if err != nil {
		return errors.Wrap(err, "read native transaction coordinators")
	}
	defer cursor.Close(ctx)
	for cursor.Next(ctx) {
		var doc struct {
			ID           bson.RawValue `bson:"_id"`
			Participants []string      `bson:"participants"`
		}
		if err = cursor.Decode(&doc); err != nil {
			return errors.Wrap(err, "decode native transaction coordinator")
		}
		key := bson.D{{Key: "kind", Value: "coordinator"}, {Key: "id", Value: doc.ID}}
		var saved nativeCoordinatorLedger
		err = ledger.FindOne(ctx, bson.M{"_id": key}).Decode(&saved)
		if errors.Is(err, mongo.ErrNoDocuments) {
			var participants []string
			participants, err = nativeCoordinatorRemap(doc.Participants, mapping)
			if err != nil {
				return err
			}
			if participants == nil {
				continue
			}
			insert := bson.M{"original": doc.Participants, "target": participants, "mapping": fingerprint}
			err = ledger.FindOneAndUpdate(ctx,
				bson.M{"_id": key},
				bson.M{"$setOnInsert": insert},
				options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After)).Decode(&saved)
		}
		if err != nil {
			return errors.Wrap(err, "persist native coordinator remapping ledger")
		}
		if saved.Mapping != fingerprint {
			return errors.New("native coordinator already has a different participant mapping")
		}
		if slices.Equal(doc.Participants, saved.Target) {
			continue
		}
		if !slices.Equal(doc.Participants, saved.Original) {
			return errors.New("native transaction coordinator participants differ from remapping ledger")
		}
		filter := bson.D{{Key: "_id", Value: doc.ID}, {Key: "participants", Value: saved.Original}}
		update := bson.M{"$set": bson.M{"participants": saved.Target}}

		result, err := coll.UpdateOne(ctx, filter, update)
		if err != nil {
			return errors.Wrap(err, "remap native transaction participants")
		}
		if result.MatchedCount != 1 {
			return errors.New("native transaction coordinator changed during remapping")
		}
	}
	return errors.Wrap(cursor.Err(), "scan native transaction coordinators")
}

func nativeCoordinatorRemap(participants []string, mapping map[string]string) ([]string, error) {
	result := make([]string, len(participants))
	changed := false
	seen := make(map[string]struct{}, len(participants))
	for i, participant := range participants {
		result[i] = participant
		if replacement, ok := mapping[participant]; ok {
			if replacement == "" {
				return nil, errors.New("native coordinator mapping has an empty destination shard")
			}
			result[i] = replacement
			changed = changed || replacement != participant
		}
		if _, exists := seen[result[i]]; exists {
			return nil, errors.New("native coordinator mapping merges distinct participants")
		}
		seen[result[i]] = struct{}{}
	}
	if !changed {
		return nil, nil
	}
	return result, nil
}
