package restore

import (
	"context"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"

	"github.com/percona/percona-backup-mongodb/pbm/errors"
)

// nativeRoutingLedger saves canonical destinations before mutating native routing records.
func nativeRoutingLedger(c *mongo.Client) *mongo.Collection {
	return c.Database("local").Collection("pbmNativeRouting",
		options.Collection().SetWriteConcern(writeconcern.Journaled()))
}

func remapNativeRouting(ctx context.Context, c *mongo.Client, mapping, shards map[string]string) error {
	ledger := nativeRoutingLedger(c)
	var saved struct {
		Docs []bson.M `bson:"docs"`
	}
	err := ledger.FindOne(ctx, bson.M{"_id": "shards"}).Decode(&saved)
	if errors.Is(err, mongo.ErrNoDocuments) {
		cur, e := c.Database("config").Collection("shards").Find(ctx, bson.D{})
		if e != nil {
			return e
		}
		var docs []bson.M
		e = cur.All(ctx, &docs)
		if e != nil {
			return e
		}
		for _, doc := range docs {
			source, ok := doc["_id"].(string)
			if !ok {
				return errors.New("invalid native shard ID")
			}
			target := source
			if mapped, ok := mapping[source]; ok {
				target = mapped
			}
			host, ok := shards[target]
			if !ok {
				return errors.Errorf("no destination for source shard %s", source)
			}
			doc["_id"], doc["host"] = target, host
		}
		if len(docs) != len(shards) {
			return errors.New("native restore requires the same source and destination shard count")
		}
		_, e = ledger.UpdateOne(ctx, bson.M{"_id": "shards"},
			bson.M{"$setOnInsert": bson.M{"docs": docs}}, options.UpdateOne().SetUpsert(true))
		if e != nil {
			return e
		}
		err = ledger.FindOne(ctx, bson.M{"_id": "shards"}).Decode(&saved)
	}
	if err != nil {
		return err
	}
	// The complete shard list is small; replaying the saved list is safe even for renamed IDs and swaps.
	if _, err = c.Database("config").Collection("shards").DeleteMany(ctx, bson.D{}); err != nil {
		return err
	}
	if len(saved.Docs) > 0 {
		docs := make([]any, len(saved.Docs))
		for i, d := range saved.Docs {
			docs[i] = d
		}
		if _, err = c.Database("config").Collection("shards").InsertMany(ctx, docs); err != nil {
			return err
		}
	}
	for _, name := range []string{"databases", "chunks", "placementHistory"} {
		coll := c.Database("config").Collection(name)
		cur, e := coll.Find(ctx, bson.D{})
		if e != nil {
			return e
		}
		for cur.Next(ctx) {
			var doc bson.M
			if e = cur.Decode(&doc); e != nil {
				cur.Close(ctx)
				return e
			}
			key := bson.D{{Key: "kind", Value: name}, {Key: "id", Value: doc["_id"]}}
			var entry struct {
				Document bson.M `bson:"document"`
			}
			e = ledger.FindOne(ctx, bson.M{"_id": key}).Decode(&entry)
			if errors.Is(e, mongo.ErrNoDocuments) {
				remapNativeRoutingDocument(name, doc, mapping)
				_, e = ledger.UpdateOne(ctx, bson.M{"_id": key},
					bson.M{"$setOnInsert": bson.M{"document": doc}}, options.UpdateOne().SetUpsert(true))
				if e == nil {
					e = ledger.FindOne(ctx, bson.M{"_id": key}).Decode(&entry)
				}
			}
			if e != nil {
				cur.Close(ctx)
				return e
			}
			_, e = coll.ReplaceOne(ctx, bson.M{"_id": doc["_id"]}, entry.Document)
			if e != nil {
				cur.Close(ctx)
				return e
			}
		}
		e = cur.Err()
		cur.Close(ctx)
		if e != nil {
			return e
		}
	}
	return nil
}

func remapNativeRoutingDocument(kind string, doc bson.M, mapping map[string]string) {
	if kind == "placementHistory" {
		if shards, ok := doc["shards"].(bson.A); ok {
			for i, item := range shards {
				if old, ok := item.(string); ok {
					if target, ok := mapping[old]; ok {
						shards[i] = target
					}
				}
			}
		}
		return
	}
	field := "shard"
	if kind == "databases" {
		field = "primary"
	}
	if old, ok := doc[field].(string); ok {
		if target, ok := mapping[old]; ok {
			doc[field] = target
		}
	}
	if history, ok := doc["history"].(bson.A); ok {
		for i, item := range history {
			switch h := item.(type) {
			case bson.M:
				if old, ok := h["shard"].(string); ok {
					if target, ok := mapping[old]; ok {
						h["shard"] = target
					}
				}
			case bson.D:
				for j, field := range h {
					if field.Key == "shard" {
						if old, ok := field.Value.(string); ok {
							if target, ok := mapping[old]; ok {
								h[j].Value = target
							}
						}
					}
				}
				history[i] = h
			}
		}
	}
}

func prepareNativeShardedTopology(ctx context.Context, c *mongo.Client, mapping map[string]string) error {
	if len(mapping) > 0 {
		n, err := c.Database("config").Collection("collections").CountDocuments(ctx,
			bson.M{"reshardingFields": bson.M{"$exists": true}})
		if err != nil {
			return err
		}
		if n > 0 {
			return errors.New("native shard remapping requires no config.collections reshardingFields")
		}
		// These live protocols contain additional shard references that this MVP does not rewrite.
		for _, name := range []string{
			"reshardingOperations", "localReshardingOperations.donor", "localReshardingOperations.recipient",
			"migrationCoordinators", "migrations", "rangeDeletions",
			"system.sharding_ddl_coordinators", "sharding_ddl_coordinators",
		} {
			n, err := c.Database("config").Collection(name).CountDocuments(ctx, bson.D{})
			if err != nil {
				return err
			}
			if n > 0 {
				return errors.Errorf("native shard remapping requires no active config.%s records", name)
			}
		}
	}
	return remapNativeCoordinators(ctx, c, mapping)
}

// resetNativeBookkeeping discards records inherited from an earlier restore's backup.
// Call only during fresh staging, before publishing restartable recovery state.
func resetNativeBookkeeping(ctx context.Context, c *mongo.Client) error {
	for _, name := range []string{"pbmNativeRouting", "pbmNativeTopology", "pbmNativeRecovery"} {
		_, err := c.Database("local").Collection(name).DeleteMany(ctx, bson.D{})
		if err != nil {
			return errors.Wrapf(err, "clear inherited local.%s", name)
		}
	}
	return nil
}
