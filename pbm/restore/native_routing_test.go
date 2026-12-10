package restore

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func TestNativeRoutingDocumentBSONDecode(t *testing.T) {
	raw, err := bson.Marshal(bson.D{
		{Key: "_id", Value: "chunk"}, {Key: "shard", Value: "a"},
		{Key: "history", Value: bson.A{
			bson.D{{Key: "shard", Value: "a"}, {Key: "validAfter", Value: bson.Timestamp{T: 100, I: 1}}},
			bson.D{{Key: "shard", Value: "b"}, {Key: "validAfter", Value: bson.Timestamp{T: 90, I: 2}}},
		}},
		{Key: "min", Value: bson.D{{Key: "x", Value: int32(0)}}},
	})
	require.NoError(t, err)
	var doc bson.M
	require.NoError(t, bson.Unmarshal(raw, &doc))
	remapNativeRoutingDocument("chunks", doc, map[string]string{"a": "b", "b": "a"})
	require.Equal(t, "b", doc["shard"])
	history := doc["history"].(bson.A)
	require.Equal(t, "b", nativeRoutingTestMap(t, history[0])["shard"])
	require.Equal(t, "a", nativeRoutingTestMap(t, history[1])["shard"])
	require.Equal(t, bson.Timestamp{T: 100, I: 1}, nativeRoutingTestMap(t, history[0])["validAfter"])
	require.Equal(t, bson.M{"x": int32(0)}, nativeRoutingTestMap(t, doc["min"]))
	database := bson.M{"_id": "test", "primary": "a", "version": bson.M{"timestamp": bson.Timestamp{T: 99}}}
	remapNativeRoutingDocument("databases", database, map[string]string{"a": "b"})
	require.Equal(t, "b", database["primary"])
	require.Equal(t, bson.M{"timestamp": bson.Timestamp{T: 99}}, database["version"])
	placementBytes, err := bson.Marshal(bson.M{"nss": "test.items",
		"timestamp": bson.Timestamp{T: 100},
		"shards": bson.A{"a",
			"b",
			"retired"}})
	require.NoError(t, err)
	var placement bson.M
	require.NoError(t, bson.Unmarshal(placementBytes, &placement))
	remapNativeRoutingDocument("placementHistory", placement, map[string]string{"a": "b", "b": "a"})
	require.Equal(t, bson.A{"b", "a", "retired"}, placement["shards"])
	require.Equal(t, bson.Timestamp{T: 100}, placement["timestamp"])
	require.Equal(t, "test.items", placement["nss"])

}

// TestNativeRoutingRemapLive uses only an explicitly supplied disposable standalone fixture.
func TestNativeRoutingRemapLive(t *testing.T) {
	uri := os.Getenv("PBM_TEST_NATIVE_TOPOLOGY_URI")
	if uri == "" {
		t.Skip("requires isolated PBM_TEST_NATIVE_TOPOLOGY_URI standalone")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	defer client.Disconnect(context.Background())
	for _, coll := range []string{"shards", "databases", "chunks", "placementHistory"} {
		n, err := client.Database("config").Collection(coll).CountDocuments(ctx, bson.D{})
		require.NoError(t, err)
		require.Zero(t, n, "fixture config.%s must be empty", coll)
		defer client.Database("config").Collection(coll).DeleteMany(context.Background(), bson.D{})
	}
	defer client.Database("local").Collection("pbmNativeRouting").Drop(context.Background())
	config := client.Database("config")
	_, err = config.Collection("shards").InsertMany(ctx, []any{
		bson.M{"_id": "a", "host": "source-a/old:1", "tags": bson.A{"zone-a"}},
		bson.M{"_id": "b", "host": "source-b/old:2", "tags": bson.A{"zone-b"}},
	})
	require.NoError(t, err)
	_, err = config.Collection("databases").InsertOne(ctx, bson.M{"_id": "test", "primary": "a", "partitioned": true})
	require.NoError(t, err)
	_, err = config.Collection("chunks").InsertOne(ctx,
		bson.M{"_id": "chunk",
			"shard": "a",
			"min":   bson.M{"x": int32(0)},
			"history": bson.A{
				bson.M{"shard": "a", "validAfter": bson.Timestamp{T: 100}},
				bson.M{"shard": "b", "validAfter": bson.Timestamp{T: 90}},
			}})
	require.NoError(t, err)
	uuid := bson.Binary{Subtype: 4, Data: make([]byte, 16)}
	_, err = config.Collection("placementHistory").InsertOne(ctx,
		bson.M{"_id": "placement",
			"nss":       "test.items",
			"timestamp": bson.Timestamp{T: 100},
			"uuid":      uuid,
			"shards": bson.A{"a",
				"b"}})
	require.NoError(t, err)
	mapping := map[string]string{"a": "b", "b": "a"}
	shards := map[string]string{"a": "dest-a/new:1", "b": "dest-b/new:2"}
	require.ErrorContains(t,
		remapNativeRouting(ctx,
			client,
			mapping,
			map[string]string{"a": "only-one"}),
		"no destination")
	for attempt := 0; attempt < 3; attempt++ {
		require.NoError(t, remapNativeRouting(ctx, client, mapping, shards))
		for _, expected := range []struct {
			id,
			host,
			tag string
		}{{"a",
			shards["a"],
			"zone-b"},
			{"b",
				shards["b"],
				"zone-a"}} {
			var shard bson.M
			require.NoError(t, config.Collection("shards").FindOne(ctx, bson.M{"_id": expected.id}).Decode(&shard))
			require.Equal(t, expected.host, shard["host"])
			require.Equal(t, bson.A{expected.tag}, shard["tags"])
		}
		var placement bson.M
		require.NoError(t, config.Collection("placementHistory").FindOne(ctx, bson.M{"_id": "placement"}).Decode(&placement))
		require.Equal(t, bson.A{"b", "a"}, placement["shards"])
		require.Equal(t, "test.items", placement["nss"])
		require.Equal(t, bson.Timestamp{T: 100}, placement["timestamp"])
		require.Equal(t, uuid, placement["uuid"])
		var database, chunk bson.M
		require.NoError(t, config.Collection("databases").FindOne(ctx, bson.M{"_id": "test"}).Decode(&database))
		require.Equal(t, "b", database["primary"])
		require.Equal(t, true, database["partitioned"])
		require.NoError(t, config.Collection("chunks").FindOne(ctx, bson.M{"_id": "chunk"}).Decode(&chunk))
		require.Equal(t, "b", chunk["shard"])
		require.Equal(t, bson.M{"x": int32(0)}, nativeRoutingTestMap(t, chunk["min"]))
		history := chunk["history"].(bson.A)
		require.Equal(t, "b", nativeRoutingTestMap(t, history[0])["shard"])
		require.Equal(t, "a", nativeRoutingTestMap(t, history[1])["shard"])
		require.Equal(t, bson.Timestamp{T: 100}, nativeRoutingTestMap(t, history[0])["validAfter"])
	}
	// A fresh restore can inherit an earlier restore's local ledgers in its snapshot.
	_, err = config.Collection("shards").DeleteMany(ctx, bson.D{})
	require.NoError(t, err)
	_, err = config.Collection("shards").InsertMany(ctx, []any{
		bson.M{"_id": "a", "host": "source-a/old:1"}, bson.M{"_id": "b", "host": "source-b/old:2"},
	})
	require.NoError(t, err)
	_, err = config.Collection("databases").UpdateOne(ctx, bson.M{"_id": "test"}, bson.M{"$set": bson.M{"primary": "a"}})
	require.NoError(t, err)
	_, err = config.Collection("chunks").UpdateOne(ctx,
		bson.M{"_id": "chunk"},
		bson.M{"$set": bson.M{"shard": "a",
			"history": bson.A{bson.M{"shard": "a"},
				bson.M{"shard": "b"}}}})
	require.NoError(t, err)
	_, err = config.Collection("placementHistory").UpdateOne(ctx,
		bson.M{"_id": "placement"},
		bson.M{"$set": bson.M{"shards": bson.A{"a",
			"b"}}})
	require.NoError(t, err)
	for _, name := range []string{"pbmNativeTopology", "pbmNativeRecovery"} {
		_, err = client.Database("local").Collection(name).InsertOne(ctx, bson.M{"_id": "stale-test-record"})
		require.NoError(t, err)
		defer client.Database("local").Collection(name).Drop(context.Background())
	}
	require.NoError(t, resetNativeBookkeeping(ctx, client))
	for _, name := range []string{"pbmNativeRouting", "pbmNativeTopology", "pbmNativeRecovery"} {
		count, err := client.Database("local").Collection(name).CountDocuments(ctx, bson.D{})
		require.NoError(t, err)
		require.Zero(t, count, "fresh restore must clear inherited local.%s", name)
	}
	newMapping := map[string]string{"a": "c", "b": "d"}
	newShards := map[string]string{"c": "dest-c/new:3", "d": "dest-d/new:4"}
	for attempt := 0; attempt < 2; attempt++ {
		require.NoError(t, remapNativeRouting(ctx, client, newMapping, newShards))
		var chunk bson.M
		require.NoError(t, config.Collection("chunks").FindOne(ctx, bson.M{"_id": "chunk"}).Decode(&chunk))
		require.Equal(t, "c", chunk["shard"])
		history := chunk["history"].(bson.A)
		require.Equal(t, "c", nativeRoutingTestMap(t, history[0])["shard"])
		require.Equal(t, "d", nativeRoutingTestMap(t, history[1])["shard"])
	}
	t.Run("reject config.collections reshardingFields", func(t *testing.T) {
		coll := config.Collection("collections")
		_, err := coll.InsertOne(ctx,
			bson.M{"_id": "test.activeResharding",
				"reshardingFields": bson.M{"donorFields": bson.M{"recipientShardIds": bson.A{"a",
					"b"}}}})
		require.NoError(t, err)
		defer coll.DeleteOne(context.Background(), bson.M{"_id": "test.activeResharding"})
		require.ErrorContains(t, prepareNativeShardedTopology(ctx, client, mapping), "resharding")
	})
	for _, name := range []string{"rangeDeletions",
		"migrationCoordinators",
		"reshardingOperations",
		"system.sharding_ddl_coordinators"} {
		t.Run("reject "+name, func(t *testing.T) {
			coll := config.Collection(name)
			_, err := coll.InsertOne(ctx, bson.M{"_id": "unsupported-native-test"})
			require.NoError(t, err)
			defer coll.DeleteOne(context.Background(), bson.M{"_id": "unsupported-native-test"})
			require.ErrorContains(t, prepareNativeShardedTopology(ctx, client, mapping), name)
		})
	}
}

func nativeRoutingTestMap(t *testing.T, value any) bson.M {
	t.Helper()
	encoded, err := bson.Marshal(value)
	require.NoError(t, err)
	var result bson.M
	require.NoError(t, bson.Unmarshal(encoded, &result))
	return result
}
