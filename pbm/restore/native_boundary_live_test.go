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

// TestNativeCoordinatorBoundaryLive requires a disposable writable standalone fixture.
func TestNativeCoordinatorBoundaryLive(t *testing.T) {
	uri := os.Getenv("PBM_TEST_NATIVE_TOPOLOGY_URI")
	if uri == "" {
		t.Skip("requires isolated PBM_TEST_NATIVE_TOPOLOGY_URI standalone")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	require.NoError(t, err)
	defer client.Disconnect(context.Background())
	coll := client.Database("config").Collection("transaction_coordinators")
	count, err := coll.CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	require.Zero(t, count, "fixture coordinator collection must be empty")
	defer coll.DeleteMany(context.Background(), bson.D{})
	target := bson.Timestamp{T: 100, I: 7}
	_, err = coll.InsertMany(ctx, []any{
		bson.M{"_id": "commit",
			"participants": bson.A{"a",
				"b"},
			"decision": bson.D{{Key: "decision",
				Value: "commit"},
				{Key: "commitTimestamp",
					Value: target}},
			"affectedNamespaces": bson.A{"test.items"}},
		bson.M{"_id": "abort",
			"participants": bson.A{"a",
				"b"},
			"decision": bson.D{{Key: "decision",
				Value: "abort"},
				{Key: "abortStatus",
					Value: bson.D{{Key: "code",
						Value: int32(251)},
						{Key: "errmsg",
							Value: "original reason"}}}}},
		bson.M{"_id": "pending", "participants": bson.A{"a", "b"}, "opaque": "preserved"},
	})
	require.NoError(t, err)
	original := make(map[string]bson.Raw)
	for _, id := range []string{"commit", "abort", "pending"} {
		var doc bson.Raw
		require.NoError(t, coll.FindOne(ctx, bson.M{"_id": id}).Decode(&doc))
		original[id] = doc
	}
	for attempt := 0; attempt < 2; attempt++ {
		require.NoError(t, sealNativeCoordinatorBoundary(ctx, client, target))
		for _, id := range []string{"commit", "abort"} {
			var doc bson.Raw
			require.NoError(t, coll.FindOne(ctx, bson.M{"_id": id}).Decode(&doc))
			require.Equal(t, original[id], doc, "existing native %s decision must remain byte-for-byte intact", id)
		}
		var pending bson.Raw
		require.NoError(t, coll.FindOne(ctx, bson.M{"_id": "pending"}).Decode(&pending))
		for _, field := range []string{"_id", "participants", "opaque"} {
			require.Equal(t, original["pending"].Lookup(field), pending.Lookup(field))
		}
		decision := pending.Lookup("decision").Document()
		require.Equal(t, "abort", decision.Lookup("decision").StringValue())
		require.Equal(t, int32(251), decision.Lookup("abortStatus").Document().Lookup("code").Int32())
	}
	_, err = coll.InsertMany(ctx, []any{
		bson.M{"_id": "future",
			"participants": bson.A{"a",
				"b"},
			"decision": bson.D{{Key: "decision",
				Value: "commit"},
				{Key: "commitTimestamp",
					Value: bson.Timestamp{T: 100,
						I: 8}}}},
		bson.M{"_id": "still-pending", "participants": bson.A{"a", "b"}},
	})
	require.NoError(t, err)
	require.ErrorContains(t, sealNativeCoordinatorBoundary(ctx, client, target), "exceeds target")
	var rejected bson.Raw
	require.NoError(t, coll.FindOne(ctx, bson.M{"_id": "still-pending"}).Decode(&rejected))
	require.Zero(t,
		rejected.Lookup("decision").Type,
		"invalid future decision must reject before sealing any pending coordinator")
}
