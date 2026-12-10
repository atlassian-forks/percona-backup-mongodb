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

func TestNativeCoordinatorParticipantTransform(t *testing.T) {
	for _, tc := range []struct {
		name         string
		participants []string
		mapping      map[string]string
		want         []string
		wantErr      string
	}{
		{"swap", []string{"a", "b", "c"}, map[string]string{"a": "b", "b": "a"}, []string{"b", "a", "c"}, ""},
		{"identity", []string{"a"}, map[string]string{"a": "a"}, nil, ""},
		{"unrelated", []string{"a"}, map[string]string{"b": "c"}, nil, ""},
		{"colliding target", []string{"a", "b"}, map[string]string{"a": "b"}, nil, "merges distinct"},
		{"empty target", []string{"a"}, map[string]string{"a": ""}, nil, "empty destination"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			original := append([]string(nil), tc.participants...)
			got, err := nativeCoordinatorRemap(tc.participants, tc.mapping)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.want, got)
			}
			require.Equal(t, original, tc.participants, "source participant array must remain unchanged")
		})
	}
}

// TestNativeCoordinatorRemapLive requires an isolated writable standalone fixture.
func TestNativeCoordinatorRemapLive(t *testing.T) {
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
	ledger := client.Database("local").Collection("pbmNativeTopology")
	id := bson.D{{Key: "lsid", Value: bson.D{{Key: "id", Value: bson.NewObjectID()}}}, {Key: "txnNumber", Value: int64(7)}}
	key := bson.D{{Key: "kind", Value: "coordinator"}, {Key: "id", Value: id}}
	defer coll.DeleteOne(context.Background(), bson.M{"_id": id})
	defer ledger.DeleteOne(context.Background(), bson.M{"_id": key})
	decision := bson.D{{Key: "decision", Value: "commit"}, {Key: "commitTimestamp", Value: bson.Timestamp{T: 100, I: 9}}}
	_, err = coll.InsertOne(ctx,
		bson.D{{Key: "_id",
			Value: id},
			{Key: "participants",
				Value: bson.A{"a",
					"b"}},
			{Key: "decision",
				Value: decision},
			{Key: "affectedNamespaces",
				Value: bson.A{"test.items"}}})
	require.NoError(t, err)
	var original bson.Raw
	require.NoError(t, coll.FindOne(ctx, bson.M{"_id": id}).Decode(&original))
	mapping := map[string]string{"a": "b", "b": "a"}
	for attempt := 0; attempt < 2; attempt++ {
		require.NoError(t, remapNativeCoordinators(ctx, client, mapping))
		var got bson.Raw
		require.NoError(t, coll.FindOne(ctx, bson.M{"_id": id}).Decode(&got))
		var doc struct {
			Participants []string `bson:"participants"`
		}
		require.NoError(t, bson.Unmarshal(got, &doc))
		require.Equal(t, []string{"b", "a"}, doc.Participants)
		for _, field := range []string{"_id", "decision", "affectedNamespaces"} {
			require.Equal(t, original.Lookup(field), got.Lookup(field), field)
		}
	}
	// Simulate a crash after durable ledger creation but before participant replacement.
	_, err = coll.UpdateOne(ctx, bson.M{"_id": id}, bson.M{"$set": bson.M{"participants": bson.A{"a", "b"}}})
	require.NoError(t, err)
	require.NoError(t, remapNativeCoordinators(ctx, client, mapping))
	var recovered struct {
		Participants []string `bson:"participants"`
	}
	require.NoError(t, coll.FindOne(ctx, bson.M{"_id": id}).Decode(&recovered))
	require.Equal(t, []string{"b", "a"}, recovered.Participants)
	require.ErrorContains(t,
		remapNativeCoordinators(ctx,
			client,
			map[string]string{"a": "c"}),
		"different participant mapping")
}
