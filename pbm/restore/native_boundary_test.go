package restore

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestNativeCoordinatorDecisionBoundary(t *testing.T) {
	target := bson.Timestamp{T: 100, I: 5}
	for _, tc := range []struct {
		name     string
		decision bson.D
		valid    bool
	}{
		{"before", bson.D{{Key: "decision", Value: "commit"},
			{Key: "commitTimestamp", Value: bson.Timestamp{T: 100, I: 4}}}, true},
		{"inclusive", bson.D{{Key: "decision", Value: "commit"}, {Key: "commitTimestamp", Value: target}}, true},
		{"after", bson.D{{Key: "decision", Value: "commit"},
			{Key: "commitTimestamp", Value: bson.Timestamp{T: 100, I: 6}}}, false},
		{"missing timestamp", bson.D{{Key: "decision", Value: "commit"}}, false},
		{"zero timestamp", bson.D{{Key: "decision", Value: "commit"},
			{Key: "commitTimestamp", Value: bson.Timestamp{}}}, false},
		{"abort", bson.D{{Key: "decision", Value: "abort"}}, true},
		{"unknown", bson.D{{Key: "decision", Value: "other"}}, false},
		{"missing decision", bson.D{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := bson.Marshal(tc.decision)
			require.NoError(t, err)
			err = validateNativeCoordinatorDecision(raw, target)
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}
