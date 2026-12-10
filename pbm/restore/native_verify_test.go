package restore

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestParseNativeReplicaSetAddress(t *testing.T) {
	for _, tc := range []struct {
		name, input string
		want        nativeReplicaSetAddress
	}{
		{"single", "rs0/host:27018", nativeReplicaSetAddress{name: "rs0", hosts: []string{"host:27018"}}},
		{"default port", "rs0/host", nativeReplicaSetAddress{name: "rs0", hosts: []string{"host:27017"}}},
		{"multiple", "rs0/a:1,b:2", nativeReplicaSetAddress{name: "rs0", hosts: []string{"a:1", "b:2"}}},
		{"ipv6", "rs0/[::1]:27017", nativeReplicaSetAddress{name: "rs0", hosts: []string{"[::1]:27017"}}},
		{"dedup", "rs0/a,a:27017", nativeReplicaSetAddress{name: "rs0", hosts: []string{"a:27017"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseNativeReplicaSetAddress(tc.input)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
	for _, input := range []string{
		"", "host:27017", "/host", "rs/", "rs/a,", "rs/ a", "rs/a/b", "rs/::1",
		"rs/:27017", "rs/host:", "r s/host", "rs/host:cat", "rs/host:0", "rs/host:65536",
	} {
		t.Run(input, func(t *testing.T) { _, err := parseNativeReplicaSetAddress(input); require.Error(t, err) })
	}
}

func TestVerifyNativeClusterRequiresDeadline(t *testing.T) {
	require.ErrorContains(t,
		VerifyNativeCluster(t.Context(),
			"mongodb://unused",
			"restore-test"),
		"requires a context deadline")
}

func TestNativeMarkerValidation(t *testing.T) {
	base := nativeClusterMarker{Name: "restore",
		Target: bson.Timestamp{T: 10,
			I: 1},
		RSName:       "rs",
		ConfigServer: "cs/host",
		Shards:       map[string]string{"a": "rs/host"}}
	require.NoError(t, validateNativeMarker(base, base, "rs"))
	for _, tc := range []struct {
		name   string
		change func(*nativeClusterMarker)
	}{
		{"name", func(m *nativeClusterMarker) { m.Name = "other" }},
		{"target", func(m *nativeClusterMarker) { m.Target.I++ }},
		{"rs", func(m *nativeClusterMarker) { m.RSName = "other" }},
		{"config", func(m *nativeClusterMarker) { m.ConfigServer = "other" }},
		{"shards", func(m *nativeClusterMarker) { m.Shards = map[string]string{} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			other := base
			tc.change(&other)
			require.Error(t, validateNativeMarker(other, base, "rs"))
		})
	}
}
