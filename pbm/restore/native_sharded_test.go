package restore

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/percona/percona-backup-mongodb/pbm/backup"
	"github.com/percona/percona-backup-mongodb/pbm/compress"
	"github.com/percona/percona-backup-mongodb/pbm/defs"
	"github.com/percona/percona-backup-mongodb/pbm/log"
	"github.com/percona/percona-backup-mongodb/pbm/oplog"
	"github.com/percona/percona-backup-mongodb/pbm/storage/fs"
	"github.com/percona/percona-backup-mongodb/pbm/topo"
)

// TestNativeShardedPipelineNode restores one stopped member; the harness validates distributed recovery afterward.
func TestNativeShardedPipelineNode(t *testing.T) {
	dbpath := os.Getenv("PBM_TEST_NATIVE_SHARDED_DBPATH")
	if dbpath == "" {
		t.Skip("requires disposable stopped sharded fixture")
	}
	name := os.Getenv("PBM_TEST_NATIVE_RS")
	require.Contains(t, []string{"cs", "sa", "sb"}, name)
	port, err := strconv.Atoi(os.Getenv("PBM_TEST_NATIVE_PORT"))
	require.NoError(t, err)
	targetName := name
	cfgConn := "cs/127.0.0.1:27100"
	shards := map[string]string{"sa": "sa/127.0.0.1:27101", "sb": "sb/127.0.0.1:27102"}
	var mapping map[string]string
	if os.Getenv("PBM_TEST_NATIVE_REMAP") == "1" {
		mapping = map[string]string{"cs": "rc", "sa": "ra", "sb": "rb"}
		targetName = mapping[name]
		cfgConn = "rc/127.0.0.1:27100"
		shards = map[string]string{"xa": "ra/127.0.0.1:27101", "xb": "rb/127.0.0.1:27102"}
	}
	// Match the topology supplied by PBM discovery, including the synthetic config entry.
	shards["config"] = cfgConn
	if name == "cs" {
		cfgConn = ""
	}
	host := "127.0.0.1:" + strconv.Itoa(port)
	node := &topo.NodeInfo{SetName: targetName, Me: host, Primary: host, IsPrimary: true}
	if name == "cs" {
		node.ConfigSvr = 2
	} else {
		node.ConfigServerState = &topo.ConfigServerState{}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	anchor := nativePipelineTimestamp(t, "PBM_TEST_NATIVE_ANCHOR")
	target := nativePipelineTimestamp(t, "PBM_TEST_NATIVE_TARGET")
	r := &PhysRestore{
		dbpath: dbpath, tmpPort: port, mongod: "/usr/bin/mongod", nativePITR: true,
		restoreTS: anchor, name: "native-sharded-pipeline-test", log: log.DiscardEvent,
		bcp: &backup.BackupMeta{
			Type:     defs.PhysicalBackup,
			Replsets: []backup.BackupReplset{{Name: "cs"}, {Name: "sa"}, {Name: "sb"}},
		},
		nodeInfo: node, cfgConn: cfgConn, rsMap: mapping,
		shards: shards,
		rsConf: &topo.RSConfig{
			ID: targetName, CSRS: name == "cs", Version: 1,
			Members: []topo.RSMember{{ID: 0, Host: host, BuildIndexes: true, Priority: 1, Votes: 1}},
		},
	}
	require.NoError(t, r.setTmpConf(nil))
	defer r.rmTmpConf()
	defer r.stopNativeProcess()
	history := os.Getenv("PBM_TEST_NATIVE_HISTORY")
	stg, err := fs.New(&fs.Config{Path: filepath.Dir(history)})
	require.NoError(t, err)
	ranges := []oplogRange{{storage: stg, chunks: []oplog.OplogChunk{{
		FName: filepath.Base(history), StartTS: anchor, EndTS: target, Compression: compress.CompressionTypeNone,
	}}}}
	require.NoError(t, r.patchNativePITR(ctx, target, ranges))
	statePath := filepath.Join(dbpath, nativeStateFile)
	data, err := os.ReadFile(statePath)
	require.NoError(t, err)
	var state nativeRecoveryState
	require.NoError(t, json.Unmarshal(data, &state))
	require.Equal(t, "ready", state.Phase)
	state.Phase = "finalizing"
	require.NoError(t, saveNativeState(statePath, &state))
	require.NoError(t, ResumeNativeRecovery(statePath, log.DiscardEvent), "sharded finalization must be repeatable")
	t.Logf("local %s pipeline and repeated finalization passed; distributed outcome requires cluster restart", name)
}

// TestNativeShardedClusterVerification waits for distributed completion on the disposable restored cluster.
func TestNativeShardedClusterVerification(t *testing.T) {
	uri := os.Getenv("PBM_TEST_NATIVE_CLUSTER_URI")
	if uri == "" {
		t.Skip("requires isolated restored mongos")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	require.NoError(t, VerifyNativeCluster(ctx, uri, "native-sharded-pipeline-test"))
	wrong, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	require.Error(t, VerifyNativeCluster(wrong, uri, "different-restore"),
		"healthy cluster must reject another restore identity")
}
