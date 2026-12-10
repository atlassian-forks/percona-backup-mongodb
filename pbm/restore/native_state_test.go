package restore

import (
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-backup-mongodb/pbm/backup"
	"github.com/percona/percona-backup-mongodb/pbm/log"
	"github.com/percona/percona-backup-mongodb/pbm/topo"
)

func nativeStateFixture(t *testing.T) (string, nativeRecoveryState) {
	t.Helper()
	dir := t.TempDir()
	return filepath.Join(dir, nativeStateFile), nativeRecoveryState{
		Version: 1, Phase: "recovering", Name: "restore-test", Target: bson.Timestamp{T: 100, I: 7},
		DBPath: dir, Port: 27017, Mongod: "/not-executable/mongod", Config: filepath.Join(dir, "native.yaml"),
		RSConfig: &topo.RSConfig{ID: "rs0"}, NodeInfo: &topo.NodeInfo{}, Backup: &backup.BackupMeta{},
	}
}

func TestNativeStateDurableReplacement(t *testing.T) {
	path, state := nativeStateFixture(t)
	require.NoError(t, saveNativeState(path, &state))
	state.Phase = "finalizing"
	require.NoError(t, saveNativeState(path, &state))
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	var restored nativeRecoveryState
	require.NoError(t, json.Unmarshal(data, &restored))
	require.Equal(t, "finalizing", restored.Phase)
	require.Equal(t, state.Target, restored.Target)
	require.Equal(t, state.RSConfig.ID, restored.RSConfig.ID)
	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0600), info.Mode().Perm())
	leftovers, err := filepath.Glob(filepath.Join(filepath.Dir(path), ".native-state-*"))
	require.NoError(t, err)
	require.Empty(t, leftovers)
}

func TestNativeResumeRejectsInvalidState(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*nativeRecoveryState)
		want   string
	}{
		{"version", func(s *nativeRecoveryState) { s.Version = 2 }, "invalid native recovery state"},
		{"target", func(s *nativeRecoveryState) { s.Target = bson.Timestamp{} }, "invalid native recovery state"},
		{"config", func(s *nativeRecoveryState) { s.Config = "" }, "invalid native recovery state"},
		{"rs config", func(s *nativeRecoveryState) { s.RSConfig = nil }, "invalid native recovery state"},
		{"backup", func(s *nativeRecoveryState) { s.Backup = nil }, "invalid native recovery state"},
		{"phase", func(s *nativeRecoveryState) { s.Phase = "staging" }, "invalid native recovery phase"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path, state := nativeStateFixture(t)
			tc.mutate(&state)
			require.NoError(t, saveNativeState(path, &state))
			err := ResumeNativeRecovery(path, log.DiscardEvent)
			require.ErrorContains(t, err, tc.want)
			_, err = os.Stat(path + ".lock")
			require.True(t, os.IsNotExist(err), "invalid inputs must fail before taking the recovery lock")
		})
	}
}

func TestNativeResumeRefusesConcurrentRecovery(t *testing.T) {
	path, state := nativeStateFixture(t)
	require.NoError(t, saveNativeState(path, &state))
	lock, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0600)
	require.NoError(t, err)
	defer lock.Close()
	require.NoError(t, syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB))
	defer syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
	require.ErrorContains(t, ResumeNativeRecovery(path, log.DiscardEvent), "native recovery already running")
}

func TestNativeResumeRefusesLivePort(t *testing.T) {
	path, state := nativeStateFixture(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	_, port, err := net.SplitHostPort(listener.Addr().String())
	require.NoError(t, err)
	state.Port, err = strconv.Atoi(port)
	require.NoError(t, err)
	require.NoError(t, saveNativeState(path, &state))
	before, err := os.ReadFile(path)
	require.NoError(t, err)
	require.ErrorContains(t, ResumeNativeRecovery(path, log.DiscardEvent), "port is in use")
	after, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, before, after, "refused recovery must preserve restart inputs")
}

func TestNativeResumeRequiresShardedMapping(t *testing.T) {
	path, state := nativeStateFixture(t)
	state.NodeInfo.ConfigSvr = 2
	state.NodeInfo.SetName = "cs"
	require.NoError(t, saveNativeState(path, &state))
	require.ErrorContains(t, ResumeNativeRecovery(path, log.DiscardEvent), "missing resolved shard mapping")
	state.ShardMap = map[string]string{"old": "new"}
	require.NoError(t, saveNativeState(path, &state))
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	var restored nativeRecoveryState
	require.NoError(t, json.Unmarshal(data, &restored))
	require.Equal(t, state.ShardMap, restored.ShardMap)
}

func TestNativeFailurePreservesRecoveryData(t *testing.T) {
	dir := t.TempDir()
	data := filepath.Join(dir, "WiredTiger.wt")
	require.NoError(t, os.WriteFile(data, []byte("checkpoint"), 0600))
	state := filepath.Join(dir, nativeStateFile)
	require.NoError(t, os.WriteFile(state, []byte("recovering"), 0600))
	r := &PhysRestore{dbpath: dir, nativeRecoverable: true, fallback: true, log: log.DiscardEvent}
	require.NoError(t, r.close(false, restoreStared))
	checkpoint, err := os.ReadFile(data)
	require.NoError(t, err)
	require.Equal(t, "checkpoint", string(checkpoint))
	phase, err := os.ReadFile(state)
	require.NoError(t, err)
	require.Equal(t, "recovering", string(phase))
}

func TestNormalizeNativeTopology(t *testing.T) {
	source := map[string]string{"config": "cs/host:1", "a": "sa/host:2", "b": "sb/host:3"}
	r := &PhysRestore{nodeInfo: &topo.NodeInfo{SetName: "cs", ConfigSvr: 2}, shards: source}
	require.NoError(t, r.normalizeNativeTopology())
	require.Equal(t, "cs/host:1", r.cfgConn)
	require.Equal(t, map[string]string{"a": "sa/host:2", "b": "sb/host:3"}, r.shards)
	require.Len(t, source, 3, "normalization must not mutate callers' topology")
	require.NoError(t, r.normalizeNativeTopology(), "repeated normalization retains explicit config server")
	r.shards = nil
	require.Error(t, r.normalizeNativeTopology())
	require.NoError(t, (&PhysRestore{nodeInfo: &topo.NodeInfo{SetName: "rs"}}).normalizeNativeTopology())
}
