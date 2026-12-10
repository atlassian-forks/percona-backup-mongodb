package restore

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"

	"github.com/percona/percona-backup-mongodb/pbm/backup"
	"github.com/percona/percona-backup-mongodb/pbm/compress"
	"github.com/percona/percona-backup-mongodb/pbm/ctrl"
	"github.com/percona/percona-backup-mongodb/pbm/defs"
	"github.com/percona/percona-backup-mongodb/pbm/log"
	"github.com/percona/percona-backup-mongodb/pbm/oplog"
	"github.com/percona/percona-backup-mongodb/pbm/storage/fs"
	"github.com/percona/percona-backup-mongodb/pbm/topo"
)

// TestNativePhysicalPipeline consumes a disposable, stopped physical snapshot and raw BSON history.
func TestNativePhysicalPipeline(t *testing.T) {
	dbpath := os.Getenv("PBM_TEST_NATIVE_PIPELINE_DBPATH")
	history := os.Getenv("PBM_TEST_NATIVE_HISTORY")
	if dbpath == "" || history == "" {
		t.Skip("requires disposable PBM_TEST_NATIVE_PIPELINE_DBPATH and PBM_TEST_NATIVE_HISTORY fixtures")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	anchor := nativePipelineTimestamp(t, "PBM_TEST_NATIVE_ANCHOR")
	target := nativePipelineTimestamp(t, "PBM_TEST_NATIVE_TARGET")
	require.Positive(t, target.Compare(anchor))
	mongod := os.Getenv("PBM_TEST_NATIVE_MONGOD")
	if mongod == "" {
		mongod = "/usr/bin/mongod"
	}
	database := os.Getenv("PBM_TEST_NATIVE_DB")
	if database == "" {
		database = "test"
	}
	collection := os.Getenv("PBM_TEST_NATIVE_COLLECTION")
	if collection == "" {
		collection = "items"
	}
	crash := os.Getenv("PBM_TEST_NATIVE_CRASH") == "1"
	var crashStamp string
	if crash {
		mongod, crashStamp = nativeCrashWrapper(t, mongod, dbpath, database+"."+collection)
	}
	r := &PhysRestore{
		dbpath: dbpath, tmpPort: 27017, mongod: mongod, nativePITR: true,
		restoreTS: anchor, name: "native-pipeline-test", log: log.DiscardEvent,
		bcp:      &backup.BackupMeta{Type: defs.PhysicalBackup},
		nodeInfo: &topo.NodeInfo{SetName: "rs", Me: "127.0.0.1:27017"},
		rsConf: &topo.RSConfig{ID: "rs", Version: 1, Members: []topo.RSMember{{
			ID: 0, Host: "127.0.0.1:27017", BuildIndexes: true, Priority: 1, Votes: 1,
		}}},
	}
	require.NoError(t, r.setTmpConf(nil))
	defer r.rmTmpConf()
	defer r.stopNativeProcess()
	stg, err := fs.New(&fs.Config{Path: filepath.Dir(history)})
	require.NoError(t, err)
	ranges := []oplogRange{{storage: stg, chunks: []oplog.OplogChunk{{
		FName: filepath.Base(history), StartTS: anchor, EndTS: target, Compression: compress.CompressionTypeNone,
	}}}}
	patchErr := r.patchNativePITR(ctx, target, ranges)
	statePath := filepath.Join(dbpath, nativeStateFile)
	if crash {
		require.Error(t, patchErr, "SIGKILL during recovery must fail the initial attempt")
		_, err := os.Stat(crashStamp)
		require.NoError(t, err, "fault injection must observe an unstable checkpoint before killing mongod")
		data, err := os.ReadFile(statePath)
		require.NoError(t, err)
		var interrupted nativeRecoveryState
		require.NoError(t, json.Unmarshal(data, &interrupted))
		require.Equal(t, "recovering", interrupted.Phase)
		require.NoError(t, ResumeNativeRecovery(statePath, log.DiscardEvent))
	} else {
		require.NoError(t, patchErr)
	}
	data, err := os.ReadFile(statePath)
	require.NoError(t, err)
	var state nativeRecoveryState
	require.NoError(t, json.Unmarshal(data, &state))
	require.Equal(t, "ready", state.Phase)
	require.Equal(t, target, state.Target)
	for _, phase := range []string{"ready", "recovering", "finalizing", "ready"} {
		state.Phase = phase
		require.NoError(t, saveNativeState(statePath, &state))
		require.NoError(t, ResumeNativeRecovery(statePath, log.DiscardEvent), "resume phase %s", phase)
		data, err = os.ReadFile(statePath)
		require.NoError(t, err)
		require.NoError(t, json.Unmarshal(data, &state))
		require.Equal(t, "ready", state.Phase)
	}
	startReplica := func() *mongo.Client {
		t.Helper()
		require.NoError(t, r.startMongo("--dbpath", dbpath, "--replSet", "rs",
			"--setParameter", "disableLogicalSessionCacheRefresh=true"))
		client, err := tryConn(r.tmpPort, filepath.Join(dbpath, internalMongodLog))
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			var hello struct {
				Primary bool `bson:"isWritablePrimary"`
			}
			err := client.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello)
			return err == nil && hello.Primary
		}, time.Minute, 100*time.Millisecond, "restored replica set must elect a writable primary")
		return client
	}
	verifyDocuments := func(client *mongo.Client, includeNew bool) {
		t.Helper()
		expected := map[string]int{"before": 3, "after": 2, "prepared": 9}
		if includeNew {
			expected["post-restore"] = 4
		}
		cursor, err := client.Database(database).Collection(collection).Indexes().List(ctx)
		require.NoError(t, err)
		var indexes []struct {
			Name string `bson:"name"`
		}
		require.NoError(t, cursor.All(ctx, &indexes))
		var indexNames []string
		for _, index := range indexes {
			indexNames = append(indexNames, index.Name)
		}
		require.Contains(t, indexNames, "v_1", "PITR index build must recover and survive restart")
		for id, value := range expected {
			var doc struct {
				V int `bson:"v"`
			}
			require.NoError(t, client.Database(database).Collection(collection).
				FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Decode(&doc))
			require.Equal(t, value, doc.V, "document %s after complete recovery", id)
		}
	}
	client := startReplica()
	r.node = client
	require.NoError(t, r.validateNativePITR(ctx, &ctrl.RestoreCmd{BackupName: "test"}, target))
	verifyDocuments(client, false)
	coll := client.Database(database).Collection(collection, options.Collection().SetWriteConcern(writeconcern.Majority()))
	_, err = coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "post-restore"}, {Key: "v", Value: 4}})
	require.NoError(t, err, "restored replica set must accept majority writes")
	require.NoError(t, r.shutdown(client))
	require.NoError(t, client.Disconnect(ctx))
	r.stopNativeProcess()
	client = startReplica()
	defer client.Disconnect(context.Background())
	defer func() { require.NoError(t, r.shutdown(client)) }()
	verifyDocuments(client, true)

}

func nativePipelineTimestamp(t *testing.T, name string) bson.Timestamp {
	t.Helper()
	parts := strings.Split(os.Getenv(name), ",")
	require.Len(t, parts, 2, "%s must be T,I", name)
	seconds, err := strconv.ParseUint(parts[0], 10, 32)
	require.NoError(t, err)
	increment, err := strconv.ParseUint(parts[1], 10, 32)
	require.NoError(t, err)
	return bson.Timestamp{T: uint32(seconds), I: uint32(increment)}
}

// nativeCrashWrapper kills recovery after a checkpoint containing an interrupted insert batch.
func nativeCrashWrapper(t *testing.T, realMongod, dbpath, namespace string) (string, string) {
	t.Helper()
	dir := t.TempDir()
	wrapper := filepath.Join(dir, "mongod-crash-once")
	stamp := filepath.Join(dir, "crashed-after-checkpoint")
	quote := func(value string) string { return "'" + strings.ReplaceAll(value, "'", "'\"'\"'") + "'" }
	failpoint, err := json.Marshal(map[string]any{
		"mode": "alwaysOn", "data": map[string]string{"collectionNS": namespace},
	})
	require.NoError(t, err)
	script := "#!/bin/sh\nreal=" + quote(realMongod) + "\nstamp=" + quote(stamp) +
		"\nlog=" + quote(filepath.Join(dbpath, internalMongodLog)) + `
case " $* " in
  *startupRecoveryForRestore=true*) ;;
  *) exec "$real" "$@" ;;
esac
if [ -f "$stamp" ]; then exec "$real" "$@"; fi
"$real" "$@" --syncdelay 1 --setParameter enableTestCommands=true \
 --setParameter ` + quote("failpoint.hangAfterCollectionInserts="+string(failpoint)) + ` \
 --setParameter 'logComponentVerbosity={"storage":{"recovery":2}}' &
child=$!
trap 'kill -TERM "$child" 2>/dev/null; wait "$child"; exit 143' TERM INT
attempt=0
while [ "$attempt" -lt 60 ]; do
  if awk '/hangAfterCollectionInserts fail point enabled/ { hung=1; next }
    hung && /Completed unstable checkpoint/ { found=1; exit }
    END { exit !found }' "$log" 2>/dev/null; then
    : > "$stamp"
    kill -KILL "$child"
    wait "$child"
    exit 137
  fi
  if ! kill -0 "$child" 2>/dev/null; then wait "$child"; exit 125; fi
  attempt=$((attempt+1))
  sleep 0.5
done
kill -KILL "$child"
wait "$child"
exit 124
`
	require.NoError(t, os.WriteFile(wrapper, []byte(script), 0700))
	return wrapper, stamp
}
