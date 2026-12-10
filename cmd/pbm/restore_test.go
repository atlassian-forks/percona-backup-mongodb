package main

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/percona/percona-backup-mongodb/pbm/config"
	"github.com/percona/percona-backup-mongodb/pbm/ctrl"
	"github.com/percona/percona-backup-mongodb/pbm/defs"
	"github.com/percona/percona-backup-mongodb/pbm/log"
	"github.com/percona/percona-backup-mongodb/pbm/restore"
	"github.com/percona/percona-backup-mongodb/pbm/storage/fs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestCloningValidation(t *testing.T) {
	testCases := []struct {
		desc    string
		opts    restoreOpts
		wantErr error
	}{
		{
			desc: "ns-to options is missing when cloning",
			opts: restoreOpts{
				nsFrom: "d.c",
			},
			wantErr: ErrNSToMissing,
		},
		{
			desc: "ns-from options is missing when cloning",
			opts: restoreOpts{
				nsTo: "d.c",
			},
			wantErr: ErrNSFromMissing,
		},
		{
			desc: "cloning with selective restore is not allowed",
			opts: restoreOpts{
				nsFrom: "d.c1",
				nsTo:   "d.c2",
				ns:     "d.c",
			},
			wantErr: ErrSelAndCloning,
		},
		{
			desc: "cloning with restoring users and roles are not allowed",
			opts: restoreOpts{
				nsFrom:        "d.c1",
				nsTo:          "d.c2",
				usersAndRoles: true,
			},
			wantErr: ErrCloningWithUAndR,
		},
		{
			desc: "cloning with wild cards within nsFrom",
			opts: restoreOpts{
				nsFrom: "d.*",
				nsTo:   "d.c2",
			},
			wantErr: ErrCloningWithWildCards,
		},
		{
			desc: "cloning with wild cards within nsTo",
			opts: restoreOpts{
				nsFrom: "d.c1",
				nsTo:   "d.*",
			},
			wantErr: ErrCloningWithWildCards,
		},
		{
			desc: "cloning with ns without dot within nsFrom",
			opts: restoreOpts{
				nsFrom: "c",
				nsTo:   "c.d",
			},
			wantErr: ErrInvalidNamespace,
		},
		{
			desc: "cloning with ns without dot within nsTo",
			opts: restoreOpts{
				nsFrom: "d.c",
				nsTo:   "d",
			},
			wantErr: ErrInvalidNamespace,
		},
		{
			desc: "no error without cloning options",
			opts: restoreOpts{
				nsFrom: "",
				nsTo:   "",
			},
			wantErr: nil,
		},
		{
			desc: "no error when cloning options are correct",
			opts: restoreOpts{
				nsFrom: "b.a",
				nsTo:   "d.c",
			},
			wantErr: nil,
		},
	}
	for _, tC := range testCases {
		t.Run(tC.desc, func(t *testing.T) {
			err := validateNSFromNSTo(&tC.opts)
			if !errors.Is(err, tC.wantErr) {
				t.Errorf("Invalid validation error: want=%v, got=%v", tC.wantErr, err)
			}
		})
	}
}

func TestParseCLINumInsertionWorkersOption(t *testing.T) {
	var num int32 = 1

	tests := []struct {
		name    string
		value   int32
		want    *int32
		wantErr bool
	}{
		{
			name:    "valid number - no error",
			value:   1,
			want:    &num,
			wantErr: false,
		},
		{
			name:    "zero  - no error, but return nil",
			value:   0,
			want:    nil,
			wantErr: false,
		},
		{
			name:    "negative value  - error",
			value:   -1,
			want:    nil,
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseCLINumInsertionWorkersOption(tt.value)
			if (err != nil) != tt.wantErr {
				t.Errorf("parseCLINumInsertionWorkersOption() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("parseCLINumInsertionWorkersOption() got = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestParseCLIIndexCommitQuorumOption(t *testing.T) {
	tests := []struct {
		name    string
		value   string
		want    config.IndexCommitQuorum
		wantErr bool
	}{
		{name: "empty", value: "", want: ""},
		{name: "majority", value: "majority", want: config.IndexCommitQuorumMajority},
		{name: "numeric", value: "3", want: "3"},
		{name: "invalid", value: "whatever", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseCLIIndexCommitQuorumOption(tt.value)
			if tt.wantErr {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestPITRReplayValidation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		opts    restoreOpts
		wantErr string
	}{
		{name: "legacy default", opts: restoreOpts{}},
		{name: "explicit legacy", opts: restoreOpts{pitrReplay: "applyops"}},
		{name: "native PITR", opts: restoreOpts{pitrReplay: "native", pitr: "2026-11-30T10:00:00"}},
		{name: "unknown engine", opts: restoreOpts{pitrReplay: "typo"}, wantErr: "must be applyops or native"},
		{name: "native snapshot", opts: restoreOpts{pitrReplay: "native", bcp: "backup"}, wantErr: "requires --time"},
		{name: "native external", opts: restoreOpts{pitrReplay: "native", pitr: "2026-11-30T10:00:00", extern: true}, wantErr: "external restore is not supported"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validatePITRReplayOption(&tc.opts)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestPITRReplayBackupValidation(t *testing.T) {
	for _, typ := range []defs.BackupType{defs.PhysicalBackup, defs.LogicalBackup, defs.IncrementalBackup, defs.ExternalBackup} {
		t.Run(string(typ), func(t *testing.T) {
			require.NoError(t, validatePITRReplayBackup("", typ))
			require.NoError(t, validatePITRReplayBackup("applyops", typ))
			err := validatePITRReplayBackup("native", typ)
			if typ == defs.PhysicalBackup {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "only full physical backups")
			}
		})
	}
}

func TestPITRReplayFlag(t *testing.T) {
	cmd := (&pbmApp{}).buildRestoreCmd()
	engine, err := cmd.Flags().GetString("pitr-replay")
	require.NoError(t, err)
	require.Equal(t, "applyops", engine)
	require.NoError(t, cmd.ParseFlags([]string{"--time=2026-11-30T10:00:00", "--pitr-replay=native"}))
	engine, err = cmd.Flags().GetString("pitr-replay")
	require.NoError(t, err)
	require.Equal(t, "native", engine)
}

func TestPITRReplayCommandEncoding(t *testing.T) {
	for _, engine := range []string{"", "applyops", "native"} {
		t.Run(engine, func(t *testing.T) {
			data, err := bson.Marshal(ctrl.RestoreCmd{PITRReplay: engine})
			require.NoError(t, err)
			var cmd ctrl.RestoreCmd
			require.NoError(t, bson.Unmarshal(data, &cmd))
			require.Equal(t, engine, cmd.PITRReplay)
			_, err = bson.Raw(data).LookupErr("pitrReplay")
			if engine == "" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestWaitPhysicalRestoreHonorsCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := waitRestore(ctx, nil, nil, nil, &restore.RestoreMeta{Type: defs.PhysicalBackup}, defs.StatusDone, 0)
	require.ErrorIs(t, err, context.Canceled)
}

func TestWaitNativePhysicalRestoreWithoutLegacyCleanupWorker(t *testing.T) {
	stg, err := fs.New(&fs.Config{Path: t.TempDir()})
	require.NoError(t, err)
	name := "native-ready"
	meta := restore.RestoreMeta{Name: name, Type: defs.PhysicalBackup, PITRReplay: "native", Status: defs.StatusDone}
	data, err := json.Marshal(meta)
	require.NoError(t, err)
	require.NoError(t, stg.Save(defs.PhysRestoresDir+"/"+name+".json", strings.NewReader(string(data))))
	require.NoError(t, stg.Save(defs.PhysRestoresDir+"/"+name+"/cluster.done", strings.NewReader("100")))
	legacyWait, err := waitCleanup(stg, &restore.RestoreMeta{Name: name, Type: defs.PhysicalBackup}, 0)
	require.NoError(t, err)
	require.True(t, legacyWait, "legacy physical restore must still await its cleanup worker")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	// Initial CLI metadata has no replay engine; use the completed storage metadata.
	err = waitRestore(ctx, nil, stg, log.DiscardEvent, &restore.RestoreMeta{Name: name, Type: defs.PhysicalBackup}, defs.StatusDone, 0)
	require.NoError(t, err, "native completion must not wait forever for a cleanup heartbeat it never creates")
}
