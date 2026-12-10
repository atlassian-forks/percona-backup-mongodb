package main

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func executeNativeVerifyForTest(t *testing.T, args ...string) error {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cmd := nativeRecoveryVerifyCommand()
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	cmd.SetArgs(args)
	return cmd.ExecuteContext(ctx)
}

func TestNativeVerifyRejectsInputsBeforeConnecting(t *testing.T) {
	t.Setenv("PBM_MONGODB_URI", "")
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"restore required", []string{"--mongodb-uri=mongodb://"}, "required flag"},
		{"URI required", []string{"--restore=restore"}, "mongodb-uri and positive timeout"},
		{"zero timeout", []string{"--restore=restore", "--mongodb-uri=mongodb://", "--timeout=0s"}, "positive timeout"},
		{"negative timeout", []string{"--restore=restore", "--mongodb-uri=mongodb://", "--timeout=-1s"}, "positive timeout"},
		{"empty restore", []string{"--restore=", "--mongodb-uri=mongodb://"}, "requires a restore name"},
		{"invalid URI", []string{"--restore=restore", "--mongodb-uri=http://invalid"}, "scheme must be"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.ErrorContains(t, executeNativeVerifyForTest(t, tc.args...), tc.want)
		})
	}
}

func TestNativeVerifyURIEnvironmentAndOverride(t *testing.T) {
	// Malformed seeds exercise URI selection without opening a network connection.
	t.Setenv("PBM_MONGODB_URI", "mongodb://env-host:bad-port")
	err := executeNativeVerifyForTest(t, "--restore=restore")
	require.ErrorContains(t, err, "bad-port")
	err = executeNativeVerifyForTest(t, "--restore=restore", "--mongodb-uri=mongodb://cli-host:other-bad-port")
	require.ErrorContains(t, err, "other-bad-port")
}

func TestNativeVerifyLeavesAgentDefaultPath(t *testing.T) {
	t.Setenv("PBM_MONGODB_URI", "")
	cmd := nativeRecoveryVerifyCommand()
	timeout, err := cmd.Flags().GetDuration("timeout")
	require.NoError(t, err)
	require.Equal(t, 10*time.Minute, timeout)
	uri, err := cmd.Flags().GetString(mongoConnFlag)
	require.NoError(t, err)
	require.Empty(t, uri)
	root := rootCommand()
	root.AddCommand(cmd)
	root.SetOut(io.Discard)
	root.SetErr(io.Discard)
	root.SetArgs([]string{})
	// Adding the maintenance command must not bypass normal agent URI validation.
	require.ErrorContains(t, root.Execute(), "required flag mongodb-uri not set")
}
