package restore

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-backup-mongodb/pbm/errors"
)

func nativeTestEntry(t *testing.T, ts uint32, fields ...bson.E) bson.Raw {
	t.Helper()
	doc := bson.D{{Key: "ts", Value: bson.Timestamp{T: ts, I: 1}}, {Key: "t", Value: int64(3)}, {Key: "op", Value: "n"}}
	for _, field := range fields {
		found := false
		for i := range doc {
			if doc[i].Key == field.Key {
				doc[i] = field
				found = true
				break
			}
		}
		if !found {
			doc = append(doc, field)
		}
	}
	raw, err := bson.Marshal(doc)
	require.NoError(t, err)
	return raw
}

func TestReadNativeOplog(t *testing.T) {
	t.Run("preserves raw records and noops", func(t *testing.T) {
		a, b := nativeTestEntry(t, 10), nativeTestEntry(t, 11)
		var got []bson.Raw
		data := append(append([]byte{}, a...), b...)
		err := readNativeOplog(t.Context(), bytes.NewReader(data), func(raw bson.Raw) error {
			got = append(got, raw)
			return nil
		})
		require.NoError(t, err)
		require.Equal(t, []bson.Raw{a, b}, got)
	})
	t.Run("accepts internal BSON size allowance", func(t *testing.T) {
		raw := nativeTestEntry(t, 10, bson.E{Key: "payload", Value: bytes.Repeat([]byte{1}, 16*1024*1024)})
		require.Greater(t, len(raw), 16*1024*1024)
		var got bson.Raw
		err := readNativeOplog(t.Context(), bytes.NewReader(raw), func(raw bson.Raw) error {
			got = raw
			return nil
		})
		require.NoError(t, err)
		require.Equal(t, raw, got)
	})
	t.Run("rejects oversized before allocation", func(t *testing.T) {
		var h [4]byte
		binary.LittleEndian.PutUint32(h[:], nativeMaxDocumentSize+1)
		err := readNativeOplog(t.Context(), bytes.NewReader(h[:]), func(bson.Raw) error { return nil })
		require.ErrorContains(t, err, "invalid oplog BSON length")
	})
	t.Run("truncated payload", func(t *testing.T) {
		raw := nativeTestEntry(t, 10)
		err := readNativeOplog(t.Context(), bytes.NewReader(raw[:len(raw)-1]), func(bson.Raw) error { return nil })
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	})
	t.Run("missing timestamp", func(t *testing.T) {
		raw, err := bson.Marshal(bson.D{{Key: "op", Value: "n"}})
		require.NoError(t, err)
		err = readNativeOplog(t.Context(), bytes.NewReader(raw), func(bson.Raw) error { return nil })
		require.ErrorContains(t, err, "no valid ts")
	})
	for _, tc := range []struct {
		name       string
		timestamps []uint32
	}{{"duplicate", []uint32{10, 10}}, {"descending", []uint32{11, 10}}} {
		t.Run(tc.name, func(t *testing.T) {
			data := append(nativeTestEntry(t, tc.timestamps[0]), nativeTestEntry(t, tc.timestamps[1])...)
			err := readNativeOplog(t.Context(), bytes.NewReader(data), func(bson.Raw) error { return nil })
			require.ErrorContains(t, err, "not strictly ordered")
		})
	}
	t.Run("canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		err := readNativeOplog(ctx, bytes.NewReader(nativeTestEntry(t, 10)), func(bson.Raw) error { return nil })
		require.ErrorIs(t, err, context.Canceled)
	})
	t.Run("visitor failure", func(t *testing.T) {
		sentinel := errors.New("insert failed")
		err := readNativeOplog(t.Context(), bytes.NewReader(nativeTestEntry(t, 10)), func(bson.Raw) error { return sentinel })
		require.ErrorIs(t, err, sentinel)
	})
}

func TestNativePayloadEqual(t *testing.T) {
	a := nativeTestEntry(t, 10)
	b := nativeTestEntry(t, 10, bson.E{Key: "_id", Value: bson.NewObjectID()})
	require.True(t, nativePayloadEqual(a, b))
	require.False(t, nativePayloadEqual(a, nativeTestEntry(t, 11)))
	c := nativeTestEntry(t, 10, bson.E{Key: "o", Value: bson.D{{Key: "_id", Value: 1}}})
	d := nativeTestEntry(t, 10, bson.E{Key: "o", Value: bson.D{{Key: "_id", Value: 2}}})
	require.False(t, nativePayloadEqual(c, d), "nested _id is replication payload")
	var changed bson.D
	require.NoError(t, bson.Unmarshal(a, &changed))
	changed[1].Value = int64(4)
	e, err := bson.Marshal(changed)
	require.NoError(t, err)
	require.False(t, nativePayloadEqual(a, e), "term mismatch is history conflict")
}

func TestValidateNativeHistory(t *testing.T) {
	session := bson.D{{Key: "id", Value: bson.Binary{Subtype: 4, Data: make([]byte, 16)}}}
	entry := func(ts, prev uint32) bson.Raw {
		return nativeTestEntry(t, ts,
			bson.E{Key: "op", Value: "c"},
			bson.E{Key: "o", Value: bson.D{{Key: "applyOps", Value: bson.A{}}}},
			bson.E{Key: "lsid", Value: session},
			bson.E{Key: "txnNumber", Value: int64(1)},
			bson.E{Key: "prevOpTime", Value: bson.D{
				{Key: "ts", Value: bson.Timestamp{T: prev, I: 1}},
				{Key: "t", Value: int64(3)},
			}},
		)
	}
	first := nativeTestEntry(t, 10, bson.E{Key: "lsid", Value: session}, bson.E{Key: "txnNumber", Value: int64(1)})
	middle, last := entry(20, 10), entry(30, 20)
	history := map[bson.Timestamp]bson.Raw{{T: 10, I: 1}: first, {T: 20, I: 1}: middle}
	lookup := func(ts bson.Timestamp) (bson.Raw, error) {
		if raw, ok := history[ts]; ok {
			return raw, nil
		}
		return nil, errors.New("missing")
	}
	require.NoError(t, validateNativeHistory(last, lookup))
	delete(history, bson.Timestamp{T: 10, I: 1})
	require.ErrorContains(t, validateNativeHistory(last, lookup), "missing transaction history")
	history[bson.Timestamp{T: 10, I: 1}] = nativeTestEntry(t, 10,
		bson.E{Key: "lsid", Value: session},
		bson.E{Key: "txnNumber", Value: int64(2)},
	)
	require.ErrorContains(t, validateNativeHistory(last, lookup), "txnNumber mismatch")
	require.ErrorContains(t, validateNativeHistory(entry(20, 20), lookup), "non-decreasing")
}

func TestNativeRetryableHistoryDoesNotRequireOldOplog(t *testing.T) {
	missing := func(bson.Timestamp) (bson.Raw, error) {
		t.Fatal("retryable history must not be looked up")
		return nil, nil
	}
	fields := []bson.E{
		{Key: "prevOpTime", Value: bson.D{
			{Key: "ts", Value: bson.Timestamp{T: 1, I: 1}},
			{Key: "t", Value: int64(3)},
		}},
		{Key: "lsid", Value: bson.D{{Key: "id", Value: "session"}}},
		{Key: "txnNumber", Value: int64(1)},
	}
	retryable := nativeTestEntry(t, 10, append(fields, bson.E{Key: "op", Value: "i"})...)
	require.NoError(t, validateNativeHistory(retryable, missing))
	vectored := nativeTestEntry(t, 10, append(fields,
		bson.E{Key: "op", Value: "c"},
		bson.E{Key: "o", Value: bson.D{{Key: "applyOps", Value: bson.A{}}}},
		bson.E{Key: "multiOpType", Value: int32(1)},
	)...)
	require.NoError(t, validateNativeHistory(vectored, missing))
}

func TestNativeTransactionRetryCounterMismatch(t *testing.T) {
	fields := []bson.E{
		{Key: "op", Value: "c"},
		{Key: "o", Value: bson.D{{Key: "applyOps", Value: bson.A{}}}},
		{Key: "lsid", Value: bson.D{{Key: "id", Value: "session"}}},
		{Key: "txnNumber", Value: int64(1)},
	}
	prior := nativeTestEntry(t, 10, append(fields, bson.E{Key: "txnRetryCounter", Value: int32(1)})...)
	current := nativeTestEntry(t, 20, append(fields,
		bson.E{Key: "txnRetryCounter", Value: int32(2)},
		bson.E{Key: "prevOpTime", Value: bson.D{
			{Key: "ts", Value: bson.Timestamp{T: 10, I: 1}},
			{Key: "t", Value: int64(3)},
		}},
	)...)
	lookup := func(bson.Timestamp) (bson.Raw, error) { return prior, nil }
	require.ErrorContains(t, validateNativeHistory(current, lookup), "txnRetryCounter mismatch")
}

func TestNativeAbortDoesNotRequireOldOplog(t *testing.T) {
	abort := nativeTestEntry(t, 20,
		bson.E{Key: "op", Value: "c"},
		bson.E{Key: "o", Value: bson.D{{Key: "abortTransaction", Value: 1}}},
		bson.E{Key: "lsid", Value: bson.D{{Key: "id", Value: "session"}}},
		bson.E{Key: "txnNumber", Value: int64(1)},
		bson.E{Key: "prevOpTime", Value: bson.D{
			{Key: "ts", Value: bson.Timestamp{T: 10, I: 1}},
			{Key: "t", Value: int64(3)},
		}},
	)
	require.NoError(t, validateNativeHistory(abort, func(bson.Timestamp) (bson.Raw, error) {
		t.Fatal("native recovery does not need transaction history to apply an abort")
		return nil, nil
	}))
}
