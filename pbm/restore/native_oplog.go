package restore

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/percona/percona-backup-mongodb/pbm/compress"
	"github.com/percona/percona-backup-mongodb/pbm/errors"
)

// Oplog metadata can exceed the user BSON limit by MongoDB's internal allowance.
const nativeMaxDocumentSize = 16*1024*1024 + 16*1024
const nativeBatchBytes = 8 * 1024 * 1024

// readNativeOplog reads concatenated BSON without decoding or rewriting replication fields.
func readNativeOplog(ctx context.Context, src io.Reader, visit func(bson.Raw) error) error {
	var previous bson.Timestamp
	for {
		err := ctx.Err()
		if err != nil {
			return err
		}
		var header [4]byte
		_, err = io.ReadFull(src, header[:])
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return errors.Wrap(err, "read BSON length")
		}
		size := int64(int32(binary.LittleEndian.Uint32(header[:])))
		if size < 5 || size > nativeMaxDocumentSize {
			return errors.Errorf("invalid oplog BSON length %d", size)
		}
		raw := make(bson.Raw, size)
		copy(raw, header[:])
		_, err = io.ReadFull(src, raw[4:])
		if err != nil {
			return errors.Wrap(err, "read oplog BSON")
		}
		err = raw.Validate()
		if err != nil {
			return errors.Wrap(err, "validate oplog BSON")
		}
		ts, err := nativeTimestamp(raw)
		if err != nil {
			return err
		}
		if !previous.IsZero() && ts.Compare(previous) <= 0 {
			return errors.Errorf("oplog chunk is not strictly ordered at %v after %v", ts, previous)
		}
		previous = ts
		err = visit(raw)
		if err != nil {
			return err
		}
	}
}

func nativeTimestamp(raw bson.Raw) (bson.Timestamp, error) {
	t, i, ok := raw.Lookup("ts").TimestampOK()
	if !ok || t == 0 {
		return bson.Timestamp{}, errors.New("oplog entry has no valid ts")
	}
	return bson.Timestamp{T: t, I: i}, nil
}

// nativePayloadEqual ignores only the top-level _id added by normal insert commands.
func nativePayloadEqual(a, b bson.Raw) bool {
	ae, err := a.Elements()
	if err != nil {
		return false
	}
	be, err := b.Elements()
	if err != nil {
		return false
	}
	var av, bv [][]byte
	for _, e := range ae {
		if e.Key() != "_id" {
			av = append(av, e)
		}
	}
	for _, e := range be {
		if e.Key() != "_id" {
			bv = append(bv, e)
		}
	}
	if len(av) != len(bv) {
		return false
	}
	for i := range av {
		if !bytes.Equal(av[i], bv[i]) {
			return false
		}
	}
	return true
}

func walkNativeRanges(ctx context.Context, ranges []oplogRange, visit func(bson.Raw) error) error {
	for _, r := range ranges {
		for _, chunk := range r.chunks {
			src, err := r.storage.SourceReader(chunk.FName)
			if err != nil {
				return errors.Wrap(err, "open native oplog chunk")
			}
			dec, err := compress.Decompress(src, chunk.Compression)
			if err != nil {
				src.Close()
				return errors.Wrap(err, "decompress native oplog chunk")
			}
			err = readNativeOplog(ctx, dec, visit)
			dec.Close()
			src.Close()
			if err != nil {
				return errors.Wrapf(err, "native oplog chunk %s", chunk.FName)
			}
		}
	}
	return nil
}

// stageNativeOplog appends archive history while preserving the snapshot oplog and recovery anchor.
func stageNativeOplog(ctx context.Context, c *mongo.Client, ranges []oplogRange, from, to bson.Timestamp) error {
	coll := c.Database("local").Collection("oplog.rs")
	var last struct {
		TS bson.Timestamp `bson:"ts"`
	}
	err := coll.FindOne(ctx, bson.D{}, options.FindOne().SetSort(bson.D{{Key: "$natural", Value: -1}})).Decode(&last)
	if err != nil {
		return errors.Wrap(err, "read snapshot oplog tail")
	}
	originalTail := last.TS
	var total int64
	err = walkNativeRanges(ctx, ranges, func(raw bson.Raw) error {
		ts, err := nativeTimestamp(raw)
		if err != nil {
			return err
		}
		if ts.Compare(originalTail) > 0 && ts.Compare(to) <= 0 {
			total += int64(len(raw)) + 32
		}
		return nil
	})
	if err != nil {
		return err
	}
	var stats struct {
		Size    int64 `bson:"size"`
		MaxSize int64 `bson:"maxSize"`
	}
	err = c.Database("local").RunCommand(ctx, bson.D{{Key: "collStats", Value: "oplog.rs"}}).Decode(&stats)
	if err != nil {
		return errors.Wrap(err, "read oplog capacity")
	}
	// Reserve logical capped capacity before any inserts, including conservative BSON overhead.
	required := stats.Size + total + nativeBatchBytes
	if required > stats.MaxSize {
		sizeMB := (required + 1024*1024 - 1) / (1024 * 1024)
		if sizeMB < 990 {
			sizeMB = 990
		}
		err = c.Database("admin").RunCommand(ctx, bson.D{
			{Key: "replSetResizeOplog", Value: 1},
			{Key: "size", Value: sizeMB},
		}).Err()
		if err != nil {
			return errors.Wrap(err, "enlarge staging oplog")
		}
	}
	var batch []any
	var batchSize int
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		_, err := coll.InsertMany(ctx, batch, options.InsertMany().SetOrdered(true))
		if err != nil {
			return errors.Wrap(err, "insert staged oplog")
		}
		batch = nil
		batchSize = 0
		return nil
	}
	tail := originalTail
	err = walkNativeRanges(ctx, ranges, func(raw bson.Raw) error {
		ts, err := nativeTimestamp(raw)
		if err != nil {
			return err
		}
		if ts.Compare(to) > 0 {
			return nil
		}
		if ts.Compare(tail) <= 0 {
			err = flush()
			if err != nil {
				return err
			}
			// Forward oplog reads can wait for visibility beyond the restored checkpoint.
			var existing bson.Raw
			err = coll.FindOne(ctx, bson.D{{Key: "ts", Value: ts}},
				options.FindOne().SetSort(bson.D{{Key: "$natural", Value: -1}})).Decode(&existing)
			if errors.Is(err, mongo.ErrNoDocuments) && ts.Compare(from) <= 0 {
				return nil
			}
			if err != nil {
				return errors.Wrapf(err, "missing overlapping oplog entry %v", ts)
			}
			if !nativePayloadEqual(raw, existing) {
				return errors.Errorf("conflicting oplog history at %v", ts)
			}
			return nil
		}
		if batchSize+len(raw) > nativeBatchBytes {
			err = flush()
			if err != nil {
				return err
			}
		}
		batch = append(batch, raw)
		batchSize += len(raw)
		tail = ts
		return nil
	})
	if err != nil {
		return err
	}
	err = flush()
	if err != nil {
		return err
	}
	// Validate immediate links for every replayed archive entry. Each preceding archive
	// fragment is checked in turn; chains reaching into the snapshot are checked recursively.
	lookup := func(ts bson.Timestamp) (bson.Raw, error) {
		var raw bson.Raw
		err := coll.FindOne(ctx, bson.D{{Key: "ts", Value: ts}},
			options.FindOne().SetSort(bson.D{{Key: "$natural", Value: -1}})).Decode(&raw)
		return raw, err
	}
	err = walkNativeRanges(ctx, ranges, func(raw bson.Raw) error {
		ts, err := nativeTimestamp(raw)
		if err != nil {
			return err
		}
		if ts.Compare(from) <= 0 || ts.Compare(to) > 0 {
			return nil
		}
		return validateNativeHistory(raw, lookup)
	})
	if err != nil {
		return err
	}
	// A prepared transaction may originate entirely before the archive interval.
	prepared, err := c.Database("config").Collection("transactions").Find(ctx, bson.D{{Key: "state", Value: "prepared"}})
	if err != nil {
		return errors.Wrap(err, "read prepared snapshot transactions")
	}
	defer prepared.Close(ctx)
	for prepared.Next(ctx) {
		var txn struct {
			LastWriteOpTime struct {
				TS   bson.Timestamp `bson:"ts"`
				Term int64          `bson:"t"`
			} `bson:"lastWriteOpTime"`
		}
		err = prepared.Decode(&txn)
		if err != nil {
			return errors.Wrap(err, "decode prepared snapshot transaction")
		}
		prepare, err := lookup(txn.LastWriteOpTime.TS)
		if err != nil {
			return errors.Wrap(err, "missing snapshot prepare entry")
		}
		term, ok := prepare.Lookup("t").Int64OK()
		if !ok || term != txn.LastWriteOpTime.Term {
			return errors.New("snapshot prepare term mismatch")
		}
		err = validateNativeHistory(prepare, lookup)
		if err != nil {
			return err
		}
	}
	if err = prepared.Err(); err != nil {
		return errors.Wrap(err, "iterate prepared snapshot transactions")
	}
	// Persist staged entries before a later startup is allowed to consume them.
	err = c.Database("admin").RunCommand(ctx, bson.D{{Key: "fsync", Value: 1}}).Err()
	return errors.Wrap(err, "flush staged oplog")
}

// nativeTransactionEntry identifies operations that need transaction history during recovery.
// MongoDB recovery ignores abort records; retryable writes apply independently.
func nativeTransactionEntry(raw bson.Raw) bool {
	op, ok := raw.Lookup("op").StringValueOK()
	if !ok || op != "c" {
		return false
	}
	object, ok := raw.Lookup("o").DocumentOK()
	if !ok {
		return false
	}
	if object.Lookup("abortTransaction").Type != 0 {
		return false
	}
	if object.Lookup("commitTransaction").Type != 0 {
		return true
	}
	if raw.Lookup("lsid").Type == 0 || raw.Lookup("txnNumber").Type == 0 ||
		object.Lookup("applyOps").Type == 0 || raw.Lookup("prevOpTime").Type == 0 {
		return false
	}
	multi, ok := raw.Lookup("multiOpType").AsInt64OK()
	return !ok || multi != 1
}

func validateNativeHistory(raw bson.Raw, lookup func(bson.Timestamp) (bson.Raw, error)) error {
	if !nativeTransactionEntry(raw) {
		return nil
	}
	for {
		v := raw.Lookup("prevOpTime")
		if v.Type == 0 {
			return nil
		}
		doc, ok := v.DocumentOK()
		if !ok {
			return errors.New("invalid transaction prevOpTime")
		}
		t, i, ok := doc.Lookup("ts").TimestampOK()
		if !ok {
			return errors.New("invalid transaction prevOpTime timestamp")
		}
		previous := bson.Timestamp{T: t, I: i}
		if previous.IsZero() {
			return nil
		}
		current, err := nativeTimestamp(raw)
		if err != nil {
			return err
		}
		if previous.Compare(current) >= 0 {
			return errors.New("non-decreasing transaction history link")
		}
		prior, err := lookup(previous)
		if err != nil {
			return errors.Wrapf(err, "missing transaction history %v", previous)
		}
		for _, key := range []string{"lsid", "txnNumber", "txnRetryCounter"} {
			if raw.Lookup(key).Type != prior.Lookup(key).Type || !bytes.Equal(raw.Lookup(key).Value, prior.Lookup(key).Value) {
				return errors.Errorf("transaction history %s mismatch at %v", key, previous)
			}
		}
		expectedTerm := doc.Lookup("t")
		if expectedTerm.Type != 0 && !bytes.Equal(expectedTerm.Value, prior.Lookup("t").Value) {
			return errors.Errorf("transaction history term mismatch at %v", previous)
		}
		raw = prior
	}
}
