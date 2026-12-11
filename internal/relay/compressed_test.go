package relay

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"errors"
	"runtime"
	"testing"
	"time"

	"github.com/klauspost/compress/s2"
	"github.com/klauspost/compress/zstd"
	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/compress"
	"github.com/pierrec/lz4/v4"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// flat decodes b and flattens the batches' records.
func flat(b []byte) ([]Record, error) {
	batches, err := decodeLimit(b, 1<<20)
	var out []Record
	for _, bt := range batches {
		out = append(out, bt.Records...)
	}
	return out, err
}

// decodeLimit runs DecodeBatches with a fresh budget of n bytes.
func decodeLimit(b []byte, n int) ([]Batch, error) { return DecodeBatches(b, &n) }

const (
	snappyXerial = 100 // test-only pseudo-codec: snappy in xerial framing (attributes codec 2)
)

// compressedBatch builds a RecordBatch v2 whose records section is
// compressed with codec (0 none, 1 gzip, 2 snappy raw, 3 lz4, 4 zstd,
// snappyXerial); the CRC covers the compressed form. pid, epoch and seq go in
// the header.
func compressedBatch(t testing.TB, codec int, recs []kmsg.Record, pid int64, epoch int16, seq int32) []byte {
	t.Helper()
	plain := producerBatch(0, recs)
	var rb kmsg.RecordBatch
	if err := rb.ReadFrom(plain); err != nil {
		t.Fatal(err)
	}
	body := rb.Records
	attr := int16(codec)
	var comp []byte
	switch codec {
	case 0:
		comp = body
	case 1:
		var buf bytes.Buffer
		w := gzip.NewWriter(&buf)
		w.Write(body)
		w.Close()
		comp = buf.Bytes()
	case 2:
		comp = s2.EncodeSnappy(nil, body)
	case snappyXerial:
		attr = 2
		blk := s2.EncodeSnappy(nil, body)
		comp = []byte{0x82, 'S', 'N', 'A', 'P', 'P', 'Y', 0, 0, 0, 0, 1, 0, 0, 0, 1}
		comp = binary.BigEndian.AppendUint32(comp, uint32(len(blk)))
		comp = append(comp, blk...)
	case 3:
		var buf bytes.Buffer
		w := lz4.NewWriter(&buf)
		w.Write(body)
		w.Close()
		comp = buf.Bytes()
	case 4:
		w, _ := zstd.NewWriter(nil)
		comp = w.EncodeAll(body, nil)
	}
	return rebuild(t, plain, attr, comp, pid, epoch, seq)
}

// rebuild swaps the records section, attributes and idempotence fields of
// the single batch in plain and fixes Length and CRC.
func rebuild(t testing.TB, plain []byte, attr int16, section []byte, pid int64, epoch int16, seq int32) []byte {
	t.Helper()
	var rb kmsg.RecordBatch
	if err := rb.ReadFrom(plain); err != nil {
		t.Fatal(err)
	}
	rb.Attributes, rb.Records = attr, section
	rb.ProducerID, rb.ProducerEpoch, rb.FirstSequence = pid, epoch, seq
	rb.Length = int32(49 + len(section))
	b := rb.AppendTo(nil)
	reCRC(b)
	return b
}

// truncatePayload keeps the CRC valid but cuts the compressed section in half.
func truncatePayload(t testing.TB, b []byte) []byte {
	t.Helper()
	var rb kmsg.RecordBatch
	if err := rb.ReadFrom(b); err != nil {
		t.Fatal(err)
	}
	return rebuild(t, b, rb.Attributes, rb.Records[:len(rb.Records)/2], rb.ProducerID, rb.ProducerEpoch, rb.FirstSequence)
}

func TestDecodeCompressedAllCodecs(t *testing.T) {
	recs := []kmsg.Record{
		{Key: []byte("a"), Value: []byte("1"), Headers: []kmsg.Header{{Key: "h"}}},
		{Value: []byte("2")},
	}
	for _, codec := range []int{0, 1, 2, 3, 4, snappyXerial} {
		b := compressedBatch(t, codec, recs, 4001, 7, 42)
		batches, err := decodeLimit(b, 1<<20)
		if err != nil {
			t.Fatalf("codec %d: %v", codec, err)
		}
		if len(batches) != 1 {
			t.Fatalf("codec %d: %d batches", codec, len(batches))
		}
		bt := batches[0]
		if bt.ProducerID != 4001 || bt.ProducerEpoch != 7 || bt.BaseSequence != 42 {
			t.Errorf("codec %d header %+v", codec, bt)
		}
		if len(bt.Records) != 2 || string(bt.Records[0].Key) != "a" || bt.Records[0].Headers != 1 || bt.Records[1].Key != nil || string(bt.Records[1].Value) != "2" {
			t.Errorf("codec %d records %+v", codec, bt.Records)
		}
	}
}

func TestDecodeHeaderFieldsNotIdempotent(t *testing.T) {
	b := compressedBatch(t, 0, []kmsg.Record{{Value: []byte("v")}}, -1, -1, -1)
	batches, err := decodeLimit(b, 1<<20)
	if err != nil || batches[0].ProducerID != -1 || batches[0].ProducerEpoch != -1 || batches[0].BaseSequence != -1 {
		t.Fatalf("%+v %v", batches, err)
	}
}

func TestDecodeUnknownCodecAndTooLarge(t *testing.T) {
	plain := producerBatch(0, []kmsg.Record{{Value: []byte("v")}})
	b := rebuild(t, plain, 5, []byte("whatever"), -1, -1, -1)
	if _, err := decodeLimit(b, 1<<20); !errors.Is(err, ErrUnsupportedCompression) || !errors.Is(err, compress.ErrUnknownCodec) {
		t.Errorf("codec 5: %v", err)
	}
	big := compressedBatch(t, 1, []kmsg.Record{{Value: make([]byte, 5000)}}, -1, -1, -1)
	if _, err := decodeLimit(big, 1000); !errors.Is(err, ErrUnsupportedCompression) || !errors.Is(err, compress.ErrTooLarge) {
		t.Errorf("too large: %v", err)
	}
}

func TestDecodeCompressedCorrupt(t *testing.T) {
	recs := []kmsg.Record{{Value: bytes.Repeat([]byte("abc"), 200)}}
	for _, codec := range []int{1, 2, 3, 4, snappyXerial} {
		cut := truncatePayload(t, compressedBatch(t, codec, recs, -1, -1, -1))
		if _, err := decodeLimit(cut, 1<<20); !errors.Is(err, ErrCorrupt) || errors.Is(err, ErrUnsupportedCompression) {
			t.Errorf("codec %d truncated: %v", codec, err)
		}
	}
	// The CRC of the compressed form is checked before decompressing.
	b := compressedBatch(t, 1, recs, -1, -1, -1)
	b[len(b)-2] ^= 0xff
	if _, err := decodeLimit(b, 1<<20); !errors.Is(err, ErrCorrupt) {
		t.Errorf("crc: %v", err)
	}
}

// M1: compressed partitions are decompressed and forwarded as plain records;
// a truncated payload answers 2 and a bomb answers 76, the good partitions in
// the same request still go to the host and Handle returns no error.
func TestProduceCompressedTruncatedAndBomb(t *testing.T) {
	f := (&fakeHost{}).answer(`{"topics":[{"name":"orders","partitions":[{"partition":0,"error":0,"baseOffset":3},{"partition":1,"error":0,"baseOffset":9}]}]}`)
	r := New(f)
	good := compressedBatch(t, 4, []kmsg.Record{{Value: []byte("zs")}}, 11, 1, 0)
	xer := compressedBatch(t, snappyXerial, []kmsg.Record{{Key: []byte("k"), Value: []byte("xerial")}}, -1, -1, -1)
	trunc := truncatePayload(t, compressedBatch(t, 1, []kmsg.Record{{Value: bytes.Repeat([]byte("abc"), 100)}}, -1, -1, -1))
	bomb := compressedBatch(t, 4, []kmsg.Record{{Value: make([]byte, 65<<20)}}, -1, -1, -1)

	req := produceReq(-1, 1000, produceTopic("orders", [16]byte{},
		producePart(0, good), producePart(1, xer), producePart(2, trunc), producePart(3, bomb)))
	b, respond := do(t, r, req, 9) // do fails the test if Handle returns an error
	if !respond {
		t.Fatal("must respond")
	}
	c := f.only(t)
	jsonEq(t, c.msg.Body, `{"acks":-1,"timeoutMs":1000,"transactionalId":null,"topics":[{"name":"orders","partitions":[
		{"partition":0,"producerId":11,"producerEpoch":1,"baseSequence":0,"records":[{"key":null,"value":"enM=","headers":0}]},
		{"partition":1,"producerId":-1,"producerEpoch":-1,"baseSequence":-1,"records":[{"key":"aw==","value":"eGVyaWFs","headers":0}]}]}]}`)
	resp := kmsg.NewPtrProduceResponse()
	decode(t, resp, 9, b)
	p := resp.Topics[0].Partitions
	if len(p) != 4 || p[0].ErrorCode != 0 || p[0].BaseOffset != 3 || p[1].ErrorCode != 0 || p[1].BaseOffset != 9 || p[2].ErrorCode != 2 || p[3].ErrorCode != 76 {
		t.Fatalf("got %+v", p)
	}
}

// M1-R10: the budget is shared by every batch decoded with it.
func TestDecodeBudgetSharedAcrossBatches(t *testing.T) {
	one := compressedBatch(t, 4, []kmsg.Record{{Value: make([]byte, 400_000)}}, -1, -1, -1)
	budget := 1_000_000
	if _, err := DecodeBatches(append(append([]byte(nil), one...), one...), &budget); err != nil {
		t.Fatal(err)
	}
	if budget >= 1_000_000-800_000 || budget <= 0 {
		t.Errorf("budget left %d, want the two batches' decompressed size taken off", budget)
	}
	budget = 1_000_000
	three := append(append(append([]byte(nil), one...), one...), one...)
	if _, err := DecodeBatches(three, &budget); !errors.Is(err, ErrUnsupportedCompression) || !errors.Is(err, compress.ErrTooLarge) {
		t.Errorf("3 x 400 KB in 1 MB: %v", err)
	}
}

// Two partitions each under the limit but together over it: the first is
// forwarded, the second answers 76, no error from Handle.
func TestProduceBudgetSharedAcrossPartitions(t *testing.T) {
	f := (&fakeHost{}).answer(`{"topics":[{"name":"orders","partitions":[{"partition":0,"error":0,"baseOffset":1},{"partition":2,"error":0,"baseOffset":5}]}]}`)
	r := New(f)
	big := compressedBatch(t, 4, []kmsg.Record{{Value: make([]byte, 40<<20)}}, -1, -1, -1)
	small := compressedBatch(t, 4, []kmsg.Record{{Value: []byte("x")}}, -1, -1, -1)
	req := produceReq(-1, 1000, produceTopic("orders", [16]byte{},
		producePart(0, big), producePart(1, big), producePart(2, small)))
	b, _ := do(t, r, req, 9)
	f.only(t)
	resp := kmsg.NewPtrProduceResponse()
	decode(t, resp, 9, b)
	p := resp.Topics[0].Partitions
	if len(p) != 3 || p[0].ErrorCode != 0 || p[1].ErrorCode != 76 || p[2].ErrorCode != 0 {
		t.Fatalf("got %+v", p)
	}
}

// tinyRecordsBatch builds one RecordBatch v2 of n records with a null key and
// a value of valueLen bytes (null when valueLen < 0), zstd-compressed when
// zstdOn. Null-value records all carry offset delta 0 (the relay does not
// check deltas), so they compress like the measured bomb. Built by hand:
// millions of kmsg.Records would be slow.
func tinyRecordsBatch(t testing.TB, n, valueLen int, zstdOn bool) []byte {
	t.Helper()
	body := make([]byte, 0, n*(12+max(valueLen, 0)))
	val := make([]byte, max(valueLen, 0))
	var rec []byte
	for i := 0; i < n; i++ {
		rec = append(rec[:0], 0)          // attributes
		rec = binary.AppendVarint(rec, 0) // timestamp delta
		delta := int64(i)
		if valueLen < 0 {
			delta = 0
		}
		rec = binary.AppendVarint(rec, delta)
		rec = binary.AppendVarint(rec, -1) // null key
		if valueLen < 0 {
			rec = binary.AppendVarint(rec, -1)
		} else {
			rec = binary.AppendVarint(rec, int64(valueLen))
			rec = append(rec, val...)
		}
		rec = binary.AppendVarint(rec, 0) // headers
		body = binary.AppendVarint(body, int64(len(rec)))
		body = append(body, rec...)
	}
	var attrs int16
	if zstdOn {
		w, _ := zstd.NewWriter(nil)
		body = w.EncodeAll(body, nil)
		attrs = 4
	}
	rb := kmsg.RecordBatch{PartitionLeaderEpoch: -1, Magic: 2, Attributes: attrs, LastOffsetDelta: int32(n - 1),
		ProducerID: -1, ProducerEpoch: -1, FirstSequence: -1, NumRecords: int32(n), Records: body}
	rb.Length = int32(49 + len(body))
	b := rb.AppendTo(nil)
	reCRC(b)
	return b
}

// M1-R14: every record charges max(its encoded length, 128) bytes, so a
// batch of many tiny records is refused by its header's record count before
// anything is decompressed or materialized.
func TestDecodeRecordCountChargedUpFront(t *testing.T) {
	b := tinyRecordsBatch(t, 1000, -1, false) // ~7 KB on the wire
	budget := 100_000                         // < 1000*128
	if _, err := DecodeBatches(b, &budget); !errors.Is(err, ErrUnsupportedCompression) || !errors.Is(err, compress.ErrTooLarge) {
		t.Fatalf("uncompressed 1000 tiny records in 100 KB: %v", err)
	}
	budget = 200_000
	batches, err := DecodeBatches(b, &budget)
	if err != nil || len(batches[0].Records) != 1000 {
		t.Fatalf("fits: %v", err)
	}
	if budget != 200_000-1000*128 {
		t.Errorf("budget left %d, want %d", budget, 200_000-1000*128)
	}
}

// The charge is also checked record by record: an uncompressed record larger
// than what is left fails even though the header's count fits.
func TestDecodeRecordLengthCharged(t *testing.T) {
	b := tinyRecordsBatch(t, 1, 5000, false)
	budget := 1000
	if _, err := DecodeBatches(b, &budget); !errors.Is(err, ErrUnsupportedCompression) || !errors.Is(err, compress.ErrTooLarge) {
		t.Fatalf("5 KB record in 1 KB: %v", err)
	}
}

// A ~1.3 MB request of 100k small records, plain or zstd, fits the request
// budget.
func TestDecodeHundredThousandSmallRecordsFit(t *testing.T) {
	for _, z := range []bool{false, true} {
		budget := maxDecompressed
		batches, err := DecodeBatches(tinyRecordsBatch(t, 100_000, 4, z), &budget)
		if err != nil || len(batches[0].Records) != 100_000 || len(batches[0].Records[99_999].Value) != 4 {
			t.Fatalf("zstd %v: %v", z, err)
		}
	}
}

// The measured bomb: a few KB of zstd holding 5M empty records (~35 MB
// decompressed, under the old decompressed-bytes limit) answers 76 quickly
// and without materializing the records; the host is not asked.
func TestProduceManyTinyRecordsBomb(t *testing.T) {
	bomb := tinyRecordsBatch(t, 5_000_000, -1, true)
	f := &fakeHost{}
	r := New(f)
	req := produceReq(-1, 1000, produceTopic("orders", [16]byte{}, producePart(0, bomb)))
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	start := time.Now()
	b, _ := do(t, r, req, 9)
	elapsed := time.Since(start)
	runtime.ReadMemStats(&after)
	if len(f.calls) != 0 {
		t.Fatalf("host asked %d times", len(f.calls))
	}
	resp := kmsg.NewPtrProduceResponse()
	decode(t, resp, 9, b)
	if p := resp.Topics[0].Partitions; len(p) != 1 || p[0].ErrorCode != 76 {
		t.Fatalf("got %+v", p)
	}
	if elapsed > 2*time.Second {
		t.Errorf("took %v", elapsed)
	}
	if alloc := after.TotalAlloc - before.TotalAlloc; alloc > 16<<20 {
		t.Errorf("allocated %d bytes", alloc)
	}
	t.Logf("bomb %d bytes on the wire, %v, %d bytes allocated", len(bomb), elapsed, after.TotalAlloc-before.TotalAlloc)
}
