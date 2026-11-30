package relay

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"
)

// splitBatches parses b with kmsg's own RecordBatch decoder.
func splitBatches(t *testing.T, b []byte) []kmsg.RecordBatch {
	t.Helper()
	var out []kmsg.RecordBatch
	for len(b) > 0 {
		if len(b) < 12 {
			t.Fatalf("trailing %d bytes", len(b))
		}
		n := 12 + int(int32(binary.BigEndian.Uint32(b[8:12])))
		var rb kmsg.RecordBatch
		if err := rb.ReadFrom(b[:n]); err != nil {
			t.Fatalf("kmsg RecordBatch: %v", err)
		}
		if got := int32(crc32.Checksum(b[21:n], crc32.MakeTable(crc32.Castagnoli))); got != rb.CRC {
			t.Fatalf("crc %x, batch says %x", got, rb.CRC)
		}
		out = append(out, rb)
		b = b[n:]
	}
	return out
}

// reCRC rewrites the CRC of the single batch in b.
func reCRC(b []byte) {
	binary.BigEndian.PutUint32(b[17:21], crc32.Checksum(b[21:], crc32.MakeTable(crc32.Castagnoli)))
}

func TestEncodeDecodeRoundTripWithGaps(t *testing.T) {
	in := []FetchedRecord{
		{Offset: 5, Timestamp: 1000, Key: []byte("k5"), Value: []byte("v5")},
		{Offset: 6, Timestamp: 1200, Key: nil, Value: []byte("v6")},
		{Offset: 7, Timestamp: 1100, Key: []byte("k7"), Value: nil},
		{Offset: 10, Timestamp: 2000, Key: []byte{}, Value: []byte{}},
		{Offset: 11, Timestamp: 2400, Key: []byte("k11"), Value: []byte("v11")},
		{Offset: 15, Timestamp: 3000, Key: nil, Value: nil},
	}
	b := EncodeBatch(in)

	batches := splitBatches(t, b)
	if len(batches) != 3 {
		t.Fatalf("want 3 batches for 3 contiguous runs, got %d", len(batches))
	}
	wantFirst := []int64{5, 10, 15}
	wantDelta := []int32{2, 1, 0}
	wantMaxTs := []int64{1200, 2400, 3000}
	for i, rb := range batches {
		if rb.Magic != 2 || rb.Attributes != 0 || rb.ProducerID != -1 || rb.ProducerEpoch != -1 || rb.FirstSequence != -1 {
			t.Errorf("batch %d header %+v", i, rb)
		}
		if rb.FirstOffset != wantFirst[i] || rb.LastOffsetDelta != wantDelta[i] || rb.NumRecords != wantDelta[i]+1 {
			t.Errorf("batch %d offsets first=%d delta=%d n=%d", i, rb.FirstOffset, rb.LastOffsetDelta, rb.NumRecords)
		}
		if rb.MaxTimestamp != wantMaxTs[i] || rb.FirstTimestamp != in[[]int{0, 3, 5}[i]].Timestamp {
			t.Errorf("batch %d timestamps first=%d max=%d", i, rb.FirstTimestamp, rb.MaxTimestamp)
		}
	}

	out, err := flat(b)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != len(in) {
		t.Fatalf("got %d records", len(out))
	}
	for i := range in {
		g, w := out[i], in[i]
		if g.Offset != w.Offset || g.Timestamp != w.Timestamp || g.Headers != 0 {
			t.Errorf("record %d: got offset %d ts %d headers %d", i, g.Offset, g.Timestamp, g.Headers)
		}
		if (g.Key == nil) != (w.Key == nil) || !bytes.Equal(g.Key, w.Key) {
			t.Errorf("record %d key %q (nil=%v), want %q (nil=%v)", i, g.Key, g.Key == nil, w.Key, w.Key == nil)
		}
		if (g.Value == nil) != (w.Value == nil) || !bytes.Equal(g.Value, w.Value) {
			t.Errorf("record %d value %q (nil=%v), want %q (nil=%v)", i, g.Value, g.Value == nil, w.Value, w.Value == nil)
		}
	}
}

func TestEncodeEmpty(t *testing.T) {
	if b := EncodeBatch(nil); len(b) != 0 {
		t.Fatalf("got %d bytes", len(b))
	}
	recs, err := flat(nil)
	if err != nil || len(recs) != 0 {
		t.Fatalf("got %v %v", recs, err)
	}
}

// producerBatch builds a batch the way a client does, with headers, using
// kmsg's own Record encoder.
func producerBatch(attrs int16, recs []kmsg.Record) []byte {
	var body []byte
	for i := range recs {
		r := recs[i]
		r.OffsetDelta = int32(i)
		r.Length = 0
		enc := r.AppendTo(nil)
		r.Length = int32(len(enc) - 1) // the zero length took one byte
		body = r.AppendTo(body)
	}
	rb := kmsg.RecordBatch{
		FirstOffset: 0, PartitionLeaderEpoch: -1, Magic: 2, Attributes: attrs,
		LastOffsetDelta: int32(len(recs) - 1), FirstTimestamp: 100, MaxTimestamp: 100,
		ProducerID: -1, ProducerEpoch: -1, FirstSequence: -1, NumRecords: int32(len(recs)),
		Records: body, Length: int32(49 + len(body)),
	}
	b := rb.AppendTo(nil)
	reCRC(b)
	return b
}

func TestDecodeProducerBatchesWithHeaders(t *testing.T) {
	b1 := producerBatch(0, []kmsg.Record{
		{Key: []byte("a"), Value: []byte("1"), Headers: []kmsg.Header{{Key: "h1", Value: []byte("x")}, {Key: "h2"}}},
		{Key: nil, Value: []byte("2")},
	})
	b2 := producerBatch(0, []kmsg.Record{{Key: []byte("b"), Value: nil}})
	recs, err := flat(append(b1, b2...))
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 3 {
		t.Fatalf("got %d records", len(recs))
	}
	if string(recs[0].Key) != "a" || string(recs[0].Value) != "1" || recs[0].Headers != 2 {
		t.Errorf("rec0 %+v", recs[0])
	}
	if recs[1].Key != nil || string(recs[1].Value) != "2" || recs[1].Headers != 0 {
		t.Errorf("rec1 %+v", recs[1])
	}
	if string(recs[2].Key) != "b" || recs[2].Value != nil {
		t.Errorf("rec2 %+v", recs[2])
	}
}

func TestDecodeCorrupt(t *testing.T) {
	good := producerBatch(0, []kmsg.Record{{Key: []byte("k"), Value: []byte("value")}})
	cases := map[string][]byte{}

	flipped := append([]byte(nil), good...)
	flipped[len(flipped)-2] ^= 0xff
	cases["crc mismatch"] = flipped

	cases["truncated"] = good[:len(good)-3]
	cases["short header"] = good[:30]

	magic1 := append([]byte(nil), good...)
	magic1[16] = 1
	reCRC(magic1)
	cases["magic 1"] = magic1

	badCount := append([]byte(nil), good...)
	binary.BigEndian.PutUint32(badCount[57:61], 5) // NumRecords says 5, only 1 present
	reCRC(badCount)
	cases["record count"] = badCount

	for name, b := range cases {
		if _, err := flat(b); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: want ErrCorrupt, got %v", name, err)
		}
	}
}

// A transaction marker is a control batch of its own, as Kafka writes it:
// attributes transactional|control, the producer id and epoch, base sequence
// -1, one record keyed version 0 + type (1 commit, 0 abort) with the end
// transaction marker value (version 0, coordinator epoch). Data around it
// stays in its own batches.
func TestEncodeBatchControlMarker(t *testing.T) {
	b := EncodeBatch([]FetchedRecord{
		{Offset: 4, Timestamp: 7, Value: []byte("a")},
		{Offset: 5, Timestamp: 7, Value: []byte("b")},
		{Offset: 6, Timestamp: 9, Control: &ControlMarker{ProducerID: 4001, ProducerEpoch: 3, Commit: true, CoordinatorEpoch: 2}},
		{Offset: 7, Timestamp: 9, Value: []byte("c")},
		{Offset: 8, Timestamp: 9, Control: &ControlMarker{ProducerID: 4002, ProducerEpoch: 0}},
	})
	batches := splitBatches(t, b) // also checks the CRC32C
	if len(batches) != 4 {
		t.Fatalf("want 4 batches, got %d", len(batches))
	}
	if batches[0].FirstOffset != 4 || batches[0].NumRecords != 2 || batches[0].Attributes != 0 {
		t.Fatalf("data batch %+v", batches[0])
	}
	check := func(rb kmsg.RecordBatch, offset, pid int64, epoch int16, typ uint16, coord uint32) {
		t.Helper()
		if rb.FirstOffset != offset || rb.LastOffsetDelta != 0 || rb.NumRecords != 1 || rb.Attributes != 0x30 ||
			rb.ProducerID != pid || rb.ProducerEpoch != epoch || rb.FirstSequence != -1 || rb.Magic != 2 {
			t.Fatalf("control batch %+v", rb)
		}
		recs := rb.Records

		rec := kmsg.NewRecord()
		if err := rec.ReadFrom(recs); err != nil {
			t.Fatal(err)
		}
		if len(rec.Key) != 4 || binary.BigEndian.Uint16(rec.Key[0:2]) != 0 || binary.BigEndian.Uint16(rec.Key[2:4]) != typ {
			t.Fatalf("control key %x", rec.Key)
		}
		if len(rec.Value) != 6 || binary.BigEndian.Uint16(rec.Value[0:2]) != 0 || binary.BigEndian.Uint32(rec.Value[2:6]) != coord {
			t.Fatalf("marker value %x", rec.Value)
		}
	}
	check(batches[1], 6, 4001, 3, 1, 2)
	if batches[2].FirstOffset != 7 || batches[2].NumRecords != 1 || batches[2].Attributes != 0 {
		t.Fatalf("data batch after the marker %+v", batches[2])
	}
	check(batches[3], 8, 4002, 0, 0, 0)
}

// R19: an empty batch covering [3, 5) is the compacted-empty shape
// (KAFKA-5443) that clients advance past.
func TestEncodeGapBatch(t *testing.T) {
	b := EncodeGapBatch(3, 5)
	batches := splitBatches(t, b) // also checks the CRC32C
	if len(batches) != 1 {
		t.Fatalf("want 1 batch, got %d", len(batches))
	}
	rb := batches[0]
	if rb.FirstOffset != 3 || rb.LastOffsetDelta != 1 || rb.NumRecords != 0 || len(rb.Records) != 0 ||
		rb.Magic != 2 || rb.Attributes != 0 || rb.PartitionLeaderEpoch != -1 ||
		rb.ProducerID != -1 || rb.ProducerEpoch != -1 || rb.FirstSequence != -1 ||
		rb.FirstTimestamp != -1 || rb.MaxTimestamp != -1 {
		t.Fatalf("batch %+v", rb)
	}
	if int(rb.Length) != len(b)-12 {
		t.Fatalf("length %d for %d bytes", rb.Length, len(b))
	}
	recs, err := flat(b)
	if err != nil || len(recs) != 0 {
		t.Fatalf("decode: %v %+v", err, recs)
	}
}
