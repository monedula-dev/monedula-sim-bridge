package relay

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"

	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/compress"
	"github.com/twmb/franz-go/pkg/kmsg"
)

var (
	// ErrUnsupportedCompression means a batch uses an unknown codec or does
	// not fit the request budget (partition error 76). The error also
	// satisfies errors.Is for compress.ErrUnknownCodec or compress.ErrTooLarge.
	ErrUnsupportedCompression = errors.New("relay: unsupported compression")
	// ErrCorrupt means a batch is malformed, its CRC does not match or its
	// compressed payload does not decompress (partition error 2).
	ErrCorrupt = errors.New("relay: corrupt record batch")
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// RecordBatch v2 layout: the fixed header is 61 bytes; Length counts
// everything after itself (offset 12), and the CRC (offset 17) covers
// everything from Attributes (offset 21) to the end.
const (
	batchHeaderLen = 61
	lengthEnd      = 12
	magicOff       = 16
	crcOff         = 17
	attrsOff       = 21
	codecMask      = 0x07
	// txnBit is the transactional bit of the batch attributes (bit 4).
	txnBit = 0x10
	// controlBit is the control bit of the batch attributes (bit 5): the
	// batch holds a transaction marker.
	controlBit = 0x20
)

// Record is one record decoded from a produced batch.
type Record struct {
	Offset    int64 // batch base offset + offset delta (as sent by the client)
	Timestamp int64
	Key       []byte // nil for a null key
	Value     []byte // nil for a null value
	Headers   int    // number of headers (the contract forwards only the count)
}

// FetchedRecord is one record from the host's fetch answer.
type FetchedRecord struct {
	Offset    int64
	Timestamp int64
	Key       []byte
	Value     []byte
	// Control, when set, makes the entry a transaction's commit or abort
	// marker, encoded as a control batch of its own (EncodeBatch).
	Control *ControlMarker
}

// ControlMarker is a transaction marker in the host's fetch answer: the
// transaction's producer id, the epoch the marker carries, commit or abort,
// and the coordinator epoch of the marker's value.
type ControlMarker struct {
	ProducerID       int64 `json:"producerId"`
	ProducerEpoch    int16 `json:"producerEpoch"`
	Commit           bool  `json:"commit"`
	CoordinatorEpoch int32 `json:"coordinatorEpoch"`
}

// Batch is one decoded RecordBatch: the idempotence fields of its header,
// its transactional bit and its records.
type Batch struct {
	ProducerID    int64
	ProducerEpoch int16
	BaseSequence  int32
	Transactional bool
	Records       []Record
}

// recordCharge is the least a decoded record costs against the budget: a
// tiny record still becomes a Record, a JSON record and its JSON text (M1-R14).
const recordCharge = 128

// errBudget is the error for a batch that does not fit the budget.
var errBudget = fmt.Errorf("%w: %w", ErrUnsupportedCompression, compress.ErrTooLarge)

// DecodeBatches decodes every RecordBatch v2 in b. It checks the CRC32C on
// the batch as sent (compressed form), then decompresses the records section
// of a compressed batch. *budget is the number of bytes still allowed; every
// record, compressed or not, takes max(its encoded length, recordCharge) off
// it (M1-R14), so one budget shared across the batches and partitions of a
// request bounds both the decompressed bytes and the number of records of the
// whole request; a call that fails takes nothing off. A batch whose header counts more records than the budget can
// hold is refused before decompressing, and decompression stops at what is
// left. It returns ErrUnsupportedCompression for an unknown codec or a batch
// that does not fit the budget (also satisfying errors.Is for
// compress.ErrTooLarge), and ErrCorrupt for anything malformed (including
// other magic values and undecodable compressed payloads).
func DecodeBatches(b []byte, budget *int) ([]Batch, error) {
	left := *budget // taken off *budget only when every batch decodes
	var out []Batch
	for len(b) > 0 {
		if len(b) < batchHeaderLen {
			return nil, ErrCorrupt
		}
		n := lengthEnd + int64(int32(binary.BigEndian.Uint32(b[8:12])))
		if n < batchHeaderLen || n > int64(len(b)) {
			return nil, ErrCorrupt
		}
		raw := b[:n]
		b = b[n:]
		if raw[magicOff] != 2 {
			return nil, ErrCorrupt
		}
		var rb kmsg.RecordBatch
		if err := rb.ReadFrom(raw); err != nil {
			return nil, ErrCorrupt
		}
		if uint32(rb.CRC) != crc32.Checksum(raw[attrsOff:], castagnoli) {
			return nil, ErrCorrupt
		}
		if rb.NumRecords < 0 {
			return nil, ErrCorrupt
		}
		if int64(rb.NumRecords)*recordCharge > int64(left) {
			return nil, errBudget
		}
		recs := rb.Records
		if codec := int8(rb.Attributes & codecMask); codec != 0 {
			var err error
			recs, err = compress.Decode(codec, recs, left)
			switch {
			case errors.Is(err, compress.ErrUnknownCodec), errors.Is(err, compress.ErrTooLarge):
				return nil, fmt.Errorf("%w: %w", ErrUnsupportedCompression, err)
			case err != nil:
				return nil, ErrCorrupt
			}
		}
		batch := Batch{ProducerID: rb.ProducerID, ProducerEpoch: rb.ProducerEpoch, BaseSequence: rb.FirstSequence, Transactional: rb.Attributes&txnBit != 0}
		for i := int32(0); i < rb.NumRecords; i++ {
			l, w := binary.Varint(recs)
			if w <= 0 || l < 0 || int64(w)+l > int64(len(recs)) {
				return nil, ErrCorrupt
			}
			left -= max(w+int(l), recordCharge)
			if left < 0 {
				return nil, errBudget
			}
			var r kmsg.Record
			if err := r.ReadFrom(recs[:int64(w)+l]); err != nil {
				return nil, ErrCorrupt
			}
			recs = recs[int64(w)+l:]
			batch.Records = append(batch.Records, Record{
				Offset:    rb.FirstOffset + int64(r.OffsetDelta),
				Timestamp: rb.FirstTimestamp + r.TimestampDelta64,
				Key:       r.Key,
				Value:     r.Value,
				Headers:   len(r.Headers),
			})
		}
		if len(recs) != 0 {
			return nil, ErrCorrupt
		}
		out = append(out, batch)
	}
	*budget = left
	return out, nil
}

// EncodeBatch encodes recs (in offset order) as uncompressed RecordBatch v2,
// one batch per run of contiguous offsets, so gaps start a new batch. Records
// carry no headers; producer id, epoch and base sequence are -1. A record
// with Control is a transaction marker: a control batch of its own
// (appendControlBatch), as Kafka writes one per marker.
func EncodeBatch(recs []FetchedRecord) []byte {
	var out []byte
	for start := 0; start < len(recs); {
		if recs[start].Control != nil {
			out = appendControlBatch(out, recs[start])
			start++
			continue
		}
		end := start + 1
		for end < len(recs) && recs[end].Control == nil && recs[end].Offset == recs[end-1].Offset+1 {
			end++
		}
		out = appendBatch(out, recs[start:end])
		start = end
	}
	return out
}

// appendControlBatch appends a transaction marker as Kafka's leader writes
// it (MemoryRecords.writeEndTransactionalMarker in apache/kafka 4.4.0):
// magic 2, no compression, the transactional and control attributes, the
// transaction's producer id and the marker's epoch, base sequence -1, and
// one control record whose key is the control record type (version 0,
// type 0 abort, 1 commit; ControlRecordType) and whose value is the end
// transaction marker (version 0, the coordinator epoch; EndTransactionMarker).
// Clients skip a control batch and move their position past it.
func appendControlBatch(dst []byte, m FetchedRecord) []byte {
	key := make([]byte, 4)
	binary.BigEndian.PutUint16(key[0:2], 0)
	if m.Control.Commit {
		binary.BigEndian.PutUint16(key[2:4], 1)
	}
	value := make([]byte, 6)
	binary.BigEndian.PutUint16(value[0:2], 0)
	binary.BigEndian.PutUint32(value[2:6], uint32(m.Control.CoordinatorEpoch))
	body := appendRecord(nil, 0, 0, key, value)
	rb := kmsg.RecordBatch{
		FirstOffset:          m.Offset,
		Length:               int32(batchHeaderLen - lengthEnd + len(body)),
		PartitionLeaderEpoch: -1,
		Magic:                2,
		Attributes:           txnBit | controlBit,
		LastOffsetDelta:      0,
		FirstTimestamp:       m.Timestamp,
		MaxTimestamp:         m.Timestamp,
		ProducerID:           m.Control.ProducerID,
		ProducerEpoch:        m.Control.ProducerEpoch,
		FirstSequence:        -1,
		NumRecords:           1,
		Records:              body,
	}
	start := len(dst)
	dst = rb.AppendTo(dst)
	batch := dst[start:]
	binary.BigEndian.PutUint32(batch[crcOff:attrsOff], crc32.Checksum(batch[attrsOff:], castagnoli))
	return dst
}

func appendBatch(dst []byte, run []FetchedRecord) []byte {
	base, firstTs := run[0].Offset, run[0].Timestamp
	maxTs := firstTs
	var body []byte
	for i, r := range run {
		if r.Timestamp > maxTs {
			maxTs = r.Timestamp
		}
		body = appendRecord(body, int32(i), r.Timestamp-firstTs, r.Key, r.Value)
	}
	rb := kmsg.RecordBatch{
		FirstOffset:          base,
		Length:               int32(batchHeaderLen - lengthEnd + len(body)),
		PartitionLeaderEpoch: -1,
		Magic:                2,
		LastOffsetDelta:      int32(len(run) - 1),
		FirstTimestamp:       firstTs,
		MaxTimestamp:         maxTs,
		ProducerID:           -1,
		ProducerEpoch:        -1,
		FirstSequence:        -1,
		NumRecords:           int32(len(run)),
		Records:              body,
	}
	start := len(dst)
	dst = rb.AppendTo(dst)
	batch := dst[start:]
	binary.BigEndian.PutUint32(batch[crcOff:attrsOff], crc32.Checksum(batch[attrsOff:], castagnoli))
	return dst
}

func appendRecord(dst []byte, offsetDelta int32, tsDelta int64, key, value []byte) []byte {
	var body []byte
	body = append(body, 0) // attributes
	body = binary.AppendVarint(body, tsDelta)
	body = binary.AppendVarint(body, int64(offsetDelta))
	body = appendVarintBytes(body, key)
	body = appendVarintBytes(body, value)
	body = binary.AppendVarint(body, 0) // header count
	dst = binary.AppendVarint(dst, int64(len(body)))
	return append(dst, body...)
}

func appendVarintBytes(dst, b []byte) []byte {
	if b == nil {
		return binary.AppendVarint(dst, -1)
	}
	dst = binary.AppendVarint(dst, int64(len(b)))
	return append(dst, b...)
}

// EncodeGapBatch encodes one empty RecordBatch v2 spanning offsets
// [from, to): NumRecords 0, FirstOffset from, LastOffsetDelta to-1-from, no
// timestamp (-1) and no producer (-1). This is the shape compaction leaves
// when it removes every record of a batch (KAFKA-5443); clients move their
// fetch position to its last offset + 1. Ruling R19 uses it for a tail gap:
// the host has no record between the fetch offset and the high watermark.
// It returns nil when to <= from. A span wider than an int32 delta is cut
// short; the client's next fetch gets the rest.
func EncodeGapBatch(from, to int64) []byte {
	if to <= from {
		return nil
	}
	if to-1-from > math.MaxInt32 {
		to = from + 1 + math.MaxInt32
	}
	rb := kmsg.RecordBatch{
		FirstOffset:          from,
		Length:               int32(batchHeaderLen - lengthEnd),
		PartitionLeaderEpoch: -1,
		Magic:                2,
		LastOffsetDelta:      int32(to - 1 - from),
		FirstTimestamp:       -1,
		MaxTimestamp:         -1,
		ProducerID:           -1,
		ProducerEpoch:        -1,
		FirstSequence:        -1,
		NumRecords:           0,
		Records:              []byte{},
	}
	b := rb.AppendTo(nil)
	binary.BigEndian.PutUint32(b[crcOff:attrsOff], crc32.Checksum(b[attrsOff:], castagnoli))
	return b
}
