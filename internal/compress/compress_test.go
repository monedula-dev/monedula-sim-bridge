package compress

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/klauspost/compress/s2"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
)

func gz(b []byte) []byte {
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	w.Write(b)
	w.Close()
	return buf.Bytes()
}

func xerial(b []byte, chunk int) []byte {
	out := append([]byte(nil), xerialPrefix...)
	out = append(out, 0, 0, 0, 1, 0, 0, 0, 1)
	for len(b) > 0 {
		n := min(chunk, len(b))
		blk := s2.EncodeSnappy(nil, b[:n])
		out = binary.BigEndian.AppendUint32(out, uint32(len(blk)))
		out = append(out, blk...)
		b = b[n:]
	}
	return out
}

func lz4f(b []byte) []byte {
	var buf bytes.Buffer
	w := lz4.NewWriter(&buf)
	w.Write(b)
	w.Close()
	return buf.Bytes()
}

func zst(b []byte) []byte {
	w, _ := zstd.NewWriter(nil)
	return w.EncodeAll(b, nil)
}

type enc struct {
	name  string
	codec int8
	f     func([]byte) []byte
}

var encoders = []enc{
	{"gzip", Gzip, gz},
	{"snappy raw", Snappy, func(b []byte) []byte { return s2.EncodeSnappy(nil, b) }},
	{"snappy xerial", Snappy, func(b []byte) []byte { return xerial(b, 1000) }},
	{"lz4", LZ4, lz4f},
	{"zstd", Zstd, zst},
}

func TestRoundTrip(t *testing.T) {
	plain := bytes.Repeat([]byte("hello kafka "), 500)
	for _, e := range encoders {
		got, err := Decode(e.codec, e.f(plain), 1<<20)
		if err != nil || !bytes.Equal(got, plain) {
			t.Errorf("%s: err %v, equal %v", e.name, err, bytes.Equal(got, plain))
		}
	}
}

func TestUnknownCodec(t *testing.T) {
	for _, c := range []int8{0, 5, 7, -1} {
		if _, err := Decode(c, []byte("x"), 100); !errors.Is(err, ErrUnknownCodec) {
			t.Errorf("codec %d: %v", c, err)
		}
	}
}

func TestTruncated(t *testing.T) {
	plain := bytes.Repeat([]byte("0123456789abcdef"), 400)
	for _, e := range encoders {
		full := e.f(plain)
		for _, cut := range []int{len(full) / 2, len(full) - 3} {
			_, err := Decode(e.codec, full[:cut], 1<<20)
			if err == nil || errors.Is(err, ErrUnknownCodec) || errors.Is(err, ErrTooLarge) {
				t.Errorf("%s cut %d: err %v", e.name, cut, err)
			}
		}
	}
}

func TestBombSmallLimit(t *testing.T) {
	plain := make([]byte, 100000)
	for _, e := range encoders {
		if _, err := Decode(e.codec, e.f(plain), 50000); !errors.Is(err, ErrTooLarge) {
			t.Errorf("%s: %v", e.name, err)
		}
		if got, err := Decode(e.codec, e.f(plain), len(plain)); err != nil || len(got) != len(plain) {
			t.Errorf("%s at exactly the limit: %d, %v", e.name, len(got), err)
		}
	}
}

func TestBomb65MiB(t *testing.T) {
	plain := make([]byte, 65<<20)
	for _, e := range encoders {
		if _, err := Decode(e.codec, e.f(plain), 64<<20); !errors.Is(err, ErrTooLarge) {
			t.Errorf("%s: %v", e.name, err)
		}
	}
}
