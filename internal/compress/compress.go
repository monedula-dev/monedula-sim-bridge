// Package compress decompresses the record sections of produced batches.
package compress

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/klauspost/compress/s2"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
)

// RecordBatch attribute codes.
const (
	Gzip   int8 = 1
	Snappy int8 = 2
	LZ4    int8 = 3
	Zstd   int8 = 4
)

var (
	// ErrUnknownCodec means the codec is not one of gzip, snappy, lz4, zstd.
	ErrUnknownCodec = errors.New("compress: unknown codec")
	// ErrTooLarge means the decompressed data would exceed the limit.
	ErrTooLarge = errors.New("compress: decompressed size over the limit")
)

var xerialPrefix = []byte{0x82, 'S', 'N', 'A', 'P', 'P', 'Y', 0}

// Decode decompresses b with codec and returns at most limit bytes; more
// gives ErrTooLarge. The limit is enforced while decompressing. Malformed
// input returns another error.
func Decode(codec int8, b []byte, limit int) ([]byte, error) {
	switch codec {
	case Gzip:
		zr, err := gzip.NewReader(bytes.NewReader(b))
		if err != nil {
			return nil, err
		}
		return readBounded(zr, limit)
	case Snappy:
		if len(b) >= 16 && bytes.HasPrefix(b, xerialPrefix) {
			return xerialDecode(b[16:], limit)
		}
		return snappyBlock(b, limit)
	case LZ4:
		return readBounded(lz4.NewReader(bytes.NewReader(b)), limit)
	case Zstd:
		// The decoder rejects a frame declaring more than the bound before
		// allocating and stops one that outgrows it. Its bound has a floor.
		zd, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(uint64(max(limit, 1<<10))))
		if err != nil {
			return nil, err
		}
		defer zd.Close()
		out, err := zd.DecodeAll(b, nil)
		if errors.Is(err, zstd.ErrDecoderSizeExceeded) {
			return nil, fmt.Errorf("%w: %w", ErrTooLarge, err)
		}
		if err != nil {
			return nil, err
		}
		if len(out) > limit {
			return nil, ErrTooLarge
		}
		return out, nil
	}
	return nil, fmt.Errorf("%w %d", ErrUnknownCodec, codec)
}

func readBounded(r io.Reader, limit int) ([]byte, error) {
	out, err := io.ReadAll(io.LimitReader(r, int64(limit)+1))
	if err != nil {
		return nil, err
	}
	if len(out) > limit {
		return nil, ErrTooLarge
	}
	return out, nil
}

// snappyBlock decodes one raw snappy block, checking the declared length
// before the decoder allocates it.
func snappyBlock(b []byte, limit int) ([]byte, error) {
	n, err := s2.DecodedLen(b)
	if err != nil {
		return nil, err
	}
	if n > limit {
		return nil, ErrTooLarge
	}
	return s2.Decode(nil, b)
}

// xerialDecode decodes the chunks after the 16-byte xerial header: repeated
// [int32 big-endian length][raw snappy block].
func xerialDecode(b []byte, limit int) ([]byte, error) {
	var out []byte
	for len(b) > 0 {
		if len(b) < 4 {
			return nil, errors.New("compress: truncated xerial chunk header")
		}
		size := int64(int32(binary.BigEndian.Uint32(b)))
		b = b[4:]
		if size < 0 || size > int64(len(b)) {
			return nil, errors.New("compress: bad xerial chunk length")
		}
		blk, err := snappyBlock(b[:size], limit-len(out))
		if err != nil {
			return nil, err
		}
		out = append(out, blk...)
		b = b[size:]
	}
	return out, nil
}
