package tables

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"slices"
)

var puffinMagic = []byte{0x50, 0x46, 0x41, 0x31} // PFA1

// dvMagic starts a deletion-vector-v1 blob.
var dvMagic = []byte{0xD1, 0xD3, 0x39, 0x64}

// writeDV encodes one deletion vector as a Puffin file holding a single
// deletion-vector-v1 blob (Puffin spec). It returns the file and the blob's
// offset and length, which the manifest entry repeats as content_offset and
// content_size_in_bytes.
func writeDV(positions []int64, referencedDataFile string) (file []byte, offset, length int64, err error) {
	vec, err := roaring64(positions)
	if err != nil {
		return nil, 0, 0, err
	}
	var blob bytes.Buffer
	body := append(append([]byte{}, dvMagic...), vec...)
	if err := binary.Write(&blob, binary.BigEndian, uint32(len(body))); err != nil {
		return nil, 0, 0, err
	}
	blob.Write(body)
	if err := binary.Write(&blob, binary.BigEndian, crc32.ChecksumIEEE(body)); err != nil {
		return nil, 0, 0, err
	}

	var f bytes.Buffer
	f.Write(puffinMagic)
	offset = int64(f.Len())
	f.Write(blob.Bytes())
	length = int64(blob.Len())
	footer := map[string]any{
		"blobs": []any{map[string]any{
			"type":            "deletion-vector-v1",
			"fields":          []int{fieldIDRowPosition},
			"snapshot-id":     -1,
			"sequence-number": -1,
			"offset":          offset,
			"length":          length,
			"properties": map[string]string{
				"referenced-data-file": referencedDataFile,
				"cardinality":          fmt.Sprint(countUnique(positions)),
			},
		}},
		"properties": map[string]string{"created-by": "monedula-sim-bridge"},
	}
	payload, err := json.Marshal(footer)
	if err != nil {
		return nil, 0, 0, err
	}
	f.Write(puffinMagic)
	f.Write(payload)
	binary.Write(&f, binary.LittleEndian, int32(len(payload)))
	binary.Write(&f, binary.LittleEndian, int32(0)) // flags: not compressed
	f.Write(puffinMagic)
	return f.Bytes(), offset, length, nil
}

func countUnique(p []int64) int {
	s := slices.Clone(p)
	slices.Sort(s)
	return len(slices.Compact(s))
}

// roaring64 is the Roaring "portable" 64-bit serialization the spec names:
// the number of 32-bit bitmaps (8 bytes LE), then per key (ascending) the key
// (4 bytes LE) and a 32-bit Roaring bitmap in the portable format without
// run containers.
func roaring64(positions []int64) ([]byte, error) {
	byKey := map[uint32][]uint32{}
	for _, p := range positions {
		if p < 0 {
			return nil, fmt.Errorf("negative position %d", p)
		}
		k := uint32(uint64(p) >> 32)
		byKey[k] = append(byKey[k], uint32(uint64(p)))
	}
	keys := sortedKeys(byKey)
	var b bytes.Buffer
	binary.Write(&b, binary.LittleEndian, uint64(len(keys)))
	for _, k := range keys {
		binary.Write(&b, binary.LittleEndian, k)
		b.Write(roaring32(byKey[k]))
	}
	return b.Bytes(), nil
}

// roaring32 serializes a set of 32-bit values as a Roaring bitmap
// (RoaringFormatSpec, cookie 12346: no run containers, offsets present).
func roaring32(vals []uint32) []byte {
	s := slices.Clone(vals)
	slices.Sort(s)
	s = slices.Compact(s)
	type container struct {
		key  uint16
		lows []uint16
	}
	var cs []container
	for _, v := range s {
		hi, lo := uint16(v>>16), uint16(v)
		if len(cs) == 0 || cs[len(cs)-1].key != hi {
			cs = append(cs, container{key: hi})
		}
		cs[len(cs)-1].lows = append(cs[len(cs)-1].lows, lo)
	}
	const cookie = 12346
	var b bytes.Buffer
	binary.Write(&b, binary.LittleEndian, uint32(cookie))
	binary.Write(&b, binary.LittleEndian, uint32(len(cs)))
	for _, c := range cs {
		binary.Write(&b, binary.LittleEndian, c.key)
		binary.Write(&b, binary.LittleEndian, uint16(len(c.lows)-1))
	}
	// Offsets: from the start of this bitmap's serialization.
	off := uint32(b.Len() + 4*len(cs))
	for _, c := range cs {
		binary.Write(&b, binary.LittleEndian, off)
		if len(c.lows) > 4096 {
			off += 8192
		} else {
			off += uint32(2 * len(c.lows))
		}
	}
	for _, c := range cs {
		if len(c.lows) > 4096 {
			words := make([]uint64, 1024)
			for _, lo := range c.lows {
				words[lo/64] |= 1 << (lo % 64)
			}
			binary.Write(&b, binary.LittleEndian, words)
		} else {
			binary.Write(&b, binary.LittleEndian, c.lows)
		}
	}
	return b.Bytes()
}
