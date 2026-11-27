package tables

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/twmb/avro"
	"github.com/twmb/avro/ocf"
)

// The Avro schemas of manifests and manifest lists follow the table spec's
// manifest_entry, data_file and manifest_file structs with their field ids,
// in the shape Iceberg's Java writer gives them (record names r2, r102,
// r508, maps as arrays of k<id>_v<id> records with logicalType map).

func optional(t any) []any { return []any{"null", t} }

func avroField(name string, t any, id int, opt bool) map[string]any {
	f := map[string]any{"name": name, "field-id": id}
	if opt {
		f["type"] = optional(t)
		f["default"] = nil
	} else {
		f["type"] = t
	}
	return f
}

func avroMap(keyID, valueID int, valueType string) map[string]any {
	return map[string]any{
		"type":        "array",
		"logicalType": "map",
		"items": map[string]any{
			"type": "record",
			"name": fmt.Sprintf("k%d_v%d", keyID, valueID),
			"fields": []any{
				map[string]any{"name": "key", "type": "int", "field-id": keyID},
				map[string]any{"name": "value", "type": valueType, "field-id": valueID},
			},
		},
	}
}

func avroList(elementID int, itemType string) map[string]any {
	return map[string]any{"type": "array", "items": itemType, "element-id": elementID}
}

// avroPrimitive is the Avro type of a served value type.
func avroPrimitive(t string) any {
	switch t {
	case typeInt:
		return "int"
	case typeLong:
		return "long"
	case typeString:
		return "string"
	case typeDouble:
		return "double"
	case typeDate:
		return map[string]any{"type": "int", "logicalType": "date"}
	case typeTimestamp:
		return map[string]any{"type": "long", "logicalType": "timestamp-micros", "adjust-to-utc": true}
	}
	return "string"
}

// avroName makes a partition field name a valid Avro name the way Iceberg's
// AvroSchemaUtil.makeCompatibleName does: a character that is not a letter,
// digit or underscore becomes _x<HEX>, a leading digit _<digit>.
func avroName(name string) string {
	ok := func(r rune, first bool) bool {
		return r == '_' || (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (!first && r >= '0' && r <= '9')
	}
	valid := name != ""
	for i, r := range name {
		if !ok(r, i == 0) {
			valid = false
			break
		}
	}
	if valid {
		return name
	}
	var b strings.Builder
	for i, r := range name {
		switch {
		case ok(r, i == 0):
			b.WriteRune(r)
		case r >= '0' && r <= '9':
			b.WriteString("_" + string(r))
		default:
			b.WriteString("_x" + strings.ToUpper(strconv.FormatInt(int64(r), 16)))
		}
	}
	return b.String()
}

// partType is one field of a manifest's partition struct.
type partType struct {
	id   int
	name string
	typ  string // result type
}

func manifestEntrySchema(formatVersion int, part []partType) (string, error) {
	pfields := make([]any, len(part))
	for i, p := range part {
		pfields[i] = avroField(avroName(p.name), avroPrimitive(p.typ), p.id, true)
	}
	df := []any{
		avroField("content", "int", 134, false),
		avroField("file_path", "string", 100, false),
		avroField("file_format", "string", 101, false),
		avroField("partition", map[string]any{"type": "record", "name": "r102", "fields": pfields}, 102, false),
		avroField("record_count", "long", 103, false),
		avroField("file_size_in_bytes", "long", 104, false),
		avroField("column_sizes", avroMap(117, 118, "long"), 108, true),
		avroField("value_counts", avroMap(119, 120, "long"), 109, true),
		avroField("null_value_counts", avroMap(121, 122, "long"), 110, true),
		avroField("nan_value_counts", avroMap(138, 139, "long"), 137, true),
		avroField("lower_bounds", avroMap(126, 127, "bytes"), 125, true),
		avroField("upper_bounds", avroMap(129, 130, "bytes"), 128, true),
		avroField("key_metadata", "bytes", 131, true),
		avroField("split_offsets", avroList(133, "long"), 132, true),
		avroField("equality_ids", avroList(136, "int"), 135, true),
		avroField("sort_order_id", "int", 140, true),
	}
	if formatVersion >= 3 {
		df = append(df, avroField("first_row_id", "long", 142, true))
	}
	df = append(df, avroField("referenced_data_file", "string", 143, true))
	if formatVersion >= 3 {
		df = append(df,
			avroField("content_offset", "long", 144, true),
			avroField("content_size_in_bytes", "long", 145, true))
	}
	s := map[string]any{
		"type": "record",
		"name": "manifest_entry",
		"fields": []any{
			avroField("status", "int", 0, false),
			avroField("snapshot_id", "long", 1, true),
			avroField("sequence_number", "long", 3, true),
			avroField("file_sequence_number", "long", 4, true),
			avroField("data_file", map[string]any{"type": "record", "name": "r2", "fields": df}, 2, false),
		},
	}
	b, err := json.Marshal(s)
	return string(b), err
}

func manifestListSchema(formatVersion int) (string, error) {
	summary := map[string]any{
		"type": "record",
		"name": "r508",
		"fields": []any{
			avroField("contains_null", "boolean", 509, false),
			avroField("contains_nan", "boolean", 518, true),
			avroField("lower_bound", "bytes", 510, true),
			avroField("upper_bound", "bytes", 511, true),
		},
	}
	fields := []any{
		avroField("manifest_path", "string", 500, false),
		avroField("manifest_length", "long", 501, false),
		avroField("partition_spec_id", "int", 502, false),
		avroField("content", "int", 517, false),
		avroField("sequence_number", "long", 515, false),
		avroField("min_sequence_number", "long", 516, false),
		avroField("added_snapshot_id", "long", 503, false),
		avroField("added_files_count", "int", 504, false),
		avroField("existing_files_count", "int", 505, false),
		avroField("deleted_files_count", "int", 506, false),
		avroField("added_rows_count", "long", 512, false),
		avroField("existing_rows_count", "long", 513, false),
		avroField("deleted_rows_count", "long", 514, false),
		avroField("partitions", map[string]any{"type": "array", "items": summary, "element-id": 508}, 507, true),
		avroField("key_metadata", "bytes", 519, true),
	}
	if formatVersion >= 3 {
		fields = append(fields, avroField("first_row_id", "long", 520, true))
	}
	b, err := json.Marshal(map[string]any{"type": "record", "name": "manifest_file", "fields": fields})
	return string(b), err
}

// writeOCF encodes records as an Avro object container file with the given
// header metadata, deflate-compressed as Iceberg's Java writer does by
// default. The header must name its codec: PyIceberg (0.12) reads a header
// without avro.codec as gzip, which it does not support, and the null codec
// is written without the key. The sync marker is derived from seed so
// the same input always gives the same bytes.
func writeOCF(schemaJSON string, meta map[string]string, records []map[string]any, seed string) ([]byte, error) {
	s, err := avro.Parse(schemaJSON)
	if err != nil {
		return nil, fmt.Errorf("avro schema: %w", err)
	}
	m := make(map[string][]byte, len(meta))
	for k, v := range meta {
		m[k] = []byte(v)
	}
	var sync [16]byte
	copy(sync[:], []byte(strings.ReplaceAll(nameUUID(seed), "-", ""))[:16])
	var buf bytes.Buffer
	w, err := ocf.NewWriter(&buf, s, ocf.WithMetadata(m), ocf.WithSyncMarker(sync), ocf.WithCodec(ocf.DeflateCodec(-1)))
	if err != nil {
		return nil, err
	}
	for _, r := range records {
		if err := w.Encode(r); err != nil {
			w.Close()
			return nil, fmt.Errorf("avro encode: %w", err)
		}
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// kvInt64 is a map<int, long> in the Avro array-of-records form.
func kvInt64(m map[int]int64) any {
	if m == nil {
		return nil
	}
	out := make([]any, 0, len(m))
	for _, k := range sortedKeys(m) {
		out = append(out, map[string]any{"key": int32(k), "value": m[k]})
	}
	return out
}

// kvBytes is a map<int, binary> in the Avro array-of-records form.
func kvBytes(m map[int][]byte) any {
	if m == nil {
		return nil
	}
	out := make([]any, 0, len(m))
	for _, k := range sortedKeys(m) {
		out = append(out, map[string]any{"key": int32(k), "value": m[k]})
	}
	return out
}
