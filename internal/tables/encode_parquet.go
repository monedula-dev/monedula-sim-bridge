package tables

import (
	"bytes"
	"fmt"
	"reflect"

	"github.com/parquet-go/parquet-go"
)

// Reserved field ids of a position delete file (table spec, "Position Delete
// Files").
const (
	fieldIDDeleteFilePath = 2147483546
	fieldIDDeletePos      = 2147483545
	// fieldIDRowPosition is _pos, the field a deletion vector blob is for.
	fieldIDRowPosition = 2147483545
)

// pqColumn is one Parquet column with its Iceberg field id.
type pqColumn struct {
	id       int
	name     string
	typ      string // a simulator type
	required bool
}

// orderedGroup is a Parquet group whose fields keep the schema's order
// (parquet.Group sorts them by name).
type orderedGroup struct {
	parquet.Group
	fields []parquet.Field
}

func (g orderedGroup) Fields() []parquet.Field { return g.fields }

type namedField struct {
	parquet.Node
	name string
}

func (f namedField) Name() string                      { return f.name }
func (f namedField) Value(reflect.Value) reflect.Value { return reflect.Value{} }

func leafNode(t string) (parquet.Node, error) {
	switch t {
	case typeInt:
		return parquet.Leaf(parquet.Int32Type), nil
	case typeLong:
		return parquet.Leaf(parquet.Int64Type), nil
	case typeDouble:
		return parquet.Leaf(parquet.DoubleType), nil
	case typeString:
		return parquet.String(), nil
	case typeTimestamp:
		return parquet.TimestampAdjusted(parquet.Microsecond, true), nil
	case typeDate:
		return parquet.Date(), nil
	}
	return nil, fmt.Errorf("no Parquet type for %q", t)
}

func pqValue(t string, v value) (parquet.Value, error) {
	switch x := v.(type) {
	case int32:
		if t == typeInt || t == typeDate {
			return parquet.Int32Value(x), nil
		}
	case int64:
		if t == typeLong || t == typeTimestamp {
			return parquet.Int64Value(x), nil
		}
	case float64:
		if t == typeDouble {
			return parquet.DoubleValue(x), nil
		}
	case string:
		if t == typeString {
			return parquet.ByteArrayValue([]byte(x)), nil
		}
	}
	return parquet.Value{}, fmt.Errorf("value %v (%T) does not fit type %s", v, v, t)
}

// writeParquet encodes rows (one served value per column, nil for null) as a
// Parquet file with one row group, data page v1, PLAIN encoding and field ids
// on every column. PLAIN because parquet-go's default for strings,
// DELTA_LENGTH_BYTE_ARRAY, is not readable by pyarrow as a dictionary column
// (PyIceberg reads a position delete file's file_path that way).
func writeParquet(cols []pqColumn, rows [][]value) ([]byte, error) {
	fields := make([]parquet.Field, len(cols))
	group := parquet.Group{}
	for i, c := range cols {
		leaf, err := leafNode(c.typ)
		if err != nil {
			return nil, err
		}
		var n parquet.Node = leaf
		if c.required {
			n = parquet.Required(n)
		} else {
			n = parquet.Optional(n)
		}
		n = parquet.FieldID(n, c.id)
		fields[i] = namedField{Node: n, name: c.name}
		group[c.name] = n
	}
	schema := parquet.NewSchema("table", orderedGroup{Group: group, fields: fields})
	var buf bytes.Buffer
	w := parquet.NewWriter(&buf, schema,
		parquet.DataPageVersion(1),
		parquet.DefaultEncoding(&parquet.Plain),
		parquet.CreatedBy("monedula-sim-bridge", "", ""),
	)
	out := make([]parquet.Row, 0, len(rows))
	for _, r := range rows {
		if len(r) != len(cols) {
			return nil, fmt.Errorf("row has %d values for %d columns", len(r), len(cols))
		}
		row := make(parquet.Row, len(cols))
		for i, c := range cols {
			v := r[i]
			if v == nil {
				if c.required {
					return nil, fmt.Errorf("null in required column %s", c.name)
				}
				row[i] = parquet.NullValue().Level(0, 0, i)
				continue
			}
			pv, err := pqValue(c.typ, v)
			if err != nil {
				return nil, fmt.Errorf("column %s: %w", c.name, err)
			}
			def := 1
			if c.required {
				def = 0
			}
			row[i] = pv.Level(0, def, i)
		}
		out = append(out, row)
	}
	if len(out) > 0 {
		if _, err := w.WriteRows(out); err != nil {
			return nil, err
		}
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
