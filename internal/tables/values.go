package tables

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"math/bits"
	"strconv"
	"strings"
	"time"
)

// Simulator column types (IcebergField.type).
const (
	typeInt       = "int"
	typeLong      = "long"
	typeString    = "string"
	typeTimestamp = "timestamp"
	typeDouble    = "double"
	// typeDate is the result type of the day transform; no column has it.
	typeDate = "date"
)

// icebergTypeName is the served Iceberg type of a simulator type: timestamp
// columns are timestamptz, shifted to wall clock by epochMs (spec 6.5, BQ8).
func icebergTypeName(t string) string {
	if t == typeTimestamp {
		return "timestamptz"
	}
	return t
}

// value is a served value: nil, int32, int64, float64 or string. Timestamps
// are int64 microseconds since the epoch, already shifted; dates are int32
// days.
type value = any

// converter turns host JSON values into served values for one table version.
type converter struct {
	epochMs int64
}

// column converts a host JSON value (string, json.Number, float64 or nil) of a
// column of type t to its served value. Timestamps (sim milliseconds) are
// shifted by epochMs and become microseconds.
func (c converter) column(t string, v any) (value, error) {
	if v == nil {
		return nil, nil
	}
	switch t {
	case typeString:
		s, ok := v.(string)
		if !ok {
			return nil, fmt.Errorf("a string column needs a string, got %v", v)
		}
		return s, nil
	case typeInt:
		n, err := asInt(v)
		if err != nil {
			return nil, err
		}
		if n < math.MinInt32 || n > math.MaxInt32 {
			return nil, fmt.Errorf("int value %d out of range", n)
		}
		return int32(n), nil
	case typeLong:
		return asInt(v)
	case typeTimestamp:
		ms, err := asInt(v)
		if err != nil {
			return nil, err
		}
		return (ms + c.epochMs) * 1000, nil
	case typeDouble:
		return asFloat(v)
	case typeDate:
		n, err := asInt(v)
		if err != nil {
			return nil, err
		}
		return int32(n), nil
	}
	return nil, fmt.Errorf("unsupported column type %q", t)
}

func asInt(v any) (int64, error) {
	switch x := v.(type) {
	case json.Number:
		if n, err := x.Int64(); err == nil {
			return n, nil
		}
		f, err := x.Float64()
		if err != nil || f != math.Trunc(f) {
			return 0, fmt.Errorf("not an integer: %s", x)
		}
		return int64(f), nil
	case float64:
		if x != math.Trunc(x) {
			return 0, fmt.Errorf("not an integer: %v", x)
		}
		return int64(x), nil
	case int64:
		return x, nil
	case int:
		return int64(x), nil
	case int32:
		return int64(x), nil
	}
	return 0, fmt.Errorf("not a number: %v", v)
}

func asFloat(v any) (float64, error) {
	switch x := v.(type) {
	case json.Number:
		return x.Float64()
	case float64:
		return x, nil
	case int64:
		return float64(x), nil
	case int:
		return float64(x), nil
	}
	return 0, fmt.Errorf("not a number: %v", v)
}

// singleValue is Iceberg's single-value binary serialization (table spec,
// Appendix D) of a served value of type t: int and date 4 bytes, long and
// timestamptz 8 bytes, double 8 bytes, all little-endian; string UTF-8.
func singleValue(t string, v value) ([]byte, error) {
	switch t {
	case typeInt, typeDate:
		n, ok := v.(int32)
		if !ok {
			return nil, fmt.Errorf("bound of %s: want int32, got %T", t, v)
		}
		b := make([]byte, 4)
		binary.LittleEndian.PutUint32(b, uint32(n))
		return b, nil
	case typeLong, typeTimestamp:
		n, ok := v.(int64)
		if !ok {
			return nil, fmt.Errorf("bound of %s: want int64, got %T", t, v)
		}
		b := make([]byte, 8)
		binary.LittleEndian.PutUint64(b, uint64(n))
		return b, nil
	case typeDouble:
		f, ok := v.(float64)
		if !ok {
			return nil, fmt.Errorf("bound of double: want float64, got %T", v)
		}
		b := make([]byte, 8)
		binary.LittleEndian.PutUint64(b, math.Float64bits(f))
		return b, nil
	case typeString:
		s, ok := v.(string)
		if !ok {
			return nil, fmt.Errorf("bound of string: want string, got %T", v)
		}
		return []byte(s), nil
	}
	return nil, fmt.Errorf("no binary form for type %q", t)
}

// ---- partition transforms ----

type transform struct {
	kind string // identity, bucket, truncate, year, month, day, hour
	n    int    // bucket count or truncate width
}

func parseTransform(s string) (transform, error) {
	for _, k := range []string{"bucket", "truncate"} {
		if strings.HasPrefix(s, k+"[") && strings.HasSuffix(s, "]") {
			n, err := strconv.Atoi(s[len(k)+1 : len(s)-1])
			if err != nil || n < 1 {
				return transform{}, fmt.Errorf("bad transform %q", s)
			}
			return transform{kind: k, n: n}, nil
		}
	}
	switch s {
	case "identity", "year", "month", "day", "hour":
		return transform{kind: s}, nil
	}
	return transform{}, fmt.Errorf("unsupported transform %q", s)
}

// resultType is the partition value type of a transform over a source type.
func (t transform) resultType(source string) string {
	switch t.kind {
	case "identity", "truncate":
		return source
	case "day":
		return typeDate
	default: // bucket, year, month, hour
		return typeInt
	}
}

// timeDependent reports whether the served partition value differs from the
// simulator's because the source is a shifted timestamp.
func (t transform) timeDependent(source string) bool {
	return source == typeTimestamp
}

const (
	microsPerHour = int64(3600) * 1e6
	microsPerDay  = 24 * microsPerHour
)

func floorDiv(a, b int64) int64 {
	q := a / b
	if (a%b != 0) && ((a < 0) != (b < 0)) {
		q--
	}
	return q
}

// civilFromDays is H. Hinnant's days -> (year, month 1-12, day).
func civilFromDays(days int64) (int64, int64, int64) {
	z := days + 719468
	era := floorDiv(z, 146097)
	doe := z - era*146097
	yoe := (doe - doe/1460 + doe/36524 - doe/146096) / 365
	y := yoe + era*400
	doy := doe - (365*yoe + yoe/4 - yoe/100)
	mp := (5*doy + 2) / 153
	d := doy - (153*mp+2)/5 + 1
	m := mp + 3
	if mp >= 10 {
		m = mp - 9
	}
	if m <= 2 {
		y++
	}
	return y, m, d
}

// apply is the transform of a served source value (timestamps in micros).
func (t transform) apply(source string, v value) (value, error) {
	if v == nil {
		return nil, nil
	}
	switch t.kind {
	case "identity":
		return v, nil
	case "bucket":
		h, err := bucketHash(source, v)
		if err != nil {
			return nil, err
		}
		return int32((h & math.MaxInt32) % int32(t.n)), nil
	case "truncate":
		switch x := v.(type) {
		case int32:
			w := int32(t.n)
			return x - (((x % w) + w) % w), nil
		case int64:
			w := int64(t.n)
			return x - (((x % w) + w) % w), nil
		case string:
			r := []rune(x)
			if len(r) > t.n {
				r = r[:t.n]
			}
			return string(r), nil
		}
		return nil, fmt.Errorf("truncate of %T", v)
	case "year", "month", "day", "hour":
		us, ok := v.(int64)
		if !ok {
			return nil, fmt.Errorf("%s of %T", t.kind, v)
		}
		if t.kind == "hour" {
			return int32(floorDiv(us, microsPerHour)), nil
		}
		days := floorDiv(us, microsPerDay)
		if t.kind == "day" {
			return int32(days), nil
		}
		y, m, _ := civilFromDays(days)
		if t.kind == "year" {
			return int32(y - 1970), nil
		}
		return int32((y-1970)*12 + m - 1), nil
	}
	return nil, fmt.Errorf("unsupported transform %q", t.kind)
}

// bucketHash is the spec's 32-bit hash (Appendix B): int, long and
// timestamptz hash the 8-byte little-endian long, string its UTF-8 bytes.
func bucketHash(source string, v value) (int32, error) {
	b := make([]byte, 8)
	switch x := v.(type) {
	case int32:
		binary.LittleEndian.PutUint64(b, uint64(int64(x)))
	case int64:
		binary.LittleEndian.PutUint64(b, uint64(x))
	case string:
		b = []byte(x)
	default:
		return 0, fmt.Errorf("cannot bucket %s", source)
	}
	return int32(murmur3(b)), nil
}

// murmur3 is MurmurHash3_x86_32 with seed 0.
func murmur3(data []byte) uint32 {
	const c1, c2 = 0xcc9e2d51, 0x1b873593
	var h uint32
	n := len(data) &^ 3
	for i := 0; i < n; i += 4 {
		k := binary.LittleEndian.Uint32(data[i:])
		k *= c1
		k = bits.RotateLeft32(k, 15)
		k *= c2
		h ^= k
		h = bits.RotateLeft32(h, 13)
		h = h*5 + 0xe6546b64
	}
	var k uint32
	switch len(data) & 3 {
	case 3:
		k ^= uint32(data[n+2]) << 16
		fallthrough
	case 2:
		k ^= uint32(data[n+1]) << 8
		fallthrough
	case 1:
		k ^= uint32(data[n])
		k *= c1
		k = bits.RotateLeft32(k, 15)
		k *= c2
		h ^= k
	}
	h ^= uint32(len(data))
	h ^= h >> 16
	h *= 0x85ebca6b
	h ^= h >> 13
	h *= 0xc2b2ae35
	h ^= h >> 16
	return h
}

// humanPartition is a partition value as a path segment, the way Iceberg's
// PartitionSpec.partitionToPath spells it.
func humanPartition(t transform, v value) string {
	if v == nil {
		return "null"
	}
	switch t.kind {
	case "year":
		return strconv.Itoa(1970 + int(v.(int32)))
	case "month":
		m := int(v.(int32))
		y := 1970 + floorDivInt(m, 12)
		return fmt.Sprintf("%04d-%02d", y, m-(y-1970)*12+1)
	case "day":
		return time.Unix(int64(v.(int32))*86400, 0).UTC().Format("2006-01-02")
	case "hour":
		return time.Unix(int64(v.(int32))*3600, 0).UTC().Format("2006-01-02-15")
	}
	switch x := v.(type) {
	case int32:
		return strconv.FormatInt(int64(x), 10)
	case int64:
		return strconv.FormatInt(x, 10)
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64)
	case string:
		return x
	}
	return fmt.Sprint(v)
}

func floorDivInt(a, b int) int { return int(floorDiv(int64(a), int64(b))) }
