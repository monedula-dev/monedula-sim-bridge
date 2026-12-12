package tables

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"
)

// The spec's hash examples (Appendix B).
func TestBucketHashSpecExamples(t *testing.T) {
	for _, c := range []struct {
		typ  string
		v    value
		want int32
	}{{typeInt, int32(34), 2017239379}, {typeLong, int64(34), 2017239379}, {typeString, "iceberg", 1210000089}} {
		if got, _ := bucketHash(c.typ, c.v); got != c.want {
			t.Errorf("hash(%v) = %d, want %d", c.v, got, c.want)
		}
	}
}

func TestTimeTransforms(t *testing.T) {
	us := time.Date(2017, 11, 16, 22, 31, 8, 0, time.UTC).UnixMicro()
	for kind, want := range map[string]int32{"year": 47, "month": 574, "day": 17486, "hour": 17486*24 + 22} {
		got, err := transform{kind: kind}.apply(typeTimestamp, us)
		if err != nil || got != want {
			t.Errorf("%s = %v (%v), want %d", kind, got, err, want)
		}
	}
	// Floor before the epoch.
	if got, _ := (transform{kind: "day"}).apply(typeTimestamp, int64(-1)); got != int32(-1) {
		t.Errorf("day(-1us) = %v", got)
	}
	for d := int64(-800); d < 800; d += 37 {
		y, m, dd := civilFromDays(d * 30)
		if daysFromCivil(y, m, dd) != d*30 {
			t.Fatalf("civil round trip at %d", d*30)
		}
	}
	if humanPartition(transform{kind: "day"}, int32(17486)) != "2017-11-16" || humanPartition(transform{kind: "hour"}, int32(17486*24+22)) != "2017-11-16-22" ||
		humanPartition(transform{kind: "month"}, int32(574)) != "2017-11" || humanPartition(transform{kind: "year"}, int32(47)) != "2017" {
		t.Error("human partition values")
	}
}

func TestConverterShiftsTimestamps(t *testing.T) {
	c := converter{epochMs: 1000}
	v, err := c.column(typeTimestamp, json.Number("5"))
	if err != nil || v != int64(1005000) {
		t.Fatalf("timestamp: %v %v", v, err)
	}
	if _, err := c.column(typeInt, json.Number("3000000000")); err == nil {
		t.Error("an int out of range was accepted")
	}
	b, _ := singleValue(typeTimestamp, int64(1005000))
	if !bytes.Equal(b, []byte{0xc8, 0x55, 0x0f, 0, 0, 0, 0, 0}) {
		t.Errorf("binary %x", b)
	}
}

func TestAvroNames(t *testing.T) {
	for in, want := range map[string]string{
		"ts_day": "ts_day", "redpanda.timestamp_hour": "redpanda_x2Etimestamp_hour", "1st": "_1st",
		// Tableflow's metadata columns: the DEFAULT naming ($$) needs escaping,
		// the PORTABLE naming (cflt_metadata_*, the console's default) passes through.
		"$$offset": "_x24_x24offset", "cflt_metadata_offset": "cflt_metadata_offset",
	} {
		if got := avroName(in); got != want {
			t.Errorf("avroName(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestSplitName(t *testing.T) {
	ns, tbl := SplitName("lkc-sim.orders")
	if len(ns) != 1 || ns[0] != "lkc-sim" || tbl != "orders" {
		t.Error(ns, tbl)
	}
	if ns, tbl = SplitName("orders"); ns[0] != DefaultNamespace || tbl != "orders" {
		t.Error(ns, tbl)
	}
	if ns, tbl = SplitName("redpanda.orders~dlq"); ns[0] != "redpanda" || tbl != "orders~dlq" {
		t.Error(ns, tbl)
	}
}
