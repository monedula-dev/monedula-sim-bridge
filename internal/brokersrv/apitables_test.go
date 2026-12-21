package brokersrv

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"
)

// gatewayTable is Apache Iggy's Kafka gateway 0.2.0 table, as the website's
// host sends it (apache/iggy kafka-gateway-0.2.0,
// gateways/kafka/src/protocol/api.rs SUPPORTED_RANGES; the website's design
// spec, section 2.2).
func gatewayTable() *APITable {
	rows := [][3]int16{
		{0, 3, 9}, {1, 4, 12}, {2, 1, 7}, {3, 0, 9}, {8, 2, 9}, {9, 1, 9}, {10, 0, 4},
		{11, 0, 9}, {12, 0, 4}, {13, 0, 5}, {14, 0, 5}, {15, 0, 6}, {16, 0, 5}, {18, 0, 3},
		{19, 2, 5}, {20, 1, 5}, {22, 0, 5}, {32, 1, 4}, {33, 0, 2}, {37, 0, 3}, {42, 0, 2},
		{44, 0, 1}, {47, 0, 0}, {60, 0, 2},
	}
	t := &APITable{Name: "iggy-kafka-gateway-0.2.0", Features: false, MaxFrameBytes: 8 << 20}
	for _, r := range rows {
		k := APIRange{Key: r[0], Min: r[1], Max: r[2]}
		if r[0] == 0 {
			k.HasAdvertisedMin, k.AdvertisedMin = true, 0
		}
		t.Keys = append(t.Keys, k)
	}
	return t
}

// logs collects Logf lines.
type logs struct {
	mu    sync.Mutex
	lines []string
}

func (l *logs) logf(format string, args ...any) {
	l.mu.Lock()
	l.lines = append(l.lines, fmt.Sprintf(format, args...))
	l.mu.Unlock()
}

func (l *logs) all() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Join(l.lines, "\n")
}

func (l *logs) count() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.lines)
}

func served(tbl *APITable) featureLevels {
	var l logs
	return featureLevels{apis: newAPISet(tbl, l.logf)}
}

func decodeAV(t *testing.T, v int16, b []byte) *kmsg.ApiVersionsResponse {
	t.Helper()
	resp := kmsg.NewPtrApiVersionsResponse()
	resp.Version = v
	if err := resp.ReadFrom(b); err != nil {
		t.Fatal(err)
	}
	return resp
}

func keyRanges(resp *kmsg.ApiVersionsResponse) map[int16][2]int16 {
	got := map[int16][2]int16{}
	for _, k := range resp.ApiKeys {
		got[k.ApiKey] = [2]int16{k.MinVersion, k.MaxVersion}
	}
	return got
}

// headerFrame is a request frame (without its size) for parseHeaderFor.
func headerFrame(req kmsg.Request) []byte {
	b := binary.BigEndian.AppendUint16(nil, uint16(req.Key()))
	b = binary.BigEndian.AppendUint16(b, uint16(req.GetVersion()))
	b = binary.BigEndian.AppendUint32(b, 1)
	b = binary.BigEndian.AppendUint16(b, 1)
	b = append(b, 'c')
	if req.IsFlexible() {
		b = append(b, 0)
	}
	return req.AppendTo(b)
}

func accepts(f featureLevels, key, version int16) bool {
	req := kmsg.RequestForKey(key)
	req.SetVersion(version)
	_, _, ok := parseHeaderFor(headerFrame(req), f)
	return ok
}

// The gateway's table replaces the Kafka one for ApiVersions and the
// firewall: all its 24 rows (every one relayed, so nothing is logged),
// Produce advertised from v0, sorted by key; keys and versions outside it
// close the connection.
func TestServedTableReplacesKafkaTable(t *testing.T) {
	var l logs
	f := featureLevels{apis: newAPISet(gatewayTable(), l.logf)}
	if l.count() != 0 {
		t.Fatalf("log %q, want none", l.all())
	}
	resp := decodeAV(t, 3, apiVersionsResponse(3, f))
	want := map[int16][2]int16{
		0: {0, 9}, 1: {4, 12}, 2: {1, 7}, 3: {0, 9}, 8: {2, 9}, 9: {1, 9}, 10: {0, 4},
		11: {0, 9}, 12: {0, 4}, 13: {0, 5}, 14: {0, 5}, 15: {0, 6}, 16: {0, 5}, 18: {0, 3},
		19: {2, 5}, 20: {1, 5}, 22: {0, 5}, 32: {1, 4}, 33: {0, 2}, 37: {0, 3}, 42: {0, 2},
		44: {0, 1}, 47: {0, 0}, 60: {0, 2},
	}
	if got := keyRanges(resp); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("served %v\nwant   %v", got, want)
	}
	for i := 1; i < len(resp.ApiKeys); i++ {
		if resp.ApiKeys[i-1].ApiKey >= resp.ApiKeys[i].ApiKey {
			t.Fatalf("rows not sorted by key: %v", keyRanges(resp))
		}
	}
	for _, c := range []struct {
		key, version int16
		ok           bool
	}{
		{1, 12, true}, {1, 13, false}, {3, 9, true}, {3, 10, false}, {0, 9, true}, {0, 10, false},
		{0, 3, true}, {0, 2, true}, {0, 0, true}, // advertised: conn.prepare applies the acks=0 rule
		{21, 0, false}, {24, 0, false}, {68, 0, false}, {69, 0, false}, {47, 0, true},
		{29, 1, false}, {30, 1, false}, {31, 1, false}, // ACLs: unlisted, so closed
		{42, 2, true}, {42, 3, false}, {18, 3, true},
	} {
		if got := accepts(f, c.key, c.version); got != c.ok {
			t.Errorf("key %d v%d accepted %v, want %v", c.key, c.version, got, c.ok)
		}
	}
	// ApiVersions above the served maximum (3) gets the v0 body with 35.
	tooHigh := decodeAV(t, 0, apiVersionsResponse(4, f))
	if tooHigh.ErrorCode != 35 || len(tooHigh.ApiKeys) != 24 {
		t.Fatalf("ApiVersions v4: error %d with %d keys, want 35 with 24", tooHigh.ErrorCode, len(tooHigh.ApiKeys))
	}
}

// The gateway's ApiVersions v3 and v1 answers, byte for byte: apache/iggy tag
// kafka-gateway-0.2.0, gateways/kafka/tests/golden_wire_fixtures_tests.rs,
// golden_apiversions_v3_flexible_response_fixture (L46-75, 176 bytes) and
// golden_apiversions_v1_response_fixture (L87-115, 154 bytes). The fixtures
// are response bodies, without the size and the correlation id.
var (
	gatewayApiVersionsV3 = []byte{
		0x00, 0x00, // error_code
		0x19,                                     // compact array count (24+1)
		0x00, 0x00, 0x00, 0x00, 0x00, 0x09, 0x00, // key 0:  Produce         0-9 (advertised)
		0x00, 0x01, 0x00, 0x04, 0x00, 0x0c, 0x00, // key 1:  Fetch           4-12
		0x00, 0x02, 0x00, 0x01, 0x00, 0x07, 0x00, // key 2:  ListOffsets     1-7
		0x00, 0x03, 0x00, 0x00, 0x00, 0x09, 0x00, // key 3:  Metadata        0-9
		0x00, 0x08, 0x00, 0x02, 0x00, 0x09, 0x00, // key 8:  OffsetCommit    2-9
		0x00, 0x09, 0x00, 0x01, 0x00, 0x09, 0x00, // key 9:  OffsetFetch     1-9
		0x00, 0x0a, 0x00, 0x00, 0x00, 0x04, 0x00, // key 10: FindCoordinator 0-4
		0x00, 0x0b, 0x00, 0x00, 0x00, 0x09, 0x00, // key 11: JoinGroup       0-9
		0x00, 0x0c, 0x00, 0x00, 0x00, 0x04, 0x00, // key 12: Heartbeat       0-4
		0x00, 0x0d, 0x00, 0x00, 0x00, 0x05, 0x00, // key 13: LeaveGroup      0-5
		0x00, 0x0e, 0x00, 0x00, 0x00, 0x05, 0x00, // key 14: SyncGroup       0-5
		0x00, 0x0f, 0x00, 0x00, 0x00, 0x06, 0x00, // key 15: DescribeGroups  0-6
		0x00, 0x10, 0x00, 0x00, 0x00, 0x05, 0x00, // key 16: ListGroups      0-5
		0x00, 0x12, 0x00, 0x00, 0x00, 0x03, 0x00, // key 18: ApiVersions     0-3
		0x00, 0x13, 0x00, 0x02, 0x00, 0x05, 0x00, // key 19: CreateTopics    2-5
		0x00, 0x14, 0x00, 0x01, 0x00, 0x05, 0x00, // key 20: DeleteTopics    1-5
		0x00, 0x16, 0x00, 0x00, 0x00, 0x05, 0x00, // key 22: InitProducerId  0-5
		0x00, 0x20, 0x00, 0x01, 0x00, 0x04, 0x00, // key 32: DescribeConfigs 1-4
		0x00, 0x21, 0x00, 0x00, 0x00, 0x02, 0x00, // key 33: AlterConfigs    0-2
		0x00, 0x25, 0x00, 0x00, 0x00, 0x03, 0x00, // key 37: CreatePartitions 0-3
		0x00, 0x2a, 0x00, 0x00, 0x00, 0x02, 0x00, // key 42: DeleteGroups    0-2
		0x00, 0x2c, 0x00, 0x00, 0x00, 0x01, 0x00, // key 44: IncrementalAlterConfigs 0-1
		0x00, 0x2f, 0x00, 0x00, 0x00, 0x00, 0x00, // key 47: OffsetDelete    0-0
		0x00, 0x3c, 0x00, 0x00, 0x00, 0x02, 0x00, // key 60: DescribeCluster 0-2
		0x00, 0x00, 0x00, 0x00, // throttle_ms
		0x00, // top-level tagged fields
	}
	gatewayApiVersionsV1 = []byte{
		0x00, 0x00, // error_code
		0x00, 0x00, 0x00, 0x18, // api count = 24
		0x00, 0x00, 0x00, 0x00, 0x00, 0x09, // key 0:  Produce         0-9 (advertised)
		0x00, 0x01, 0x00, 0x04, 0x00, 0x0c, // key 1:  Fetch           4-12
		0x00, 0x02, 0x00, 0x01, 0x00, 0x07, // key 2:  ListOffsets     1-7
		0x00, 0x03, 0x00, 0x00, 0x00, 0x09, // key 3:  Metadata        0-9
		0x00, 0x08, 0x00, 0x02, 0x00, 0x09, // key 8:  OffsetCommit    2-9
		0x00, 0x09, 0x00, 0x01, 0x00, 0x09, // key 9:  OffsetFetch     1-9
		0x00, 0x0a, 0x00, 0x00, 0x00, 0x04, // key 10: FindCoordinator 0-4
		0x00, 0x0b, 0x00, 0x00, 0x00, 0x09, // key 11: JoinGroup       0-9
		0x00, 0x0c, 0x00, 0x00, 0x00, 0x04, // key 12: Heartbeat       0-4
		0x00, 0x0d, 0x00, 0x00, 0x00, 0x05, // key 13: LeaveGroup      0-5
		0x00, 0x0e, 0x00, 0x00, 0x00, 0x05, // key 14: SyncGroup       0-5
		0x00, 0x0f, 0x00, 0x00, 0x00, 0x06, // key 15: DescribeGroups  0-6
		0x00, 0x10, 0x00, 0x00, 0x00, 0x05, // key 16: ListGroups      0-5
		0x00, 0x12, 0x00, 0x00, 0x00, 0x03, // key 18: ApiVersions     0-3
		0x00, 0x13, 0x00, 0x02, 0x00, 0x05, // key 19: CreateTopics    2-5
		0x00, 0x14, 0x00, 0x01, 0x00, 0x05, // key 20: DeleteTopics    1-5
		0x00, 0x16, 0x00, 0x00, 0x00, 0x05, // key 22: InitProducerId  0-5
		0x00, 0x20, 0x00, 0x01, 0x00, 0x04, // key 32: DescribeConfigs 1-4
		0x00, 0x21, 0x00, 0x00, 0x00, 0x02, // key 33: AlterConfigs    0-2
		0x00, 0x25, 0x00, 0x00, 0x00, 0x03, // key 37: CreatePartitions 0-3
		0x00, 0x2a, 0x00, 0x00, 0x00, 0x02, // key 42: DeleteGroups    0-2
		0x00, 0x2c, 0x00, 0x00, 0x00, 0x01, // key 44: IncrementalAlterConfigs 0-1
		0x00, 0x2f, 0x00, 0x00, 0x00, 0x00, // key 47: OffsetDelete    0-0
		0x00, 0x3c, 0x00, 0x00, 0x00, 0x02, // key 60: DescribeCluster 0-2
		0x00, 0x00, 0x00, 0x00, // throttle_ms
	}
)

// The bridge, serving the gateway's table, encodes ApiVersions v3 and v1
// byte for byte as the gateway does: no features, no finalized features
// epoch, the rows sorted by key.
func TestServedTableGoldenBytes(t *testing.T) {
	f := served(gatewayTable())
	if len(gatewayApiVersionsV3) != 176 || len(gatewayApiVersionsV1) != 154 {
		t.Fatalf("fixtures are %d and %d bytes, want 176 and 154", len(gatewayApiVersionsV3), len(gatewayApiVersionsV1))
	}
	if got := apiVersionsResponse(3, f); !bytes.Equal(got, gatewayApiVersionsV3) {
		t.Fatalf("v3\n got %x\nwant %x", got, gatewayApiVersionsV3)
	}
	if got := apiVersionsResponse(1, f); !bytes.Equal(got, gatewayApiVersionsV1) {
		t.Fatalf("v1\n got %x\nwant %x", got, gatewayApiVersionsV1)
	}
}

// "features": false reports no features; true (or absent) reports the
// bridge's own, as with the Kafka table.
func TestServedTableFeatures(t *testing.T) {
	r := decodeAV(t, 3, apiVersionsResponse(3, served(gatewayTable())))
	if len(r.SupportedFeatures) != 0 || len(r.FinalizedFeatures) != 0 || r.FinalizedFeaturesEpoch != -1 {
		t.Fatalf("features %+v %+v epoch %d", r.SupportedFeatures, r.FinalizedFeatures, r.FinalizedFeaturesEpoch)
	}
	tbl := gatewayTable()
	tbl.Features = true
	r = decodeAV(t, 3, apiVersionsResponse(3, served(tbl)))
	if len(r.FinalizedFeatures) != 1 || r.FinalizedFeatures[0].Name != "metadata.version" || r.FinalizedFeaturesEpoch != 0 {
		t.Fatalf("features true: %+v epoch %d", r.FinalizedFeatures, r.FinalizedFeaturesEpoch)
	}
}

// A served table is cut to what the bridge relays, and each cut is logged:
// an unknown key left out, a minimum raised to the bridge's floor, a maximum
// capped at its own, a row with nothing left dropped, advertisedMin ignored
// outside Produce, a repeated key served once, ApiVersions added when
// missing, a frame cap above the bridge's own capped.
func TestServedTableCutToRelayable(t *testing.T) {
	var l logs
	set := newAPISet(&APITable{Name: "odd", Features: true, MaxFrameBytes: 1 << 30, Keys: []APIRange{
		{Key: 45, Min: 0, Max: 0},
		{Key: 1, Min: 0, Max: 99},
		{Key: 3, Min: 2, Max: 9, HasAdvertisedMin: true, AdvertisedMin: 0},
		{Key: 2, Min: 0, Max: 0},
		{Key: 1, Min: 5, Max: 6},
		{Key: 26, Min: 0, Max: 5},
	}}, l.logf)
	got := map[int16]TableEntry{}
	for _, e := range set.entries {
		got[e.Key] = e
	}
	want := map[int16]TableEntry{
		1:  {Key: 1, Min: 4, Max: 18},
		3:  {Key: 3, Min: 2, Max: 9},
		18: {Key: 18, Min: 0, Max: 5},
		26: {Key: 26, Min: 0, Max: 5}, // EndTxn v5 is relayed (transaction version 2)
	}
	if fmt.Sprint(got) != fmt.Sprint(want) || set.maxFrame != maxFrame {
		t.Fatalf("served %v frame %d, want %v frame %d", got, set.maxFrame, want, maxFrame)
	}
	for _, s := range []string{
		`API table "odd": maxFrameBytes`, "key 45 is not relayed", "key 1 minimum 0 is below this bridge's 4: raised",
		"key 1 maximum 99 is above this bridge's 18: capped", "key 2 has no version this bridge relays",
		"key 3 advertisedMin 0 ignored", "key 1 is listed twice", "key 18 (ApiVersions) is missing",
	} {
		if !strings.Contains(l.all(), s) {
			t.Errorf("log lacks %q:\n%s", s, l.all())
		}
	}
	if l.count() != 8 {
		t.Fatalf("%d log lines, want 8:\n%s", l.count(), l.all())
	}
}

// Every key the bridge says it can serve is one kmsg encodes at its maximum,
// and the Kafka table is inside it.
func TestCapabilitiesCoverKafkaTable(t *testing.T) {
	caps := map[int16]TableEntry{}
	for _, c := range Capabilities() {
		if c.Max > kmsg.RequestForKey(c.Key).MaxVersion() {
			t.Fatalf("key %d max %d exceeds kmsg", c.Key, c.Max)
		}
		caps[c.Key] = c
	}
	for _, e := range Table() {
		c, ok := caps[e.Key]
		if !ok || c.Min > e.Min || c.Max < e.Max {
			t.Fatalf("key %d %d-%d outside the capability %+v", e.Key, e.Min, e.Max, c)
		}
	}
}

// The ApiVersions answer with the Kafka 4.4 table (no served table: a host
// without apiTables, or a cluster message without apis) is 2.0.x's, byte for
// byte, but for Produce's advertised minimum (kafkaApiVersions). These
// bodies were encoded by v2.0.0's code (main at 1e57aeb).
var kafkaApiVersions20 = map[int16]string{
	1: "00000000002700000003000d00010004001200020001000b00030000000d001200000005001600000005000a00000006" +
		"000b00000009000e00000005000c00000004000d0000000500080002000a00090001000a001300020007002000010004" +
		"003c00000002000f00000006001000000005004500000001002300010005003700000002002c00000001002100000002" +
		"002500000003001400010006002a00000003001500000002001d00010003001e00010003001f00010003001800000003" +
		"001900000004001a00000004001c00000004004400000001004100000000004200000002003d00000000001b00010002" +
		"00000000",
	3: "00002800000003000d000001000400120000020001000b0000030000000d000012000000050000160000000500000a00" +
		"00000600000b0000000900000e0000000500000c0000000400000d000000050000080002000a0000090001000a000013" +
		"000200070000200001000400003c0000000200000f000000060000100000000500004500000001000023000100050000" +
		"370000000200002c0000000100002100000002000025000000030000140001000600002a000000030000150000000200" +
		"001d0001000300001e0001000300001f00010003000018000000030000190000000400001a0000000400001c00000004" +
		"00004400000001000041000000000000420000000200003d0000000000001b00010002000000000003001702116d6574" +
		"61646174612e76657273696f6e0007001f0001080000000000000000021702116d657461646174612e76657273696f6e" +
		"001f001f00",
	4: "00002800000003000d000001000400120000020001000b0000030000000d000012000000050000160000000500000a00" +
		"00000600000b0000000900000e0000000500000c0000000400000d000000050000080002000a0000090001000a000013" +
		"000200070000200001000400003c0000000200000f000000060000100000000500004500000001000023000100050000" +
		"370000000200002c0000000100002100000002000025000000030000140001000600002a000000030000150000000200" +
		"001d0001000300001e0001000300001f00010003000018000000030000190000000400001a0000000400001c00000004" +
		"00004400000001000041000000000000420000000200003d0000000000001b00010002000000000003001702116d6574" +
		"61646174612e76657273696f6e0007001f0001080000000000000000021702116d657461646174612e76657273696f6e" +
		"001f001f00",
	// Too high: the v0 body with 35.
	9: "00230000002700000003000d00010004001200020001000b00030000000d001200000005001600000005000a00000006" +
		"000b00000009000e00000005000c00000004000d0000000500080002000a00090001000a001300020007002000010004" +
		"003c00000002000f00000006001000000005004500000001002300010005003700000002002c00000001002100000002" +
		"002500000003001400010006002a00000003001500000002001d00010003001e00010003001f00010003001800000003" +
		"001900000004001a00000004001c00000004004400000001004100000000004200000002003d00000000001b00010002",
}

// kafkaApiVersions is 2.0.x's body with the one intended change since: the
// first row, Produce, advertises minimum 0 instead of 3 (KAFKA-18659, as
// Kafka 4.4.0 does). The row starts after the error code and the key count:
// a 4-byte count below v3 (the too high answer is v0), a 1-byte compact
// count from v3.
func kafkaApiVersions(t *testing.T, v int16) string {
	t.Helper()
	b, err := hex.DecodeString(kafkaApiVersions20[v])
	if err != nil {
		t.Fatal(err)
	}
	row := 6
	if v >= 3 && v <= 4 {
		row = 3
	}
	if key, min := binary.BigEndian.Uint16(b[row:]), binary.BigEndian.Uint16(b[row+2:]); key != 0 || min != 3 {
		t.Fatalf("v%d: first row is key %d min %d, want Produce from 3", v, key, min)
	}
	binary.BigEndian.PutUint16(b[row+2:], 0)
	return hex.EncodeToString(b)
}

func TestKafkaTableBytesUnchanged(t *testing.T) {
	s := New(Options{})
	for v := range kafkaApiVersions20 {
		if got, want := hex.EncodeToString(apiVersionsResponse(v, s.features())), kafkaApiVersions(t, v); got != want {
			t.Fatalf("ApiVersions v%d\n got %s\nwant %s", v, got, want)
		}
	}
	// A served table and back: the Kafka table's bytes again.
	s.SetAPITable(gatewayTable())
	s.SetAPITable(nil)
	if got := hex.EncodeToString(apiVersionsResponse(3, s.features())); got != kafkaApiVersions(t, 3) {
		t.Fatalf("after a served table, v3\n got %s", got)
	}
}

// produceAt is a one-topic Produce at version v with acks.
func produceAt(v, acks int16) *kmsg.ProduceRequest {
	r := kmsg.NewPtrProduceRequest()
	r.Version = v
	r.Acks = acks
	r.TimeoutMillis = 1000
	t := kmsg.NewProduceRequestTopic()
	t.Topic = "orders"
	p := kmsg.NewProduceRequestTopicPartition()
	t.Partitions = append(t.Partitions, p)
	r.Topics = append(r.Topics, t)
	return r
}

func apiVersionsV1() *kmsg.ApiVersionsRequest {
	r := kmsg.NewPtrApiVersionsRequest()
	r.Version = 1
	return r
}

// GB2: under a served table, Produce v0-v2 (advertised from v0, accepted from
// v3) with acks=0 is read and dropped: no response, nothing relayed; with
// acks=1 the connection closes, as the gateway's
// tests/version_firewall_tests.rs pins.
func TestServedTableProduceBelowMin(t *testing.T) {
	h := &fakeHandler{}
	s, ev, base := setup(t, h, Broker{NodeID: 1, Alive: true})
	s.SetAPITable(gatewayTable())
	c := dial(t, base, 1)
	ev.wait(t, "open:c1")
	for v := int16(0); v <= 2; v++ {
		sendReq(t, c, produceAt(v, 0), int32(10+v), str("p"))
	}
	// The next answer is ApiVersions': none of the produces wrote one.
	sendReq(t, c, apiVersionsV1(), 20, str("p"))
	if f := readFrame(t, c); corrOf(f) != 20 {
		t.Fatalf("first answer has correlation id %d, want 20", corrOf(f))
	}
	if h.callCount() != 0 {
		t.Fatalf("%d requests reached the handler, want none", h.callCount())
	}
	sendReq(t, c, produceAt(2, 1), 21, str("p"))
	expectClosed(t, c)
	ev.wait(t, "close:c1")
	if h.callCount() != 0 {
		t.Fatalf("%d requests reached the handler, want none", h.callCount())
	}
}

// The ACL keys, answered by the bridge under the Kafka table, are not in the
// gateway's table: DescribeAcls closes the connection like any unlisted key.
func TestServedTableACLKeysClose(t *testing.T) {
	h := &fakeHandler{}
	s, ev, base := setup(t, h, Broker{NodeID: 1, Alive: true})
	s.SetAPITable(gatewayTable())
	c := dial(t, base, 1)
	ev.wait(t, "open:c1")
	req := kmsg.NewPtrDescribeACLsRequest()
	req.Version = 1
	sendReq(t, c, req, 1, str("x"))
	expectClosed(t, c)
	if h.callCount() != 0 {
		t.Fatalf("DescribeAcls reached the handler")
	}
}

// GB1: a request frame above the served table's maxFrameBytes closes the
// connection; at the cap it is read.
func TestServedTableFrameCap(t *testing.T) {
	h := &fakeHandler{resp: []byte{}, respond: true}
	s, ev, base := setup(t, h, Broker{NodeID: 1, Alive: true})
	tbl := gatewayTable()
	tbl.MaxFrameBytes = 512
	s.SetAPITable(tbl)
	c := dial(t, base, 1)
	ev.wait(t, "open:c1")
	big := produceAt(9, 1)
	big.Topics[0].Partitions[0].Records = make([]byte, 400)
	if n := len(frame(big, 1, str("x"))) - 4; n > 512 {
		t.Fatalf("test frame is %d bytes", n)
	}
	sendReq(t, c, big, 1, str("x"))
	if f := readFrame(t, c); corrOf(f) != 1 {
		t.Fatalf("corr %d", corrOf(f))
	}
	big.Topics[0].Partitions[0].Records = make([]byte, 600)
	sendReq(t, c, big, 2, str("x"))
	expectClosed(t, c)
}

// GB3: a change of served table (Kafka to the gateway's, and back) closes
// every client connection, so clients negotiate ApiVersions again; the
// listener stays and the next connection reads the new table. The same table
// again changes nothing.
func TestServedTableChangeClosesConnections(t *testing.T) {
	var l logs
	h := &fakeHandler{}
	s, ev, base := setup(t, h, Broker{NodeID: 1, Alive: true})
	s.logf = l.logf
	keys := func(c net.Conn, corr int32) int {
		t.Helper()
		sendReq(t, c, apiVersionsV3("t", "1"), corr, str("x"))
		return len(decodeAV(t, 3, readFrame(t, c)[4:]).ApiKeys)
	}
	c1 := dial(t, base, 1)
	ev.wait(t, "open:c1")
	if n := keys(c1, 1); n != 39 {
		t.Fatalf("Kafka table: %d keys", n)
	}
	s.SetAPITable(gatewayTable())
	expectClosed(t, c1)
	ev.wait(t, "close:c1")

	c2 := dial(t, base, 1)
	ev.wait(t, "open:c2")
	if n := keys(c2, 2); n != 24 {
		t.Fatalf("gateway table: %d keys", n)
	}
	logged := l.count()
	s.SetAPITable(gatewayTable())
	if n := keys(c2, 3); n != 24 || l.count() != logged {
		t.Fatalf("the same table again: %d keys, %d new log lines", n, l.count()-logged)
	}
	s.SetAPITable(nil)
	expectClosed(t, c2)
	ev.wait(t, "close:c2")
	c3 := dial(t, base, 1)
	if n := keys(c3, 4); n != 39 {
		t.Fatalf("back to Kafka: %d keys", n)
	}
	if !strings.Contains(l.all(), `serving the API table "iggy-kafka-gateway-0.2.0" (24 keys)`) ||
		!strings.Contains(l.all(), "serving the Kafka 4.4 API table") {
		t.Fatalf("log %q", l.all())
	}
}
