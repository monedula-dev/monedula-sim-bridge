package relay

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/brokersrv"
	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/hostlink"
	"github.com/twmb/franz-go/pkg/kmsg"
)

var _ brokersrv.RequestHandler = (*Relay)(nil)
var _ Requester = (*hostlink.Link)(nil)

type call struct {
	msg     hostlink.RequestMessage
	timeout time.Duration
}

type answer struct {
	body string
	err  error
}

// fakeHost records requests and replays canned host answers in order.
type fakeHost struct {
	mu      sync.Mutex
	calls   []call
	answers []answer
}

func (f *fakeHost) Request(_ context.Context, m hostlink.RequestMessage, timeout time.Duration) (json.RawMessage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, call{m, timeout})
	if !m.ExpectResponse {
		return nil, nil
	}
	if len(f.answers) == 0 {
		return nil, hostlink.ErrTimeout
	}
	a := f.answers[0]
	f.answers = f.answers[1:]
	if a.err != nil {
		return nil, a.err
	}
	return json.RawMessage(a.body), nil
}

func (f *fakeHost) answer(body string) *fakeHost {
	f.answers = append(f.answers, answer{body: body})
	return f
}
func (f *fakeHost) fail(err error) *fakeHost {
	f.answers = append(f.answers, answer{err: err})
	return f
}

func (f *fakeHost) only(t *testing.T) call {
	t.Helper()
	if len(f.calls) != 1 {
		t.Fatalf("want 1 host call, got %d", len(f.calls))
	}
	return f.calls[0]
}

func jsonEq(t *testing.T, got json.RawMessage, want string) {
	t.Helper()
	var g, w any
	if err := json.Unmarshal(got, &g); err != nil {
		t.Fatalf("bad json %s: %v", got, err)
	}
	if err := json.Unmarshal([]byte(want), &w); err != nil {
		t.Fatalf("bad want json %s: %v", want, err)
	}
	if !reflect.DeepEqual(g, w) {
		t.Fatalf("host body\n got %s\nwant %s", got, want)
	}
}

var conn = brokersrv.ConnInfo{ConnID: "c1", NodeID: 2}

func do(t *testing.T, r *Relay, req kmsg.Request, version int16) ([]byte, bool) {
	t.Helper()
	req.SetVersion(version)
	resp, respond, err := r.Handle(context.Background(), conn, req.Key(), version, "cli", req.AppendTo(nil))
	if err != nil {
		t.Fatalf("Handle: %v", err)
	}
	return resp, respond
}

func decode(t *testing.T, resp kmsg.Response, version int16, b []byte) {
	t.Helper()
	resp.SetVersion(version)
	if err := resp.ReadFrom(b); err != nil {
		t.Fatalf("decode response v%d: %v", version, err)
	}
}

const (
	ordersUUID = "6ba7b810-9dad-11d1-80b4-00c04fd430c8"
	paymUUID   = "00112233-4455-6677-8899-aabbccddeeff"
)

var (
	ordersID = [16]byte{0x6b, 0xa7, 0xb8, 0x10, 0x9d, 0xad, 0x11, 0xd1, 0x80, 0xb4, 0x00, 0xc0, 0x4f, 0xd4, 0x30, 0xc8}
	paymID   = [16]byte{0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff}
)

const recordedMetadata = `{
  "brokers":[{"nodeId":1,"host":"127.0.0.1","port":19092,"rack":"rack-a"},{"nodeId":2,"host":"127.0.0.1","port":19093,"rack":null}],
  "controllerId":1,
  "topics":[
    {"name":"orders","topicId":"` + ordersUUID + `","error":0,"partitions":[
      {"partition":0,"leader":1,"leaderEpoch":3,"replicas":[1,2],"isr":[1,2],"error":0},
      {"partition":1,"leader":-1,"leaderEpoch":0,"replicas":[2],"isr":[],"error":5}]},
    {"name":"payments","topicId":"` + paymUUID + `","error":0,"partitions":[]},
    {"name":"missing","topicId":"","error":3,"partitions":[]}]}`

// learn runs a Metadata v12 request so the relay learns the topic ids.
func learn(t *testing.T, r *Relay, f *fakeHost) {
	t.Helper()
	f.answer(recordedMetadata)
	do(t, r, kmsg.NewPtrMetadataRequest(), 12)
	f.calls = nil
}

func strp(s string) *string { return &s }

// ---------- Metadata ----------

func TestMetadataV0AllTopics(t *testing.T) {
	f := (&fakeHost{}).answer(recordedMetadata)
	r := New(f)
	req := kmsg.NewPtrMetadataRequest() // v0: empty list means all topics
	b, respond := do(t, r, req, 0)
	if !respond {
		t.Fatal("must respond")
	}
	c := f.only(t)
	if c.msg.API != "metadata" || c.msg.APIVersion != 0 || c.msg.ConnID != "c1" || c.msg.NodeID != 2 || c.msg.ClientID != "cli" || !c.msg.ExpectResponse {
		t.Fatalf("request %+v", c.msg)
	}
	if c.timeout != 30*time.Second {
		t.Fatalf("timeout %v", c.timeout)
	}
	jsonEq(t, c.msg.Body, `{"topics":null,"allowAutoTopicCreation":true}`)

	resp := kmsg.NewPtrMetadataResponse()
	decode(t, resp, 0, b)
	if len(resp.Brokers) != 2 || resp.Brokers[1].NodeID != 2 || resp.Brokers[1].Host != "127.0.0.1" || resp.Brokers[1].Port != 19093 {
		t.Fatalf("brokers %+v", resp.Brokers)
	}
	if len(resp.Topics) != 3 || *resp.Topics[0].Topic != "orders" || resp.Topics[2].ErrorCode != 3 {
		t.Fatalf("topics %+v", resp.Topics)
	}
	p := resp.Topics[0].Partitions
	if len(p) != 2 || p[0].Leader != 1 || !reflect.DeepEqual(p[0].Replicas, []int32{1, 2}) || !reflect.DeepEqual(p[0].ISR, []int32{1, 2}) || p[1].Leader != -1 || p[1].ErrorCode != 5 {
		t.Fatalf("partitions %+v", p)
	}
}

func TestMetadataV13NamedTopics(t *testing.T) {
	f := (&fakeHost{}).answer(recordedMetadata)
	r := New(f)
	req := kmsg.NewPtrMetadataRequest()
	for _, n := range []string{"orders", "payments", "missing"} {
		rt := kmsg.NewMetadataRequestTopic()
		rt.Topic = strp(n)
		req.Topics = append(req.Topics, rt)
	}
	b, _ := do(t, r, req, 13)
	jsonEq(t, f.only(t).msg.Body, `{"topics":["orders","payments","missing"],"allowAutoTopicCreation":false}`)

	resp := kmsg.NewPtrMetadataResponse()
	decode(t, resp, 13, b)
	if resp.ControllerID != 1 || resp.ErrorCode != 0 || len(resp.Brokers) != 2 {
		t.Fatalf("resp %+v", resp)
	}
	if resp.Topics[0].TopicID != ordersID || resp.Topics[1].TopicID != paymID || resp.Topics[2].TopicID != [16]byte{} {
		t.Fatalf("topic ids %x %x %x", resp.Topics[0].TopicID, resp.Topics[1].TopicID, resp.Topics[2].TopicID)
	}
	if resp.Topics[0].Partitions[0].LeaderEpoch != 3 {
		t.Fatalf("leader epoch %d", resp.Topics[0].Partitions[0].LeaderEpoch)
	}
	// Racks pass through (Metadata v1+), null stays null.
	if resp.Brokers[0].Rack == nil || *resp.Brokers[0].Rack != "rack-a" || resp.Brokers[1].Rack != nil {
		t.Fatalf("racks %v %v", resp.Brokers[0].Rack, resp.Brokers[1].Rack)
	}
}

func TestMetadataV1EmptyListIsNoTopics(t *testing.T) {
	f := (&fakeHost{}).answer(`{"brokers":[],"controllerId":1,"topics":[]}`)
	r := New(f)
	req := kmsg.NewPtrMetadataRequest()
	req.Topics = []kmsg.MetadataRequestTopic{}
	do(t, r, req, 1)
	jsonEq(t, f.only(t).msg.Body, `{"topics":[],"allowAutoTopicCreation":true}`)
}

func TestMetadataV12NullIsAllTopics(t *testing.T) {
	f := (&fakeHost{}).answer(recordedMetadata)
	r := New(f)
	do(t, r, kmsg.NewPtrMetadataRequest(), 12) // Topics nil encodes as null
	jsonEq(t, f.only(t).msg.Body, `{"topics":null,"allowAutoTopicCreation":false}`)
}

func TestMetadataTopicByID(t *testing.T) {
	f := &fakeHost{}
	r := New(f)
	learn(t, r, f)
	// The unknown id makes the relay ask for every topic first (it is not
	// among them), then for the names.
	f.answer(recordedMetadata)
	f.answer(`{"brokers":[],"controllerId":1,"topics":[{"name":"orders","topicId":"` + ordersUUID + `","error":0,"partitions":[]}]}`)
	req := kmsg.NewPtrMetadataRequest()
	known := kmsg.NewMetadataRequestTopic()
	known.TopicID = ordersID
	unknown := kmsg.NewMetadataRequestTopic()
	unknown.TopicID = [16]byte{9}
	req.Topics = []kmsg.MetadataRequestTopic{known, unknown}
	b, _ := do(t, r, req, 12)
	if len(f.calls) != 2 {
		t.Fatalf("want 2 host calls, got %d", len(f.calls))
	}
	jsonEq(t, f.calls[0].msg.Body, `{"topics":null,"allowAutoTopicCreation":false}`)
	jsonEq(t, f.calls[1].msg.Body, `{"topics":["orders"],"allowAutoTopicCreation":false}`)
	resp := kmsg.NewPtrMetadataResponse()
	decode(t, resp, 12, b)
	if len(resp.Topics) != 2 || *resp.Topics[0].Topic != "orders" || resp.Topics[1].ErrorCode != 100 || resp.Topics[1].TopicID != [16]byte{9} {
		t.Fatalf("topics %+v", resp.Topics)
	}
}

// A client that knows a topic only by its id (a KIP-848 assignment to a
// regex subscription) asks Metadata by id before the relay learned it: the
// relay learns every id from the host and answers the topic.
func TestMetadataTopicByIDNotLearnedYet(t *testing.T) {
	f := (&fakeHost{}).answer(recordedMetadata)
	f.answer(`{"brokers":[],"controllerId":1,"topics":[{"name":"payments","topicId":"` + paymUUID + `","error":0,"partitions":[]}]}`)
	r := New(f)
	req := kmsg.NewPtrMetadataRequest()
	byID := kmsg.NewMetadataRequestTopic()
	byID.TopicID = paymID
	byID.Topic = kmsg.StringPtr("") // as Kafka's Java consumer sends it
	req.Topics = []kmsg.MetadataRequestTopic{byID}
	b, _ := do(t, r, req, 12)
	if len(f.calls) != 2 {
		t.Fatalf("want 2 host calls, got %d", len(f.calls))
	}
	jsonEq(t, f.calls[1].msg.Body, `{"topics":["payments"],"allowAutoTopicCreation":false}`)
	resp := kmsg.NewPtrMetadataResponse()
	decode(t, resp, 12, b)
	if len(resp.Topics) != 1 || *resp.Topics[0].Topic != "payments" || resp.Topics[0].TopicID != paymID || resp.Topics[0].ErrorCode != 0 {
		t.Fatalf("topics %+v", resp.Topics)
	}
}

func TestMetadataFallback(t *testing.T) {
	for _, err := range []error{hostlink.ErrTimeout, hostlink.ErrNoHost} {
		f := (&fakeHost{}).fail(err)
		r := New(f)
		req := kmsg.NewPtrMetadataRequest()
		rt := kmsg.NewMetadataRequestTopic()
		rt.Topic = strp("orders")
		req.Topics = append(req.Topics, rt)
		b, _ := do(t, r, req, 13)
		resp := kmsg.NewPtrMetadataResponse()
		decode(t, resp, 13, b)
		if len(resp.Brokers) != 0 || resp.ControllerID != -1 || len(resp.Topics) != 1 || resp.Topics[0].ErrorCode != 5 || *resp.Topics[0].Topic != "orders" {
			t.Fatalf("%v: fallback %+v", err, resp)
		}

		f = (&fakeHost{}).fail(err)
		r = New(f)
		b, _ = do(t, r, kmsg.NewPtrMetadataRequest(), 0)
		resp = kmsg.NewPtrMetadataResponse()
		decode(t, resp, 0, b)
		if len(resp.Brokers) != 0 || len(resp.Topics) != 0 {
			t.Fatalf("%v: all-topics fallback %+v", err, resp)
		}
	}
}

// ---------- Produce ----------

func batchOf(recs ...kmsg.Record) []byte { return producerBatch(0, recs) }

func produceReq(acks int16, timeoutMs int32, topics ...kmsg.ProduceRequestTopic) *kmsg.ProduceRequest {
	req := kmsg.NewPtrProduceRequest()
	req.Acks = acks
	req.TimeoutMillis = timeoutMs
	req.Topics = topics
	return req
}

func produceTopic(name string, id [16]byte, parts ...kmsg.ProduceRequestTopicPartition) kmsg.ProduceRequestTopic {
	t := kmsg.NewProduceRequestTopic()
	t.Topic, t.TopicID, t.Partitions = name, id, parts
	return t
}

func producePart(p int32, records []byte) kmsg.ProduceRequestTopicPartition {
	pp := kmsg.NewProduceRequestTopicPartition()
	pp.Partition, pp.Records = p, records
	return pp
}

func TestProduceV3MapsAndAnswersCompressedLocally(t *testing.T) {
	f := (&fakeHost{}).answer(`{"topics":[{"name":"orders","partitions":[{"partition":0,"error":0,"baseOffset":12}]}]}`)
	r := New(f)
	req := produceReq(-1, 1500, produceTopic("orders", [16]byte{},
		producePart(0, batchOf(
			kmsg.Record{Key: nil, Value: []byte("hello")},
			kmsg.Record{Key: []byte("k"), Value: nil, Headers: []kmsg.Header{{Key: "a"}, {Key: "b"}}},
		)),
		producePart(1, producerBatch(5, []kmsg.Record{{Value: []byte("unknown codec")}})),
		producePart(2, []byte{1, 2, 3}),
	))
	b, respond := do(t, r, req, 3)
	if !respond {
		t.Fatal("must respond")
	}
	c := f.only(t)
	if c.msg.API != "produce" || !c.msg.ExpectResponse || c.timeout != 1500*time.Millisecond {
		t.Fatalf("request %+v timeout %v", c.msg, c.timeout)
	}
	jsonEq(t, c.msg.Body, `{"acks":-1,"timeoutMs":1500,"transactionalId":null,"topics":[{"name":"orders","partitions":[
		{"partition":0,"producerId":-1,"producerEpoch":-1,"baseSequence":-1,"records":[{"key":null,"value":"aGVsbG8=","headers":0},{"key":"aw==","value":null,"headers":2}]}]}]}`)

	resp := kmsg.NewPtrProduceResponse()
	decode(t, resp, 3, b)
	if len(resp.Topics) != 1 || resp.Topics[0].Topic != "orders" || len(resp.Topics[0].Partitions) != 3 {
		t.Fatalf("resp %+v", resp)
	}
	p := resp.Topics[0].Partitions
	if p[0].Partition != 0 || p[0].ErrorCode != 0 || p[0].BaseOffset != 12 {
		t.Fatalf("p0 %+v", p[0])
	}
	if p[1].Partition != 1 || p[1].ErrorCode != 76 {
		t.Fatalf("p1 %+v", p[1])
	}
	if p[2].Partition != 2 || p[2].ErrorCode != 2 {
		t.Fatalf("p2 %+v", p[2])
	}
}

func TestProduceV13TopicIDs(t *testing.T) {
	f := &fakeHost{}
	r := New(f)
	learn(t, r, f)
	f.answer(`{"topics":[{"name":"orders","partitions":[{"partition":0,"error":6}]}]}`)
	req := produceReq(1, 0,
		produceTopic("", ordersID, producePart(0, batchOf(kmsg.Record{Value: []byte("x")}))),
		produceTopic("", [16]byte{7}, producePart(0, batchOf(kmsg.Record{Value: []byte("y")}))),
	)
	b, _ := do(t, r, req, 13)
	c := f.only(t)
	if c.timeout != 30*time.Second {
		t.Fatalf("timeoutMs 0 with acks 1 should wait 30000 ms, got %v", c.timeout)
	}
	jsonEq(t, c.msg.Body, `{"acks":1,"timeoutMs":30000,"transactionalId":null,"topics":[{"name":"orders","partitions":[{"partition":0,"producerId":-1,"producerEpoch":-1,"baseSequence":-1,"records":[{"key":null,"value":"eA==","headers":0}]}]}]}`)
	resp := kmsg.NewPtrProduceResponse()
	decode(t, resp, 13, b)
	if len(resp.Topics) != 2 || resp.Topics[0].TopicID != ordersID || resp.Topics[1].TopicID != [16]byte{7} {
		t.Fatalf("topics %+v", resp.Topics)
	}
	if e := resp.Topics[0].Partitions[0].ErrorCode; e != 6 {
		t.Fatalf("host error not mapped: %d", e)
	}
	if e := resp.Topics[1].Partitions[0].ErrorCode; e != 100 {
		t.Fatalf("unknown topic id: want 100, got %d", e)
	}
}

func TestProduceAcks0NoResponse(t *testing.T) {
	f := &fakeHost{}
	r := New(f)
	req := produceReq(0, 0, produceTopic("orders", [16]byte{}, producePart(0, batchOf(kmsg.Record{Value: []byte("x")}))))
	b, respond := do(t, r, req, 9)
	if respond || b != nil {
		t.Fatalf("acks=0 must not respond, got respond=%v %x", respond, b)
	}
	c := f.only(t)
	if c.msg.ExpectResponse {
		t.Fatal("acks=0 must send expectResponse:false")
	}
	jsonEq(t, c.msg.Body, `{"acks":0,"timeoutMs":30000,"transactionalId":null,"topics":[{"name":"orders","partitions":[{"partition":0,"producerId":-1,"producerEpoch":-1,"baseSequence":-1,"records":[{"key":null,"value":"eA==","headers":0}]}]}]}`)
}

func TestProduceNothingToForwardSkipsHost(t *testing.T) {
	f := &fakeHost{}
	r := New(f)
	req := produceReq(-1, 1000, produceTopic("orders", [16]byte{}, producePart(0, producerBatch(5, []kmsg.Record{{Value: []byte("x")}}))))
	b, _ := do(t, r, req, 9)
	if len(f.calls) != 0 {
		t.Fatalf("host called %d times", len(f.calls))
	}
	resp := kmsg.NewPtrProduceResponse()
	decode(t, resp, 9, b)
	if resp.Topics[0].Partitions[0].ErrorCode != 76 {
		t.Fatalf("got %+v", resp.Topics[0].Partitions[0])
	}
}

func TestProduceFallback(t *testing.T) {
	for _, err := range []error{hostlink.ErrTimeout, hostlink.ErrNoHost} {
		f := (&fakeHost{}).fail(err)
		r := New(f)
		req := produceReq(-1, 1000, produceTopic("orders", [16]byte{},
			producePart(0, batchOf(kmsg.Record{Value: []byte("x")})),
			producePart(1, producerBatch(5, []kmsg.Record{{Value: []byte("x")}})),
		))
		b, _ := do(t, r, req, 12)
		resp := kmsg.NewPtrProduceResponse()
		decode(t, resp, 12, b)
		p := resp.Topics[0].Partitions
		if p[0].ErrorCode != 7 || p[0].BaseOffset != -1 || p[1].ErrorCode != 76 {
			t.Fatalf("%v: got %+v", err, p)
		}
	}
}

// ---------- Fetch ----------

func fetchReq(maxWait int32, topics ...kmsg.FetchRequestTopic) *kmsg.FetchRequest {
	req := kmsg.NewPtrFetchRequest()
	req.MaxWaitMillis = maxWait
	req.MinBytes = 1
	req.MaxBytes = 52428800
	req.SessionEpoch = -1
	req.Topics = topics
	return req
}

func fetchTopic(name string, id [16]byte, parts ...kmsg.FetchRequestTopicPartition) kmsg.FetchRequestTopic {
	t := kmsg.NewFetchRequestTopic()
	t.Topic, t.TopicID, t.Partitions = name, id, parts
	return t
}

func fetchPart(p int32, off int64) kmsg.FetchRequestTopicPartition {
	pp := kmsg.NewFetchRequestTopicPartition()
	pp.Partition, pp.FetchOffset, pp.PartitionMaxBytes = p, off, 1048576
	return pp
}

const recordedFetch = `{"topics":[{"name":"orders","partitions":[
  {"partition":0,"error":0,"highWatermark":16,"logStartOffset":2,"records":[
    {"offset":12,"timestamp":1200,"key":null,"value":"aGVsbG8="},
    {"offset":13,"timestamp":1300,"key":"aw==","value":null},
    {"offset":15,"timestamp":1500,"key":"","value":"eA=="}]},
  {"partition":1,"error":1,"highWatermark":4,"logStartOffset":0,"records":[]}]}]}`

func checkFetchPartitions(t *testing.T, version int16, p []kmsg.FetchResponseTopicPartition) {
	t.Helper()
	if len(p) != 2 {
		t.Fatalf("partitions %+v", p)
	}
	wantLSO := int64(2)
	if version < 5 { // LogStartOffset is on the wire from v5
		wantLSO = -1
	}
	if p[0].ErrorCode != 0 || p[0].HighWatermark != 16 || p[0].LastStableOffset != 16 || p[0].LogStartOffset != wantLSO || p[0].PreferredReadReplica != -1 || len(p[0].AbortedTransactions) != 0 {
		t.Fatalf("p0 %+v", p[0])
	}
	recs, err := flat(p[0].RecordBatches)
	if err != nil {
		t.Fatal(err)
	}
	if len(splitBatches(t, p[0].RecordBatches)) != 2 {
		t.Fatal("gap at 14 must split the batches")
	}
	if len(recs) != 3 || recs[0].Offset != 12 || string(recs[0].Value) != "hello" || recs[0].Key != nil ||
		recs[1].Offset != 13 || recs[1].Value != nil || string(recs[1].Key) != "k" ||
		recs[2].Offset != 15 || recs[2].Key == nil || len(recs[2].Key) != 0 || recs[2].Timestamp != 1500 {
		t.Fatalf("records %+v", recs)
	}
	if p[1].ErrorCode != 1 || len(p[1].RecordBatches) != 0 {
		t.Fatalf("p1 %+v", p[1])
	}
}

func TestFetchV4(t *testing.T) {
	f := (&fakeHost{}).answer(recordedFetch)
	r := New(f)
	req := fetchReq(500, fetchTopic("orders", [16]byte{}, fetchPart(0, 12), fetchPart(1, 9)))
	b, _ := do(t, r, req, 4)
	c := f.only(t)
	if c.msg.API != "fetch" || c.timeout != 5500*time.Millisecond {
		t.Fatalf("request %+v timeout %v", c.msg, c.timeout)
	}
	jsonEq(t, c.msg.Body, `{"maxWaitMs":500,"minBytes":1,"maxBytes":52428800,"isolationLevel":0,"topics":[{"name":"orders","partitions":[
		{"partition":0,"fetchOffset":12,"partitionMaxBytes":1048576},{"partition":1,"fetchOffset":9,"partitionMaxBytes":1048576}]}]}`)
	resp := kmsg.NewPtrFetchResponse()
	decode(t, resp, 4, b)
	if len(resp.Topics) != 1 || resp.Topics[0].Topic != "orders" {
		t.Fatalf("resp %+v", resp)
	}
	checkFetchPartitions(t, 4, resp.Topics[0].Partitions)
}

func TestFetchTopicIDs(t *testing.T) {
	for _, v := range []int16{13, 18} {
		testFetchTopicIDs(t, v)
	}
}

func testFetchTopicIDs(t *testing.T, v int16) {
	f := &fakeHost{}
	r := New(f)
	learn(t, r, f)
	f.answer(recordedFetch)
	req := fetchReq(0,
		fetchTopic("", ordersID, fetchPart(0, 12), fetchPart(1, 9)),
		fetchTopic("", [16]byte{5}, fetchPart(0, 0)),
	)
	b, _ := do(t, r, req, v)
	c := f.only(t)
	if c.timeout != 5*time.Second || c.msg.APIVersion != int(v) {
		t.Fatalf("timeout %v", c.timeout)
	}
	jsonEq(t, c.msg.Body, `{"maxWaitMs":0,"minBytes":1,"maxBytes":52428800,"isolationLevel":0,"topics":[{"name":"orders","partitions":[
		{"partition":0,"fetchOffset":12,"partitionMaxBytes":1048576},{"partition":1,"fetchOffset":9,"partitionMaxBytes":1048576}]}]}`)
	resp := kmsg.NewPtrFetchResponse()
	decode(t, resp, v, b)
	if resp.SessionID != 0 || resp.ErrorCode != 0 || len(resp.Topics) != 2 || resp.Topics[0].TopicID != ordersID || resp.Topics[1].TopicID != [16]byte{5} {
		t.Fatalf("resp %+v", resp)
	}
	checkFetchPartitions(t, v, resp.Topics[0].Partitions)
	if e := resp.Topics[1].Partitions[0].ErrorCode; e != 100 {
		t.Fatalf("unknown topic id: want 100, got %d", e)
	}
}

func TestFetchFallback(t *testing.T) {
	for _, err := range []error{hostlink.ErrTimeout, hostlink.ErrNoHost} {
		f := (&fakeHost{}).fail(err)
		r := New(f)
		req := fetchReq(100, fetchTopic("orders", [16]byte{}, fetchPart(0, 1), fetchPart(3, 1)))
		b, _ := do(t, r, req, 12)
		resp := kmsg.NewPtrFetchResponse()
		decode(t, resp, 12, b)
		for _, p := range resp.Topics[0].Partitions {
			if p.ErrorCode != 6 || len(p.RecordBatches) != 0 {
				t.Fatalf("%v: got %+v", err, p)
			}
		}
	}
}

// ---------- ListOffsets ----------

func listReq(topics ...kmsg.ListOffsetsRequestTopic) *kmsg.ListOffsetsRequest {
	req := kmsg.NewPtrListOffsetsRequest()
	req.Topics = topics
	return req
}

func listTopic(name string, parts ...kmsg.ListOffsetsRequestTopicPartition) kmsg.ListOffsetsRequestTopic {
	t := kmsg.NewListOffsetsRequestTopic()
	t.Topic, t.Partitions = name, parts
	return t
}

func listPart(p int32, ts int64) kmsg.ListOffsetsRequestTopicPartition {
	pp := kmsg.NewListOffsetsRequestTopicPartition()
	pp.Partition, pp.Timestamp = p, ts
	return pp
}

func TestListOffsets(t *testing.T) {
	for _, v := range []int16{1, 6, 11} {
		f := (&fakeHost{}).answer(`{"topics":[{"name":"orders","partitions":[
			{"partition":0,"error":0,"offset":14,"timestamp":-1},{"partition":1,"error":6,"offset":-1,"timestamp":-1}]}]}`)
		r := New(f)
		b, _ := do(t, r, listReq(listTopic("orders", listPart(0, -1), listPart(1, -2))), v)
		c := f.only(t)
		if c.msg.API != "listOffsets" || c.timeout != 30*time.Second || c.msg.APIVersion != int(v) {
			t.Fatalf("v%d request %+v timeout %v", v, c.msg, c.timeout)
		}
		jsonEq(t, c.msg.Body, `{"isolationLevel":0,"topics":[{"name":"orders","partitions":[{"partition":0,"timestamp":-1},{"partition":1,"timestamp":-2}]}]}`)
		resp := kmsg.NewPtrListOffsetsResponse()
		decode(t, resp, v, b)
		p := resp.Topics[0].Partitions
		if len(p) != 2 || p[0].ErrorCode != 0 || p[0].Offset != 14 || p[0].Timestamp != -1 || p[1].ErrorCode != 6 || p[1].Offset != -1 {
			t.Fatalf("v%d partitions %+v", v, p)
		}
	}
}

func TestListOffsetsFallback(t *testing.T) {
	for _, err := range []error{hostlink.ErrTimeout, hostlink.ErrNoHost} {
		f := (&fakeHost{}).fail(err)
		r := New(f)
		b, _ := do(t, r, listReq(listTopic("orders", listPart(0, -1), listPart(1, -1))), 11)
		resp := kmsg.NewPtrListOffsetsResponse()
		decode(t, resp, 11, b)
		for _, p := range resp.Topics[0].Partitions {
			if p.ErrorCode != 6 {
				t.Fatalf("%v: got %+v", err, p)
			}
		}
	}
}

// ---------- misc ----------

func TestBadHostJSONFallsBack(t *testing.T) {
	f := (&fakeHost{}).answer(`not json`)
	r := New(f)
	b, _ := do(t, r, listReq(listTopic("orders", listPart(0, -1))), 1)
	resp := kmsg.NewPtrListOffsetsResponse()
	decode(t, resp, 1, b)
	if resp.Topics[0].Partitions[0].ErrorCode != 6 {
		t.Fatalf("got %+v", resp.Topics[0].Partitions[0])
	}
}

func TestUnsupportedKeyAndBadBody(t *testing.T) {
	r := New(&fakeHost{})
	if _, _, err := r.Handle(context.Background(), conn, 20, 0, "", nil); err == nil {
		t.Fatal("unsupported key should error")
	}
	if _, _, err := r.Handle(context.Background(), conn, 3, 12, "", []byte{0xff}); err == nil {
		t.Fatal("truncated body should error")
	}
}

func TestContextEndedReturnsError(t *testing.T) {
	r := New(ctxHost{})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := kmsg.NewPtrMetadataRequest()
	req.SetVersion(12)
	if _, _, err := r.Handle(ctx, conn, 3, 12, "", req.AppendTo(nil)); err == nil {
		t.Fatal("want error when the connection's ctx ended")
	}
}

type ctxHost struct{}

func (ctxHost) Request(ctx context.Context, _ hostlink.RequestMessage, _ time.Duration) (json.RawMessage, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestParseUUID(t *testing.T) {
	id, ok := parseUUID(ordersUUID)
	if !ok || id != ordersID {
		t.Fatalf("got %x %v", id, ok)
	}
	for _, bad := range []string{"", "xyz", ordersUUID[:35], ordersUUID + "0", "6ba7b810x9dad-11d1-80b4-00c04fd430c8"} {
		if _, ok := parseUUID(bad); ok {
			t.Errorf("%q should not parse", bad)
		}
	}
}

// R19: error 0, no records and highWatermark beyond fetchOffset is a tail gap;
// the bridge answers one empty batch spanning [fetchOffset, HW) so clients
// move on. No records at HW, a non-empty answer or an error get no gap batch.
func TestFetchTailGapEmptyBatch(t *testing.T) {
	f := (&fakeHost{}).answer(`{"topics":[{"name":"orders","partitions":[
	  {"partition":0,"error":0,"highWatermark":5,"logStartOffset":0,"records":[]},
	  {"partition":1,"error":0,"highWatermark":9,"logStartOffset":0,"records":[]},
	  {"partition":2,"error":0,"highWatermark":20,"logStartOffset":0,"records":[{"offset":10,"timestamp":1,"key":null,"value":"eA=="}]},
	  {"partition":3,"error":1,"highWatermark":20,"logStartOffset":0,"records":[]}]}]}`)
	r := New(f)
	req := fetchReq(0, fetchTopic("orders", [16]byte{}, fetchPart(0, 3), fetchPart(1, 9), fetchPart(2, 8), fetchPart(3, 2)))
	b, _ := do(t, r, req, 12)
	resp := kmsg.NewPtrFetchResponse()
	decode(t, resp, 12, b)
	p := resp.Topics[0].Partitions

	gap := splitBatches(t, p[0].RecordBatches)
	if len(gap) != 1 || gap[0].FirstOffset != 3 || gap[0].LastOffsetDelta != 1 || gap[0].NumRecords != 0 {
		t.Fatalf("p0 gap batch %+v", gap)
	}
	if len(p[1].RecordBatches) != 0 {
		t.Fatalf("p1 at HW: want no batches, got %d bytes", len(p[1].RecordBatches))
	}
	got := splitBatches(t, p[2].RecordBatches)
	if len(got) != 1 || got[0].FirstOffset != 10 || got[0].NumRecords != 1 {
		t.Fatalf("p2 non-empty answer must not be extended: %+v", got)
	}
	if p[3].ErrorCode != 1 || len(p[3].RecordBatches) != 0 {
		t.Fatalf("p3 %+v", p[3])
	}
}

// Protocol v4: a host fetch entry with `control` goes out as a control
// batch (a transaction marker), between the data batches, so a client's
// position passes the marker in the same fetch, as on Kafka.
func TestFetchControlMarker(t *testing.T) {
	f := (&fakeHost{}).answer(`{"topics":[{"name":"orders","partitions":[
	  {"partition":0,"error":0,"highWatermark":3,"lastStableOffset":3,"logStartOffset":0,"records":[
	    {"offset":0,"timestamp":1,"key":null,"value":"eA=="},
	    {"offset":1,"timestamp":1,"key":null,"value":"eQ=="},
	    {"offset":2,"timestamp":2,"key":null,"value":null,"control":{"producerId":4001,"producerEpoch":1,"commit":true,"coordinatorEpoch":0}}]}]}]}`)
	r := New(f)
	b, _ := do(t, r, fetchReq(1, fetchTopic("orders", [16]byte{}, fetchPart(0, 0))), 12)
	resp := kmsg.NewPtrFetchResponse()
	decode(t, resp, 12, b)
	got := splitBatches(t, resp.Topics[0].Partitions[0].RecordBatches)
	if len(got) != 2 || got[0].NumRecords != 2 || got[1].FirstOffset != 2 || got[1].Attributes != 0x30 || got[1].ProducerID != 4001 || got[1].ProducerEpoch != 1 {
		t.Fatalf("batches %+v", got)
	}
}

// A topic answered with an error carries no topic id (Kafka leaves it zero),
// and the relay does not learn one from it.
func TestMetadataErrorTopicHasNoID(t *testing.T) {
	f := (&fakeHost{}).answer(`{"brokers":[],"controllerId":1,"topics":[
	  {"name":"missing","topicId":"` + paymUUID + `","error":3,"partitions":[]}]}`)
	r := New(f)
	req := kmsg.NewPtrMetadataRequest()
	rt := kmsg.NewMetadataRequestTopic()
	rt.Topic = strp("missing")
	req.Topics = append(req.Topics, rt)
	b, _ := do(t, r, req, 12)
	resp := kmsg.NewPtrMetadataResponse()
	decode(t, resp, 12, b)
	if resp.Topics[0].ErrorCode != 3 || resp.Topics[0].TopicID != [16]byte{} {
		t.Fatalf("topic %+v", resp.Topics[0])
	}
	if n, ok := r.nameOf(paymID); ok {
		t.Fatalf("learned %q from an error topic", n)
	}
}

// ---------- Produce idempotence (Review Focus 4), throttle, messages ----------

// idemBatch is a batch whose header carries the given producer id, epoch and
// base sequence (RecordBatch v2: producerId at 43, epoch at 51, base
// sequence at 53).
func idemBatch(pid int64, epoch int16, seq int32, recs ...kmsg.Record) []byte {
	b := producerBatch(0, recs)
	binary.BigEndian.PutUint64(b[43:], uint64(pid))
	binary.BigEndian.PutUint16(b[51:], uint16(epoch))
	binary.BigEndian.PutUint32(b[53:], uint32(seq))
	reCRC(b)
	return b
}

func TestProduceIdempotenceFieldsFromBatchHeader(t *testing.T) {
	f := (&fakeHost{}).answer(`{"throttleTimeMs":250,"topics":[{"name":"orders","partitions":[
		{"partition":0,"error":0,"baseOffset":12},{"partition":1,"error":45,"message":"out of order"}]}]}`)
	r := New(f)
	two := append(idemBatch(4001, 2, 17, kmsg.Record{Value: []byte("a")}), idemBatch(4002, 9, 40, kmsg.Record{Value: []byte("b")})...)
	req := produceReq(-1, 1000, produceTopic("orders", [16]byte{},
		producePart(0, idemBatch(4001, 2, 17, kmsg.Record{Value: []byte("x")}, kmsg.Record{Value: []byte("y")})),
		producePart(1, two),
	))
	req.TransactionID = strp("tx-1")
	b, _ := do(t, r, req, 9)
	// M1-R12: several batches in one partition: the first batch's header
	// fields, every batch's records.
	jsonEq(t, f.only(t).msg.Body, `{"acks":-1,"timeoutMs":1000,"transactionalId":"tx-1","topics":[{"name":"orders","partitions":[
		{"partition":0,"producerId":4001,"producerEpoch":2,"baseSequence":17,"records":[{"key":null,"value":"eA==","headers":0},{"key":null,"value":"eQ==","headers":0}]},
		{"partition":1,"producerId":4001,"producerEpoch":2,"baseSequence":17,"records":[{"key":null,"value":"YQ==","headers":0},{"key":null,"value":"Yg==","headers":0}]}]}]}`)
	resp := kmsg.NewPtrProduceResponse()
	decode(t, resp, 9, b)
	p := resp.Topics[0].Partitions
	if resp.ThrottleMillis != 250 || p[0].ErrorCode != 0 || p[0].BaseOffset != 12 || p[1].ErrorCode != 45 {
		t.Fatalf("resp %+v", resp)
	}
	// Review Focus 3: v8+ carries the partition message.
	if p[1].ErrorMessage == nil || *p[1].ErrorMessage != "out of order" || p[0].ErrorMessage != nil {
		t.Fatalf("messages %v %v", p[0].ErrorMessage, p[1].ErrorMessage)
	}
}

func TestProduceMessageDroppedBeforeV8(t *testing.T) {
	for _, v := range []int16{3, 7} {
		f := (&fakeHost{}).answer(`{"throttleTimeMs":100,"topics":[{"name":"orders","partitions":[{"partition":0,"error":19,"message":"not enough replicas"}]}]}`)
		r := New(f)
		req := produceReq(-1, 1000, produceTopic("orders", [16]byte{}, producePart(0, batchOf(kmsg.Record{Value: []byte("x")}))))
		b, _ := do(t, r, req, v)
		resp := kmsg.NewPtrProduceResponse()
		decode(t, resp, v, b)
		p := resp.Topics[0].Partitions[0]
		if p.ErrorCode != 19 || p.ErrorMessage != nil || resp.ThrottleMillis != 100 {
			t.Fatalf("v%d %+v throttle %d", v, p, resp.ThrottleMillis)
		}
	}
}

// M1-R5: v4+ passes the request's flag; v0-v3 have none and mean true.
func TestMetadataAllowAutoTopicCreation(t *testing.T) {
	for _, flag := range []bool{false, true} {
		for _, v := range []int16{0, 3, 4, 13} {
			f := (&fakeHost{}).answer(recordedMetadata)
			r := New(f)
			req := kmsg.NewPtrMetadataRequest()
			rt := kmsg.NewMetadataRequestTopic()
			rt.Topic = strp("orders")
			req.Topics = append(req.Topics, rt)
			req.AllowAutoTopicCreation = flag
			do(t, r, req, v)
			want := "true"
			if v >= 4 && !flag {
				want = "false"
			}
			jsonEq(t, f.only(t).msg.Body, `{"topics":["orders"],"allowAutoTopicCreation":`+want+`}`)
		}
	}
}

// Produce: a message dropped before v8 is logged with topic and partition;
// one passed to the client (v8+) is not.
func TestProduceDroppedMessageLogged(t *testing.T) {
	for _, v := range []int16{7, 9} {
		buf := captureLog(t)
		f := (&fakeHost{}).answer(`{"throttleTimeMs":0,"topics":[{"name":"orders","partitions":[{"partition":0,"error":19,"message":"not enough replicas"}]}]}`)
		r := New(f)
		do(t, r, produceReq(-1, 1000, produceTopic("orders", [16]byte{}, producePart(0, batchOf(kmsg.Record{Value: []byte("x")})))), v)
		got := buf.String()
		if v == 9 && got != "" {
			t.Fatalf("v9 logged %q", got)
		}
		if v == 7 && (strings.Count(got, "not enough replicas") != 1 || !strings.Contains(got, "produce") || !strings.Contains(got, "orders/0")) {
			t.Fatalf("v7 log %q", got)
		}
	}
}

// Every key the bridge can serve (the Kafka table and what a served API
// table may list, brokersrv.Capabilities) except ApiVersions is relayed at
// every version it relays: a default request gets a decodable fallback
// answer.
func TestEveryAdvertisedVersionAnswers(t *testing.T) {
	for _, e := range brokersrv.Capabilities() {
		if e.Key == 18 {
			continue
		}
		for v := e.Min; v <= e.Max; v++ {
			req := kmsg.RequestForKey(e.Key)
			if p, ok := req.(*kmsg.ProduceRequest); ok {
				p.Acks = -1
			}
			req.SetVersion(v)
			r := New((&fakeHost{}).fail(hostlink.ErrTimeout))
			b, respond, err := r.Handle(context.Background(), conn, e.Key, v, "cli", req.AppendTo(nil))
			if err != nil || !respond {
				t.Fatalf("key %d v%d: respond %v err %v", e.Key, v, respond, err)
			}
			decode(t, kmsg.ResponseForKey(e.Key), v, b)
		}
	}
}

// ---------- recreated topics (protocol v4 cluster message topics) ----------

// A topic deleted and created again under the same name has a new id: the
// cluster message lists the served topics with their ids, and a request with
// the old id gets UNKNOWN_TOPIC_ID (100) from the relay, as from a broker.
func TestSetTopicsForgetsRecreatedID(t *testing.T) {
	f := &fakeHost{}
	r := New(f)
	learn(t, r, f)
	newID := [16]byte{0xaa, 0xbb, 0xcc, 0xdd, 0, 0, 0x40, 0, 0x80, 0, 0, 0, 0, 0, 0, 1}
	r.SetTopics(map[string]string{"orders": "aabbccdd-0000-4000-8000-000000000001", "payments": paymUUID})
	if _, ok := r.nameOf(ordersID); ok {
		t.Fatal("the old id of orders still names it")
	}
	if n, ok := r.nameOf(newID); !ok || n != "orders" {
		t.Fatalf("new id names %q %v", n, ok)
	}
	if n, ok := r.nameOf(paymID); !ok || n != "payments" {
		t.Fatalf("payments %q %v", n, ok)
	}
	// Fetch v13 with the old id: 100, nothing asked of the host for it.
	f.answer(`{"topics":[]}`)
	b, _ := do(t, r, fetchReq(0, fetchTopic("", ordersID, fetchPart(0, 0))), 13)
	resp := kmsg.NewPtrFetchResponse()
	decode(t, resp, 13, b)
	if len(resp.Topics) != 1 || resp.Topics[0].TopicID != ordersID || resp.Topics[0].Partitions[0].ErrorCode != 100 {
		t.Fatalf("resp %+v", resp)
	}
	// A topic gone from the list names nothing either.
	r.SetTopics(map[string]string{"payments": paymUUID})
	if _, ok := r.nameOf(newID); ok {
		t.Fatal("a deleted topic's id still names it")
	}
}

// A metadata answer with a new id for a known name drops the old id too.
func TestLearnNewIDDropsOld(t *testing.T) {
	f := &fakeHost{}
	r := New(f)
	learn(t, r, f)
	r.learn("orders", [16]byte{9})
	if _, ok := r.nameOf(ordersID); ok {
		t.Fatal("old id kept")
	}
	if n, ok := r.nameOf([16]byte{9}); !ok || n != "orders" {
		t.Fatalf("new id %q %v", n, ok)
	}
}
