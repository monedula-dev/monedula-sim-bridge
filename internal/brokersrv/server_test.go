package brokersrv

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/order"
)

type evClient struct{ connID, clientID, name, version string }

type recEvents struct {
	mu      sync.Mutex
	clients []evClient
	closes  []string
	ch      chan string // "open:c1", "client:c1", "close:c1"
}

func newRecEvents() *recEvents { return &recEvents{ch: make(chan string, 64)} }

func (e *recEvents) ConnOpen(connID string, nodeID int) { e.ch <- "open:" + connID }

func (e *recEvents) ConnClient(connID, clientID, name, version string) {
	e.mu.Lock()
	e.clients = append(e.clients, evClient{connID, clientID, name, version})
	e.mu.Unlock()
	e.ch <- "client:" + connID
}

func (e *recEvents) ConnClose(connID string) {
	e.mu.Lock()
	e.closes = append(e.closes, connID)
	e.mu.Unlock()
	e.ch <- "close:" + connID
}

func (e *recEvents) wait(t *testing.T, want string) {
	t.Helper()
	timeout := time.After(10 * time.Second)
	for {
		select {
		case got := <-e.ch:
			if got == want {
				return
			}
		case <-timeout:
			t.Fatalf("timed out waiting for event %q", want)
		}
	}
}

type call struct {
	info     ConnInfo
	key, ver int16
	clientID string
	body     []byte
}

type fakeHandler struct {
	mu      sync.Mutex
	calls   []call
	resp    []byte
	respond bool
	block   chan struct{} // if set, Handle waits on it (or ctx cancel)
	err     error
}

func (h *fakeHandler) Handle(ctx context.Context, c ConnInfo, key, version int16, clientID string, body []byte) ([]byte, bool, error) {
	h.mu.Lock()
	h.calls = append(h.calls, call{c, key, version, clientID, append([]byte(nil), body...)})
	block, resp, respond, err := h.block, h.resp, h.respond, h.err
	h.mu.Unlock()
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return nil, false, ctx.Err()
		}
	}
	return resp, respond, err
}

func (h *fakeHandler) setRespond(v bool) {
	h.mu.Lock()
	h.respond = v
	h.mu.Unlock()
}

func (h *fakeHandler) callCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.calls)
}

// freeBasePort finds n consecutive free loopback ports in 20000-31999: below
// the ephemeral ranges (Linux 32768+, Windows 49152+), so outgoing test
// connections do not grab them, and clear of the bridge's defaults. A range
// with a port in use is skipped and another one tried.
func freeBasePort(t *testing.T, n int) int {
	t.Helper()
	for try := 0; try < 50; try++ {
		base := 20000 + rand.IntN(12000-n)
		ok := true
		var ls []net.Listener
		for i := 0; i < n; i++ {
			x, err := net.Listen("tcp", "127.0.0.1:"+strconv.Itoa(base+i))
			if err != nil {
				ok = false
				break
			}
			ls = append(ls, x)
		}
		for _, x := range ls {
			x.Close()
		}
		if ok {
			return base
		}
	}
	t.Fatal("no free port range")
	return 0
}

func setup(t *testing.T, h RequestHandler, brokers ...Broker) (*Server, *recEvents, int) {
	t.Helper()
	// A port taken between freeBasePort and Apply is a bind collision:
	// close and retry on another range.
	for try := 0; try < 10; try++ {
		ev := newRecEvents()
		base := freeBasePort(t, 4)
		var bindErr atomic.Bool
		s := New(Options{BasePort: base, Handler: h, Events: ev, OnError: func(error) { bindErr.Store(true) }})
		s.Apply(brokers)
		if bindErr.Load() {
			s.Close()
			continue
		}
		t.Cleanup(s.Close)
		return s, ev, base
	}
	t.Fatal("no free port range")
	return nil, nil, 0
}

func dial(t *testing.T, base, nodeID int) net.Conn {
	t.Helper()
	c, err := net.DialTimeout("tcp", "127.0.0.1:"+strconv.Itoa(base+nodeID-1), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

// frame builds a request frame. clientID nil encodes a null client id.
func frame(req kmsg.Request, corr int32, clientID *string) []byte {
	var b []byte
	b = binary.BigEndian.AppendUint16(b, uint16(req.Key()))
	b = binary.BigEndian.AppendUint16(b, uint16(req.GetVersion()))
	b = binary.BigEndian.AppendUint32(b, uint32(corr))
	if clientID == nil {
		b = binary.BigEndian.AppendUint16(b, 0xffff)
	} else {
		b = binary.BigEndian.AppendUint16(b, uint16(len(*clientID)))
		b = append(b, *clientID...)
	}
	if req.IsFlexible() {
		b = append(b, 0) // empty header tagged fields
	}
	b = req.AppendTo(b)
	return append(binary.BigEndian.AppendUint32(nil, uint32(len(b))), b...)
}

func sendReq(t *testing.T, c net.Conn, req kmsg.Request, corr int32, clientID *string) {
	t.Helper()
	if _, err := c.Write(frame(req, corr, clientID)); err != nil {
		t.Fatal(err)
	}
}

func str(s string) *string { return &s }

func readFrame(t *testing.T, c net.Conn) []byte {
	t.Helper()
	c.SetReadDeadline(time.Now().Add(10 * time.Second))
	var sz [4]byte
	if _, err := io.ReadFull(c, sz[:]); err != nil {
		t.Fatalf("read size: %v", err)
	}
	buf := make([]byte, binary.BigEndian.Uint32(sz[:]))
	if _, err := io.ReadFull(c, buf); err != nil {
		t.Fatalf("read body: %v", err)
	}
	return buf
}

func corrOf(b []byte) int32 { return int32(binary.BigEndian.Uint32(b[:4])) }

// expectClosed asserts the server closes the connection without sending data.
func expectClosed(t *testing.T, c net.Conn) {
	t.Helper()
	c.SetReadDeadline(time.Now().Add(10 * time.Second))
	var b [1]byte
	n, err := c.Read(b[:])
	if err == nil || n != 0 {
		t.Fatalf("expected closed conn, read %d bytes err=%v", n, err)
	}
	if ne, ok := err.(net.Error); ok && ne.Timeout() {
		t.Fatalf("connection not closed: %v", err)
	}
}

func apiVersionsV3(name, ver string) *kmsg.ApiVersionsRequest {
	r := kmsg.NewPtrApiVersionsRequest()
	r.Version = 3
	r.ClientSoftwareName = name
	r.ClientSoftwareVersion = ver
	return r
}

func produceV8() *kmsg.ProduceRequest {
	r := kmsg.NewPtrProduceRequest()
	r.Version = 8 // not flexible
	r.Acks = 1
	return r
}

// Protocol v4: a setup at transaction.version 2 (the host's cluster
// message) reports the feature finalized at 2, supported 0..2 from
// ApiVersions v4, EndTxn and TxnOffsetCommit up to v5, and a new features
// epoch, so clients read the features again; back at level 1 the feature
// goes and the maxima are 4 again.
func TestApiVersionsTransactionVersion(t *testing.T) {
	read := func(v int16, f featureLevels) *kmsg.ApiVersionsResponse {
		t.Helper()
		resp := kmsg.NewPtrApiVersionsResponse()
		resp.Version = v
		if err := resp.ReadFrom(apiVersionsResponse(v, f)); err != nil {
			t.Fatal(err)
		}
		return resp
	}
	maxOf := func(resp *kmsg.ApiVersionsResponse, key int16) int16 {
		for _, k := range resp.ApiKeys {
			if k.ApiKey == key {
				return k.MaxVersion
			}
		}
		return -1
	}
	s := New(Options{})
	if f := s.features(); f.txnVersion != 0 || f.epoch != 0 {
		t.Fatalf("initial %+v", f)
	}
	s.SetTransactionVersion(2)
	s.SetTransactionVersion(2)
	f := s.features()
	if f.txnVersion != 2 || f.epoch != 1 {
		t.Fatalf("after level 2 %+v", f)
	}
	resp := read(4, f)
	if maxOf(resp, 26) != 5 || maxOf(resp, 28) != 5 || resp.FinalizedFeaturesEpoch != 1 {
		t.Fatalf("v4 keys/epoch: EndTxn %d TxnOffsetCommit %d epoch %d", maxOf(resp, 26), maxOf(resp, 28), resp.FinalizedFeaturesEpoch)
	}
	var fin, sup bool
	for _, ff := range resp.FinalizedFeatures {
		fin = fin || (ff.Name == "transaction.version" && ff.MinVersionLevel == 2 && ff.MaxVersionLevel == 2)
	}
	for _, sf := range resp.SupportedFeatures {
		sup = sup || (sf.Name == "transaction.version" && sf.MinVersion == 0 && sf.MaxVersion == 2)
	}
	if !fin || !sup {
		t.Fatalf("features %+v %+v", resp.FinalizedFeatures, resp.SupportedFeatures)
	}
	// Below v4 the supported feature with minimum 0 is left out, as Kafka does.
	if r3 := read(3, f); len(r3.SupportedFeatures) != 1 || len(r3.FinalizedFeatures) != 2 {
		t.Fatalf("v3 features %+v %+v", r3.SupportedFeatures, r3.FinalizedFeatures)
	}
	// A request at an advertised version is decoded: EndTxn v5 only at level 2.
	endV5 := kmsg.NewPtrEndTxnRequest()
	endV5.Version = 5
	frame := append([]byte{0, 26, 0, 5, 0, 0, 0, 9, 0, 1, 'c'}, endV5.AppendTo(nil)...)
	if _, _, ok := parseHeaderFor(frame, f); !ok {
		t.Fatal("EndTxn v5 refused at transaction version 2")
	}
	if _, _, ok := parseHeaderFor(frame, featureLevels{}); ok {
		t.Fatal("EndTxn v5 accepted at transaction version 1")
	}
	s.SetTransactionVersion(1)
	f = s.features()
	resp = read(4, f)
	if f.epoch != 2 || maxOf(resp, 26) != 4 || maxOf(resp, 28) != 4 || len(resp.FinalizedFeatures) != 1 {
		t.Fatalf("back at level 1: %+v EndTxn %d finalized %+v", f, maxOf(resp, 26), resp.FinalizedFeatures)
	}
}

func TestApiVersionsV3AndClientEvent(t *testing.T) {
	_, ev, base := setup(t, &fakeHandler{}, Broker{NodeID: 1, Alive: true})
	c := dial(t, base, 1)
	ev.wait(t, "open:c1")

	sendReq(t, c, apiVersionsV3("apache-kafka-java", "4.1.0"), 7, str("my-client"))
	f := readFrame(t, c)

	// ApiVersions responses always use response header v0: just the corr id.
	if corrOf(f) != 7 {
		t.Fatalf("correlation id = %d", corrOf(f))
	}
	resp := kmsg.NewPtrApiVersionsResponse()
	resp.Version = 3
	if err := resp.ReadFrom(f[4:]); err != nil {
		t.Fatal(err)
	}
	if resp.ErrorCode != 0 {
		t.Fatalf("error code %d", resp.ErrorCode)
	}
	got := map[int16][2]int16{}
	for _, k := range resp.ApiKeys {
		got[k.ApiKey] = [2]int16{k.MinVersion, k.MaxVersion}
	}
	wantTable := map[int16][2]int16{
		// Produce advertised from v0 and accepted from v3 (KAFKA-18659).
		0: {0, 13}, 1: {4, 18}, 2: {1, 11}, 3: {0, 13}, 18: {0, 5},
		22: {0, 5}, 10: {0, 6}, 11: {0, 9}, 14: {0, 5}, 12: {0, 4}, 13: {0, 5},
		8: {2, 10}, 9: {1, 10}, 19: {2, 7}, 32: {1, 4}, 60: {0, 2}, 15: {0, 6}, 16: {0, 5},
		69: {0, 1}, 35: {1, 5}, 55: {0, 2}, 44: {0, 1}, 33: {0, 2}, 37: {0, 3}, 20: {1, 6}, 42: {0, 3},
		21: {0, 2}, 29: {1, 3}, 30: {1, 3}, 31: {1, 3},
		// Protocol v4: transactions.
		24: {0, 3}, 25: {0, 4}, 26: {0, 4}, 28: {0, 4},
		// protocol v4: KIP-848
		68: {0, 1},
		// Protocol v4: DescribeTransactions, ListTransactions.
		65: {0, 0}, 66: {0, 2},
		// Protocol v4: DescribeProducers, WriteTxnMarkers.
		61: {0, 0}, 27: {1, 2},
	}
	if len(got) != len(wantTable) {
		t.Fatalf("table has %d keys: %v", len(got), got)
	}
	// Kafka 4.4.0's metadata.version (4.4-IV0 = 31), finalized, as a broker
	// reports it: admin UIs read the cluster's Kafka version from it.
	if len(resp.FinalizedFeatures) != 1 || resp.FinalizedFeatures[0].Name != "metadata.version" ||
		resp.FinalizedFeatures[0].MinVersionLevel != 31 || resp.FinalizedFeatures[0].MaxVersionLevel != 31 {
		t.Fatalf("finalized features %+v", resp.FinalizedFeatures)
	}
	if len(resp.SupportedFeatures) != 1 || resp.SupportedFeatures[0].MinVersion != 7 || resp.SupportedFeatures[0].MaxVersion != 31 {
		t.Fatalf("supported features %+v", resp.SupportedFeatures)
	}
	for k, r := range wantTable {
		if got[k] != r {
			t.Fatalf("key %d = %v, want %v", k, got[k], r)
		}
	}
	for _, e := range Table() {
		if got[e.Key] != [2]int16{e.advertisedMin(), e.Max} {
			t.Fatalf("key %d = %v, want %v", e.Key, got[e.Key], e)
		}
		if e.Max > kmsg.RequestForKey(e.Key).MaxVersion() {
			t.Fatalf("key %d max %d exceeds kmsg", e.Key, e.Max)
		}
	}

	ev.wait(t, "client:c1")
	ev.mu.Lock()
	defer ev.mu.Unlock()
	want := evClient{"c1", "my-client", "apache-kafka-java", "4.1.0"}
	if len(ev.clients) != 1 || ev.clients[0] != want {
		t.Fatalf("client events = %v, want %v", ev.clients, want)
	}
}

func TestApiVersionsTooHighGetsV0Error35(t *testing.T) {
	_, _, base := setup(t, &fakeHandler{}, Broker{NodeID: 1, Alive: true})
	c := dial(t, base, 1)

	id := "x"
	var b []byte
	b = binary.BigEndian.AppendUint16(b, 18)
	b = binary.BigEndian.AppendUint16(b, 99)
	b = binary.BigEndian.AppendUint32(b, 5)
	b = binary.BigEndian.AppendUint16(b, uint16(len(id)))
	b = append(b, id...)
	b = append(b, 0, 0, 0) // some body the server must ignore
	c.Write(append(binary.BigEndian.AppendUint32(nil, uint32(len(b))), b...))

	f := readFrame(t, c)
	if corrOf(f) != 5 {
		t.Fatalf("corr = %d", corrOf(f))
	}
	resp := kmsg.NewPtrApiVersionsResponse()
	resp.Version = 0
	if err := resp.ReadFrom(f[4:]); err != nil {
		t.Fatal(err)
	}
	if resp.ErrorCode != 35 {
		t.Fatalf("error code = %d, want 35", resp.ErrorCode)
	}
	if len(resp.ApiKeys) != 39 {
		t.Fatalf("keys = %d", len(resp.ApiKeys))
	}
}

func TestUnsupportedKeyClosesConnection(t *testing.T) {
	_, ev, base := setup(t, &fakeHandler{}, Broker{NodeID: 1, Alive: true})
	c := dial(t, base, 1)
	ev.wait(t, "open:c1")

	req := kmsg.NewPtrAlterPartitionAssignmentsRequest() // key 45 is not advertised
	req.Version = 0
	sendReq(t, c, req, 1, str("x"))
	expectClosed(t, c)
	ev.wait(t, "close:c1")
}

func TestVersionOutsideRangeClosesConnection(t *testing.T) {
	_, ev, base := setup(t, &fakeHandler{}, Broker{NodeID: 1, Alive: true})
	c := dial(t, base, 1)
	ev.wait(t, "open:c1")

	req := kmsg.NewPtrFetchRequest()
	req.Version = 3 // below the advertised minimum
	sendReq(t, c, req, 1, str("x"))
	expectClosed(t, c)
	ev.wait(t, "close:c1")
}

// Kafka 4.4.0 advertises Produce from v0 (KAFKA-18659) and rejects v0-v2:
// the connection closes whatever the acks, and nothing reaches the handler
// (no acks=0 drop, which is the Iggy gateway's rule under a served table).
func TestProduceBelowV3ClosesConnection(t *testing.T) {
	h := &fakeHandler{}
	_, ev, base := setup(t, h, Broker{NodeID: 1, Alive: true})
	for i, acks := range []int16{0, 1, -1} {
		c := dial(t, base, 1)
		id := "c" + strconv.Itoa(i+1)
		ev.wait(t, "open:"+id)
		req := kmsg.NewPtrProduceRequest()
		req.Version = int16(i) // v0, v1, v2
		req.Acks = acks
		sendReq(t, c, req, 1, str("x"))
		expectClosed(t, c)
		ev.wait(t, "close:"+id)
	}
	if h.callCount() != 0 {
		t.Fatalf("%d requests reached the handler", h.callCount())
	}
}

func TestApplyRemovesBrokerListenerAndConnections(t *testing.T) {
	s, ev, base := setup(t, &fakeHandler{}, Broker{NodeID: 1, Alive: true}, Broker{NodeID: 2, Alive: true})
	c1 := dial(t, base, 1)
	ev.wait(t, "open:c1")
	c2 := dial(t, base, 2)
	ev.wait(t, "open:c2")

	s.Apply([]Broker{{NodeID: 1, Alive: true}, {NodeID: 2, Alive: false}})
	expectClosed(t, c2)
	ev.wait(t, "close:c2")
	if c, err := net.DialTimeout("tcp", "127.0.0.1:"+strconv.Itoa(base+1), time.Second); err == nil {
		c.Close()
		t.Fatal("listener for node 2 still accepting")
	}

	// Node 1 untouched; idempotent re-apply keeps its connection.
	s.Apply([]Broker{{NodeID: 1, Alive: true}})
	sendReq(t, c1, apiVersionsV3("a", "1"), 1, str("x"))
	readFrame(t, c1)

	// Omitting the broker entirely closes it too.
	s.Apply(nil)
	expectClosed(t, c1)
	ev.wait(t, "close:c1")
}

func TestHandlerReceivesRequestAndFlexibleResponseHeader(t *testing.T) {
	h := &fakeHandler{resp: []byte{1, 2, 3}, respond: true}
	_, ev, base := setup(t, h, Broker{NodeID: 2, Alive: true})
	c := dial(t, base, 2)

	req := kmsg.NewPtrMetadataRequest() // flexible from v9
	req.Version = 12
	topic := kmsg.NewMetadataRequestTopic()
	topic.Topic = str("t1")
	req.Topics = append(req.Topics, topic)
	sendReq(t, c, req, 42, str("cid"))

	f := readFrame(t, c)
	want := append(binary.BigEndian.AppendUint32(nil, 42), 0, 1, 2, 3) // corr + empty tags + resp
	if string(f) != string(want) {
		t.Fatalf("frame = %v, want %v", f, want)
	}
	h.mu.Lock()
	if len(h.calls) != 1 {
		h.mu.Unlock()
		t.Fatalf("calls = %d", len(h.calls))
	}
	cl := h.calls[0]
	h.mu.Unlock()
	if cl.info != (ConnInfo{ConnID: "c1", NodeID: 2}) || cl.key != 3 || cl.ver != 12 || cl.clientID != "cid" {
		t.Fatalf("call = %+v", cl)
	}
	if string(cl.body) != string(req.AppendTo(nil)) {
		t.Fatalf("body = %v", cl.body)
	}
	// conn.client fired with empty software (first request is not ApiVersions v3).
	ev.wait(t, "client:c1")
	ev.mu.Lock()
	defer ev.mu.Unlock()
	if ev.clients[0] != (evClient{"c1", "cid", "", ""}) {
		t.Fatalf("client = %v", ev.clients[0])
	}
}

func TestNonFlexibleResponseHeaderAndNoRespond(t *testing.T) {
	h := &fakeHandler{resp: []byte{9}, respond: true}
	_, _, base := setup(t, h, Broker{NodeID: 1, Alive: true})
	c := dial(t, base, 1)
	req := produceV8()
	sendReq(t, c, req, 3, str("c"))
	f := readFrame(t, c)
	want := append(binary.BigEndian.AppendUint32(nil, 3), 9)
	if string(f) != string(want) {
		t.Fatalf("frame = %v, want %v", f, want)
	}

	// respond=false: nothing written; the next request's answer is the next frame.
	h.setRespond(false)
	sendReq(t, c, req, 4, str("c"))
	for h.callCount() < 2 {
		time.Sleep(5 * time.Millisecond)
	}
	h.setRespond(true)
	sendReq(t, c, req, 5, str("c"))
	f = readFrame(t, c)
	if corrOf(f) != 5 {
		t.Fatalf("first frame after acks=0 has corr %d, want 5", corrOf(f))
	}
}

func TestNullClientIDNoClientEventUntilNonEmpty(t *testing.T) {
	h := &fakeHandler{resp: []byte{0}, respond: true}
	_, ev, base := setup(t, h, Broker{NodeID: 1, Alive: true})
	c := dial(t, base, 1)

	r := produceV8()
	sendReq(t, c, r, 1, nil)
	readFrame(t, c)
	sendReq(t, c, r, 2, str("late"))
	readFrame(t, c)
	sendReq(t, c, r, 3, str("later"))
	readFrame(t, c)
	ev.wait(t, "client:c1")
	ev.mu.Lock()
	defer ev.mu.Unlock()
	if len(ev.clients) != 1 || ev.clients[0].clientID != "late" {
		t.Fatalf("clients = %v", ev.clients)
	}
}

// A connection's requests are handled concurrently (a request waiting for the
// host does not hold up the ones behind it), and answered in request order.
func TestRequestsPipelinedAnsweredInOrder(t *testing.T) {
	h := &orderedHandler{release: map[int32]chan struct{}{1: make(chan struct{}), 2: make(chan struct{}), 3: make(chan struct{})}}
	_, _, base := setup(t, h, Broker{NodeID: 1, Alive: true})
	c := dial(t, base, 1)
	r := produceV8()
	for corr := int32(1); corr <= 3; corr++ {
		sendReq(t, c, r, corr, str(fmt.Sprintf("c%d", corr)))
	}
	deadline := time.Now().Add(10 * time.Second)
	for h.started() < 3 {
		if time.Now().After(deadline) {
			t.Fatalf("only %d of 3 requests reached the handler while the first was in flight", h.started())
		}
		time.Sleep(5 * time.Millisecond)
	}
	// The last finishes first, then the second: nothing is written before the first.
	close(h.release[3])
	close(h.release[2])
	time.Sleep(50 * time.Millisecond)
	c.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
	if _, err := c.Read(make([]byte, 1)); err == nil {
		t.Fatal("a response was written before the first request's")
	}
	c.SetReadDeadline(time.Time{})
	close(h.release[1])
	for want := int32(1); want <= 3; want++ {
		if got := corrOf(readFrame(t, c)); got != want {
			t.Fatalf("response corr %d, want %d", got, want)
		}
	}
	// The requests passed the ordering gate in the order they were read.
	if got := h.gateOrder(); len(got) != 3 || got[0] != 1 || got[1] != 2 || got[2] != 3 {
		t.Fatalf("gate order %v, want [1 2 3]", got)
	}
}

// orderedHandler records when each request passes the connection's ordering
// gate (as hostlink.Request does before writing to the host) and answers
// when its release channel closes. Request n carries client id "c<n>".
type orderedHandler struct {
	mu      sync.Mutex
	n       int32
	gated   []int32
	release map[int32]chan struct{}
}

func (h *orderedHandler) Handle(ctx context.Context, c ConnInfo, key, version int16, clientID string, body []byte) ([]byte, bool, error) {
	var me int32
	fmt.Sscanf(clientID, "c%d", &me)
	h.mu.Lock()
	h.n++
	ch := h.release[me]
	h.mu.Unlock()
	// Earlier requests pass the gate first, whatever order the goroutines run in.
	order.Wait(ctx)
	h.mu.Lock()
	h.gated = append(h.gated, me)
	h.mu.Unlock()
	order.Release(ctx)
	select {
	case <-ch:
	case <-ctx.Done():
		return nil, false, ctx.Err()
	}
	return []byte{byte(me)}, true, nil
}

func (h *orderedHandler) started() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return int(h.n)
}

func (h *orderedHandler) gateOrder() []int32 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]int32(nil), h.gated...)
}

// Past maxInFlight requests the read loop stops reading: the next request is
// not handled until a response goes out.
func TestPipelineIsBounded(t *testing.T) {
	h := &fakeHandler{resp: []byte{0}, respond: true, block: make(chan struct{})}
	_, _, base := setup(t, h, Broker{NodeID: 1, Alive: true})
	c := dial(t, base, 1)
	r := produceV8()
	for corr := int32(1); corr <= maxInFlight+5; corr++ {
		sendReq(t, c, r, corr, str("c"))
	}
	deadline := time.Now().Add(10 * time.Second)
	for h.callCount() < maxInFlight {
		if time.Now().After(deadline) {
			t.Fatalf("%d calls, want %d", h.callCount(), maxInFlight)
		}
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond)
	if n := h.callCount(); n > maxInFlight {
		t.Fatalf("%d requests in flight, want at most %d", n, maxInFlight)
	}
	close(h.block)
	for want := int32(1); want <= maxInFlight+5; want++ {
		if got := corrOf(readFrame(t, c)); got != want {
			t.Fatalf("response corr %d, want %d", got, want)
		}
	}
}

func TestHandlerErrorClosesConnection(t *testing.T) {
	h := &fakeHandler{err: io.ErrUnexpectedEOF}
	_, ev, base := setup(t, h, Broker{NodeID: 1, Alive: true})
	c := dial(t, base, 1)
	sendReq(t, c, produceV8(), 1, str("c"))
	expectClosed(t, c)
	ev.wait(t, "close:c1")
}

func TestServerCloseCancelsHandlerAndClosesOnce(t *testing.T) {
	h := &fakeHandler{block: make(chan struct{})}
	s, ev, base := setup(t, h, Broker{NodeID: 1, Alive: true})
	c := dial(t, base, 1)
	sendReq(t, c, produceV8(), 1, str("c"))
	ev.wait(t, "client:c1") // request is in (or about to be in) the handler
	s.Close()
	expectClosed(t, c)
	ev.wait(t, "close:c1")
	s.Close() // idempotent
	time.Sleep(50 * time.Millisecond)
	ev.mu.Lock()
	defer ev.mu.Unlock()
	if len(ev.closes) != 1 {
		t.Fatalf("closes = %v", ev.closes)
	}
}

func TestOversizeFrameClosesConnection(t *testing.T) {
	_, ev, base := setup(t, &fakeHandler{}, Broker{NodeID: 1, Alive: true})
	c := dial(t, base, 1)
	c.Write(binary.BigEndian.AppendUint32(nil, 200<<20))
	expectClosed(t, c)
	ev.wait(t, "close:c1")
}

// R17: Drain closes every listener at once and idle connections at once, but a
// connection busy in Handle keeps its ctx, writes its response, then closes.
func TestDrainLetsInFlightResponseFinish(t *testing.T) {
	h := &fakeHandler{block: make(chan struct{}), resp: []byte{9}, respond: true}
	s, ev, base := setup(t, h, Broker{NodeID: 1, Alive: true}, Broker{NodeID: 2, Alive: true})
	busy := dial(t, base, 1)
	ev.wait(t, "open:c1")
	sendReq(t, busy, produceV8(), 7, str("c"))
	deadline := time.Now().Add(5 * time.Second)
	for h.callCount() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if h.callCount() != 1 {
		t.Fatal("request never reached the handler")
	}
	idle := dial(t, base, 2)
	ev.wait(t, "open:c2")

	s.Drain()

	expectClosed(t, idle)
	ev.wait(t, "close:c2")
	for _, node := range []int{1, 2} {
		if c, err := net.DialTimeout("tcp", "127.0.0.1:"+strconv.Itoa(base+node-1), time.Second); err == nil {
			c.Close()
			t.Fatalf("listener for node %d still accepting after Drain", node)
		}
	}

	close(h.block) // the handler was not cancelled, so it answers
	if got := readFrame(t, busy); corrOf(got) != 7 || got[len(got)-1] != 9 {
		t.Fatalf("in-flight response %v", got)
	}
	expectClosed(t, busy)
	ev.wait(t, "close:c1")
	time.Sleep(50 * time.Millisecond)
	ev.mu.Lock()
	defer ev.mu.Unlock()
	if len(ev.closes) != 2 {
		t.Fatalf("closes = %v", ev.closes)
	}
}

// After Drain, Apply opens listeners again and Close still ends a connection
// whose handler is blocked.
func TestDrainThenApplyAndClose(t *testing.T) {
	h := &fakeHandler{block: make(chan struct{})}
	s, ev, base := setup(t, h, Broker{NodeID: 1, Alive: true})
	c := dial(t, base, 1)
	sendReq(t, c, produceV8(), 1, str("c"))
	ev.wait(t, "client:c1")
	s.Drain()
	s.Apply([]Broker{{NodeID: 1, Alive: true}})
	c2 := dial(t, base, 1)
	ev.wait(t, "open:c2")
	_ = c2
	s.Close() // must cancel the draining handler, not hang
	expectClosed(t, c)
	ev.wait(t, "close:c1")
	expectClosed(t, c2)
}

// R6/R8: an ApiVersions request above our max is answered with error 35 but
// does not use up the connection's single conn.client event, so the client's
// retry at a supported version reports its software.
func TestApiVersionsTooHighKeepsClientEventForRetry(t *testing.T) {
	_, ev, base := setup(t, &fakeHandler{}, Broker{NodeID: 1, Alive: true})
	c := dial(t, base, 1)

	id := "my-client"
	var b []byte
	b = binary.BigEndian.AppendUint16(b, 18)
	b = binary.BigEndian.AppendUint16(b, 99)
	b = binary.BigEndian.AppendUint32(b, 1)
	b = binary.BigEndian.AppendUint16(b, uint16(len(id)))
	b = append(b, id...)
	c.Write(append(binary.BigEndian.AppendUint32(nil, uint32(len(b))), b...))
	readFrame(t, c)

	sendReq(t, c, apiVersionsV3("apache-kafka-java", "4.1.0"), 2, str(id))
	readFrame(t, c)
	ev.wait(t, "client:c1")
	ev.mu.Lock()
	defer ev.mu.Unlock()
	want := evClient{"c1", id, "apache-kafka-java", "4.1.0"}
	if len(ev.clients) != 1 || ev.clients[0] != want {
		t.Fatalf("client events = %v, want %v", ev.clients, want)
	}
}

// flakyListener fails its first n Accepts with a non-close error.
type flakyListener struct {
	net.Listener
	mu sync.Mutex
	n  int
}

func (f *flakyListener) Accept() (net.Conn, error) {
	f.mu.Lock()
	if f.n > 0 {
		f.n--
		f.mu.Unlock()
		return nil, errors.New("accept: too many open files")
	}
	f.mu.Unlock()
	return f.Listener.Accept()
}

// An Accept error other than a closed listener is retried with backoff; the
// listener keeps serving and stops only when closed.
func TestAcceptErrorIsRetried(t *testing.T) {
	ev := newRecEvents()
	s := New(Options{Handler: &fakeHandler{}, Events: ev})
	inner, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	l := &listener{ln: &flakyListener{Listener: inner, n: 3}, conns: map[*conn]struct{}{}}
	s.mu.Lock()
	s.listeners[1] = l
	s.wg.Add(1)
	s.mu.Unlock()
	go s.accept(1, l)

	c, err := net.DialTimeout("tcp", inner.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ev.wait(t, "open:c1")

	done := make(chan struct{})
	go func() { s.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not stop the accept loop")
	}
}

// A frame header alone must not reserve the whole announced size: the body
// is read as it arrives.
func TestFrameBufferGrowsWithData(t *testing.T) {
	body := bytes.Repeat([]byte{1}, 1024)
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	_, err := readFrameBody(bytes.NewReader(body), maxFrame)
	runtime.ReadMemStats(&after)
	if err == nil {
		t.Fatal("short body should fail")
	}
	if got := after.TotalAlloc - before.TotalAlloc; got > 8<<20 {
		t.Fatalf("allocated %d bytes for a 1 KiB body announcing %d", got, maxFrame)
	}
	f, err := readFrameBody(bytes.NewReader(body), int32(len(body)))
	if err != nil || !bytes.Equal(f, body) {
		t.Fatalf("full body: %v, %d bytes", err, len(f))
	}
}
