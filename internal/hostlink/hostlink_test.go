package hostlink

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

const testCode = "ABC234"

type rig struct {
	link *Link
	srv  *httptest.Server
	url  string
}

func newRig(t *testing.T, tick time.Duration) *rig {
	t.Helper()
	l := New(Options{Code: testCode, BridgeVersion: "0.2.0-dev", BasePort: 19092, Tick: tick})
	srv := httptest.NewServer(l.Handler())
	t.Cleanup(srv.Close)
	return &rig{link: l, srv: srv, url: "ws" + strings.TrimPrefix(srv.URL, "http")}
}

func dial(t *testing.T, url, origin string) (*websocket.Conn, *http.Response, error) {
	t.Helper()
	h := http.Header{}
	if origin != "" {
		h.Set("Origin", origin)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, resp, err := websocket.Dial(ctx, url, &websocket.DialOptions{HTTPHeader: h})
	if c != nil {
		t.Cleanup(func() { c.CloseNow() })
	}
	return c, resp, err
}

// send writes v as JSON and fails the test on error; test goroutine only.
func send(t *testing.T, c *websocket.Conn, v any) {
	t.Helper()
	if err := trySend(c, v); err != nil {
		t.Fatal(err)
	}
}

// trySend writes v as JSON; safe from any goroutine.
func trySend(c *websocket.Conn, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	return c.Write(ctx, websocket.MessageText, b)
}

func recv(t *testing.T, c *websocket.Conn, d time.Duration) (Envelope, []byte, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	_, b, err := c.Read(ctx)
	if err != nil {
		return Envelope{}, nil, err
	}
	var e Envelope
	if err := json.Unmarshal(b, &e); err != nil {
		t.Errorf("bad json %q: %v", b, err)
	}
	return e, b, nil
}

// pair dials, says hello and reads the welcome.
func pair(t *testing.T, r *rig) *websocket.Conn {
	t.Helper()
	c, _, err := dial(t, r.url, "http://localhost:4321")
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	send(t, c, HelloMessage{Type: TypeHello, ProtocolVersion: ProtocolVersion, Token: testCode, KafkaBaseline: "kafka-4.4-stable"})
	e, _, err := recv(t, c, 3*time.Second)
	if err != nil || e.Type != TypeWelcome {
		t.Fatalf("want welcome, got %+v err %v", e, err)
	}
	waitFor(t, func() bool { return r.link.Paired() })
	return c
}

// waitSlotFree waits until a new host can pair: no host is paired and the
// departed one's unpair (ticks stopped, OnUnpaired callbacks run) is over.
// Paired() turns false before that (R15b), so a re-pair right after it can
// still be refused with 1008 "busy".
func waitSlotFree(t *testing.T, r *rig) {
	t.Helper()
	waitFor(t, r.link.SlotFree)
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition not met in time")
}

// nextNonTick reads frames until one that is not a tick and fails the test
// on error; test goroutine only.
func nextNonTick(t *testing.T, c *websocket.Conn) (Envelope, []byte) {
	t.Helper()
	e, b, err := tryNextNonTick(t, c)
	if err != nil {
		t.Fatalf("recv: %v", err)
	}
	return e, b
}

// tryNextNonTick is nextNonTick returning the error; safe from any goroutine.
func tryNextNonTick(t *testing.T, c *websocket.Conn) (Envelope, []byte, error) {
	for {
		e, b, err := recv(t, c, 3*time.Second)
		if err != nil || e.Type != TypeTick {
			return e, b, err
		}
	}
}

func TestOriginCheck(t *testing.T) {
	r := newRig(t, time.Hour)
	for _, o := range []string{
		"https://monedula.dev", "https://www.monedula.dev",
		"http://localhost:4321", "http://127.0.0.1:4321",
	} {
		c, _, err := dial(t, r.url, o)
		if err != nil {
			t.Errorf("origin %q should be allowed: %v", o, err)
			continue
		}
		c.CloseNow()
	}
	for _, o := range []string{"https://evil.example", "http://localhost:4322", "https://monedula.dev/", "HTTPS://monedula.dev", ""} {
		_, resp, err := dial(t, r.url, o)
		if err == nil {
			t.Errorf("origin %q should be refused", o)
			continue
		}
		if resp == nil || resp.StatusCode != http.StatusForbidden {
			t.Errorf("origin %q: want 403, got %v", o, resp)
		}
	}
}

func TestWrongToken(t *testing.T) {
	r := newRig(t, time.Hour)
	c, _, err := dial(t, r.url, "http://localhost:4321")
	if err != nil {
		t.Fatal(err)
	}
	send(t, c, HelloMessage{Type: TypeHello, ProtocolVersion: ProtocolVersion, Token: "ZZZZZZ"})
	e, b, err := recv(t, c, 3*time.Second)
	if err != nil || e.Type != TypeRefused {
		t.Fatalf("want refused, got %s err %v", b, err)
	}
	var m RefusedMessage
	json.Unmarshal(b, &m)
	if m.Reason != ReasonToken {
		t.Fatalf("reason %q", m.Reason)
	}
	if _, _, err := recv(t, c, 3*time.Second); websocket.CloseStatus(err) == -1 {
		t.Fatalf("want close, got %v", err)
	}
	if r.link.Paired() {
		t.Fatal("must not be paired")
	}
}

func TestWrongVersion(t *testing.T) {
	r := newRig(t, time.Hour)
	c, _, _ := dial(t, r.url, "http://localhost:4321")
	// Version is checked before token: wrong both gives version.
	send(t, c, HelloMessage{Type: TypeHello, ProtocolVersion: ProtocolVersion - 1, Token: "ZZZZZZ"})
	_, b, err := recv(t, c, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var m RefusedMessage
	json.Unmarshal(b, &m)
	if m.Type != TypeRefused || m.Reason != ReasonVersion {
		t.Fatalf("got %s", b)
	}
	if _, _, err := recv(t, c, 3*time.Second); websocket.CloseStatus(err) == -1 {
		t.Fatalf("want close, got %v", err)
	}
	if r.link.Paired() {
		t.Fatal("must not be paired")
	}
}

func TestBadFirstMessageCloses(t *testing.T) {
	r := newRig(t, time.Hour)
	c, _, _ := dial(t, r.url, "http://localhost:4321")
	send(t, c, ClusterMessage{Type: TypeCluster})
	if _, _, err := recv(t, c, 3*time.Second); websocket.CloseStatus(err) == -1 {
		t.Fatalf("want close, got %v", err)
	}
	if r.link.Paired() {
		t.Fatal("must not be paired")
	}
}

// Before hello the read limit is small, so an unauthenticated socket cannot
// make the bridge buffer a huge message; after welcome it is 64 MiB.
func TestOversizedPreHelloCloses(t *testing.T) {
	r := newRig(t, time.Hour)
	c, _, err := dial(t, r.url, "http://localhost:4321")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c.Write(ctx, websocket.MessageText, []byte(`{"type":"hello","pad":"`+strings.Repeat("x", 8<<10)+`"}`))
	if _, _, err := recv(t, c, 3*time.Second); websocket.CloseStatus(err) != websocket.StatusMessageTooBig {
		t.Fatalf("want close 1009, got %v", err)
	}
	if r.link.Paired() {
		t.Fatal("must not be paired")
	}
}

func TestLargeMessageAfterWelcome(t *testing.T) {
	r := newRig(t, time.Hour)
	c := pair(t, r)
	send(t, c, map[string]any{"type": TypeCluster, "controllerId": 7, "pad": strings.Repeat("x", 1<<20)})
	select {
	case m := <-r.link.Cluster():
		if m.ControllerID != 7 {
			t.Fatalf("got %+v", m)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no cluster")
	}
}

func TestWelcomeCarriesBasePort(t *testing.T) {
	r := newRig(t, time.Hour)
	c, _, _ := dial(t, r.url, "http://localhost:4321")
	send(t, c, HelloMessage{Type: TypeHello, ProtocolVersion: ProtocolVersion, Token: testCode})
	_, b, err := recv(t, c, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var w WelcomeMessage
	json.Unmarshal(b, &w)
	if w.Type != TypeWelcome || w.ProtocolVersion != ProtocolVersion || w.BridgeVersion != "0.2.0-dev" || w.BasePort != 19092 {
		t.Fatalf("got %s", b)
	}
	// The tick interval goes with it, so the host steps the sim by as much.
	if w.TickMs != int(time.Hour/time.Millisecond) {
		t.Fatalf("tickMs: got %s", b)
	}
	// Protocol v4: this bridge encodes transaction markers as control batches.
	if !w.ControlBatches {
		t.Fatalf("controlBatches: got %s", b)
	}
	waitFor(t, func() bool { return r.link.Paired() })
}

func TestTicks(t *testing.T) {
	r := newRig(t, 30*time.Millisecond)
	c := pair(t, r)
	for i := 1; i <= 4; i++ {
		e, b, err := recv(t, c, 2*time.Second)
		if err != nil || e.Type != TypeTick {
			t.Fatalf("want tick, got %s err %v", b, err)
		}
		var m TickMessage
		json.Unmarshal(b, &m)
		if m.Seq != int64(i) {
			t.Fatalf("seq %d, want %d", m.Seq, i)
		}
	}
}

func TestTickSeqRestartsPerPairing(t *testing.T) {
	r := newRig(t, 20*time.Millisecond)
	c := pair(t, r)
	for i := 0; i < 2; i++ {
		recv(t, c, 2*time.Second)
	}
	c.Close(websocket.StatusNormalClosure, "")
	waitSlotFree(t, r)
	c2 := pair(t, r)
	_, b, err := recv(t, c2, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var m TickMessage
	json.Unmarshal(b, &m)
	if m.Seq != 1 {
		t.Fatalf("seq %d after re-pair, want 1", m.Seq)
	}
}

func TestSecondSocketRefusedFirstStays(t *testing.T) {
	r := newRig(t, 20*time.Millisecond)
	c := pair(t, r)
	// M1-R11: a browser cannot see an HTTP 409, so the second socket is
	// upgraded and then closed with 1008 "busy", without any message.
	c2, _, err := dial(t, r.url, "http://localhost:4321")
	if err != nil {
		t.Fatalf("second socket should be upgraded, got %v", err)
	}
	expectBusy(t, c2)
	if !r.link.Paired() {
		t.Fatal("first must stay paired")
	}
	if e, b, err := recv(t, c, 2*time.Second); err != nil || e.Type != TypeTick {
		t.Fatalf("first socket should still get ticks, got %s err %v", b, err)
	}
}

func TestRequestAnswered(t *testing.T) {
	r := newRig(t, time.Hour)
	c := pair(t, r)
	go func() {
		for {
			e, b, err := recv(t, c, 3*time.Second)
			if err != nil {
				return
			}
			if e.Type == TypeRequest {
				var m RequestMessage
				json.Unmarshal(b, &m)
				if err := trySend(c, ResponseMessage{Type: TypeResponse, ID: m.ID, Body: json.RawMessage(`{"echo":"` + m.API + `"}`)}); err != nil {
					t.Errorf("answer: %v", err)
					return
				}
			}
		}
	}()
	body, err := r.link.Request(context.Background(), RequestMessage{
		ConnID: "c1", NodeID: 1, API: "metadata", APIVersion: 12, ClientID: "x",
		ExpectResponse: true, Body: json.RawMessage(`{"topics":null}`),
	}, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if string(body) != `{"echo":"metadata"}` {
		t.Fatalf("body %s", body)
	}
}

func TestRequestFieldsAndIDs(t *testing.T) {
	r := newRig(t, time.Hour)
	c := pair(t, r)
	go r.link.Request(context.Background(), RequestMessage{ID: 999, Type: "junk", ConnID: "c9", NodeID: 2, API: "fetch", APIVersion: 4, ClientID: "cl", ExpectResponse: true, Body: json.RawMessage(`{"a":1}`)}, time.Second)
	_, b := nextNonTick(t, c)
	var m RequestMessage
	json.Unmarshal(b, &m)
	if m.Type != TypeRequest || m.ID != 1 || m.ConnID != "c9" || m.NodeID != 2 || m.API != "fetch" || m.APIVersion != 4 || m.ClientID != "cl" || !m.ExpectResponse || string(m.Body) != `{"a":1}` {
		t.Fatalf("got %s", b)
	}
}

func TestRequestNoResponseExpected(t *testing.T) {
	r := newRig(t, time.Hour)
	c := pair(t, r)
	start := time.Now()
	body, err := r.link.Request(context.Background(), RequestMessage{API: "produce", Body: json.RawMessage(`{}`)}, 5*time.Second)
	if body != nil || err != nil || time.Since(start) > time.Second {
		t.Fatalf("want immediate (nil,nil), got %s %v", body, err)
	}
	_, b := nextNonTick(t, c)
	var m RequestMessage
	json.Unmarshal(b, &m)
	if m.Type != TypeRequest || m.ExpectResponse {
		t.Fatalf("got %s", b)
	}
}

func TestRequestUnpaired(t *testing.T) {
	r := newRig(t, time.Hour)
	_, err := r.link.Request(context.Background(), RequestMessage{API: "metadata", ExpectResponse: true}, time.Second)
	if !errors.Is(err, ErrNoHost) {
		t.Fatalf("got %v", err)
	}
}

func TestRequestContextCancel(t *testing.T) {
	r := newRig(t, time.Hour)
	pair(t, r)
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(30 * time.Millisecond); cancel() }()
	_, err := r.link.Request(ctx, RequestMessage{API: "metadata", ExpectResponse: true}, 5*time.Second)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
}

func TestRequestTimeoutAndLateAnswerDropped(t *testing.T) {
	r := newRig(t, time.Hour)
	c := pair(t, r)
	errc := make(chan error, 1)
	go func() {
		_, err := r.link.Request(context.Background(), RequestMessage{API: "fetch", ExpectResponse: true}, 80*time.Millisecond)
		errc <- err
	}()
	_, b := nextNonTick(t, c)
	var m RequestMessage
	json.Unmarshal(b, &m)
	if err := <-errc; !errors.Is(err, ErrTimeout) {
		t.Fatalf("got %v", err)
	}
	// Late answer: dropped, the link stays paired, and the next request works.
	send(t, c, ResponseMessage{Type: TypeResponse, ID: m.ID, Body: json.RawMessage(`{"late":true}`)})
	go func() {
		e, b, err := tryNextNonTick(t, c)
		if err != nil || e.Type != TypeRequest {
			t.Errorf("want the second request, got %s err %v", b, err)
			return
		}
		var m2 RequestMessage
		json.Unmarshal(b, &m2)
		if err := trySend(c, ResponseMessage{Type: TypeResponse, ID: m2.ID, Body: json.RawMessage(`{"ok":true}`)}); err != nil {
			t.Errorf("answer: %v", err)
		}
	}()
	body, err := r.link.Request(context.Background(), RequestMessage{API: "fetch", ExpectResponse: true}, 2*time.Second)
	if err != nil || string(body) != `{"ok":true}` {
		t.Fatalf("got %s %v", body, err)
	}
	if !r.link.Paired() {
		t.Fatal("should still be paired")
	}
}

func TestHostDisconnectFailsInFlight(t *testing.T) {
	r := newRig(t, time.Hour)
	c := pair(t, r)
	var mu sync.Mutex
	var order []string
	r.link.OnUnpaired(func() { mu.Lock(); order = append(order, "unpaired"); mu.Unlock() })
	const n = 3
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		go func() {
			_, err := r.link.Request(context.Background(), RequestMessage{API: "fetch", ExpectResponse: true}, 10*time.Second)
			errs <- err
		}()
	}
	for i := 0; i < n; i++ {
		nextNonTick(t, c)
	}
	c.CloseNow()
	for i := 0; i < n; i++ {
		select {
		case err := <-errs:
			if !errors.Is(err, ErrNoHost) {
				t.Fatalf("got %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("waiter not released")
		}
	}
	waitFor(t, func() bool { mu.Lock(); defer mu.Unlock(); return len(order) == 1 })
	if r.link.Paired() {
		t.Fatal("must be unpaired")
	}
}

func TestRepairAfterDisconnect(t *testing.T) {
	r := newRig(t, time.Hour)
	c := pair(t, r)
	c.CloseNow()
	waitSlotFree(t, r)
	pair(t, r)
}

func TestClusterDelivered(t *testing.T) {
	r := newRig(t, time.Hour)
	c := pair(t, r)
	send(t, c, ClusterMessage{Type: TypeCluster, Brokers: []Broker{{ID: "broker-1", NodeID: 1, Alive: true}}, ControllerID: 1})
	select {
	case m := <-r.link.Cluster():
		if len(m.Brokers) != 1 || m.Brokers[0].NodeID != 1 || !m.Brokers[0].Alive || m.ControllerID != 1 {
			t.Fatalf("got %+v", m)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no cluster")
	}
}

func TestClusterNewestReplacesUnread(t *testing.T) {
	r := newRig(t, time.Hour)
	c := pair(t, r)
	for i := 1; i <= 3; i++ {
		send(t, c, ClusterMessage{Type: TypeCluster, ControllerID: i})
	}
	time.Sleep(200 * time.Millisecond)
	select {
	case m := <-r.link.Cluster():
		if m.ControllerID != 3 {
			t.Fatalf("want newest (3), got %d", m.ControllerID)
		}
	case <-time.After(time.Second):
		t.Fatal("no cluster")
	}
}

func TestConnEvents(t *testing.T) {
	r := newRig(t, time.Hour)
	// Unpaired: no-ops, must not panic or block.
	r.link.ConnOpen("c0", 1)
	c := pair(t, r)
	r.link.ConnOpen("c1", 2)
	r.link.ConnClient("c1", "app", "apache-kafka-java", "4.1.0")
	r.link.ConnClose("c1")
	var got []string
	for i := 0; i < 3; i++ {
		e, b := nextNonTick(t, c)
		got = append(got, e.Type)
		switch e.Type {
		case TypeConnOpen:
			var m ConnOpenMessage
			json.Unmarshal(b, &m)
			if m.ConnID != "c1" || m.NodeID != 2 {
				t.Fatalf("got %s", b)
			}
		case TypeConnClient:
			var m ConnClientMessage
			json.Unmarshal(b, &m)
			if m.ConnID != "c1" || m.ClientID != "app" || m.SoftwareName != "apache-kafka-java" || m.SoftwareVersion != "4.1.0" {
				t.Fatalf("got %s", b)
			}
		case TypeConnClose:
			var m ConnCloseMessage
			json.Unmarshal(b, &m)
			if m.ConnID != "c1" {
				t.Fatalf("got %s", b)
			}
		}
	}
	if strings.Join(got, ",") != "conn.open,conn.client,conn.close" {
		t.Fatalf("order %v", got)
	}
}

// blockRequestWrites makes every request frame write hang until its write
// context ends, like a host that stopped reading with full socket buffers.
func blockRequestWrites(l *Link) {
	l.writeFrame = func(ctx context.Context, c *websocket.Conn, b []byte) error {
		if strings.Contains(string(b), `"type":"request"`) {
			<-ctx.Done()
			return ctx.Err()
		}
		return c.Write(ctx, websocket.MessageText, b)
	}
}

// R15(a): a request whose frame cannot be written (the host stops reading)
// still returns at its own deadline, or when ctx ends, not after writeTimeout.
func TestRequestWriteBoundedByDeadlineAndContext(t *testing.T) {
	r := newRig(t, time.Hour)
	blockRequestWrites(r.link)
	pair(t, r)

	start := time.Now()
	_, err := r.link.Request(context.Background(), RequestMessage{API: "produce", ExpectResponse: true, Body: json.RawMessage(`{}`)}, 200*time.Millisecond)
	if !errors.Is(err, ErrTimeout) {
		t.Fatalf("want ErrTimeout, got %v", err)
	}
	if d := time.Since(start); d >= writeTimeout {
		t.Fatalf("request returned after %v, not bounded by its deadline", d)
	}
}

func TestRequestWriteBoundedByContext(t *testing.T) {
	r := newRig(t, time.Hour)
	blockRequestWrites(r.link)
	pair(t, r)
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(100 * time.Millisecond); cancel() }()
	start := time.Now()
	_, err := r.link.Request(ctx, RequestMessage{API: "produce", ExpectResponse: false, Body: json.RawMessage(`{}`)}, time.Minute)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", err)
	}
	if d := time.Since(start); d >= writeTimeout {
		t.Fatalf("request returned after %v, not bounded by ctx", d)
	}
}

// expectBusy asserts the next read is a close 1008 "busy" with no message
// before it.
func expectBusy(t *testing.T, c *websocket.Conn) {
	t.Helper()
	_, b, err := recv(t, c, 3*time.Second)
	if err == nil {
		t.Fatalf("want close 1008 busy, got message %s", b)
	}
	var ce websocket.CloseError
	if !errors.As(err, &ce) || ce.Code != websocket.StatusPolicyViolation || ce.Reason != "busy" {
		t.Fatalf("want close 1008 busy, got %v", err)
	}
}

// R15(b): while OnUnpaired callbacks run, the slot stays taken: a new socket
// and a hello on an already upgraded socket are both closed with 1008 "busy".
func TestPairingSlotHeldWhileOnUnpairedRuns(t *testing.T) {
	r := newRig(t, time.Hour)
	entered := make(chan struct{})
	release := make(chan struct{})
	// The final pair below unpairs again when the test's sockets close, so
	// the callback runs twice: close entered only once.
	var enteredOnce sync.Once
	r.link.OnUnpaired(func() { enteredOnce.Do(func() { close(entered) }); <-release })

	a, _, err := dial(t, r.url, "http://localhost:4321")
	if err != nil {
		t.Fatal(err)
	}
	b, _, err := dial(t, r.url, "http://localhost:4321") // upgraded before anyone paired
	if err != nil {
		t.Fatal(err)
	}
	send(t, a, HelloMessage{Type: TypeHello, ProtocolVersion: ProtocolVersion, Token: testCode})
	if e, _, err := recv(t, a, 3*time.Second); err != nil || e.Type != TypeWelcome {
		t.Fatalf("want welcome, got %+v %v", e, err)
	}
	a.CloseNow()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("OnUnpaired not called")
	}
	if r.link.Paired() || r.link.SlotFree() {
		t.Fatalf("during OnUnpaired: Paired %v SlotFree %v, want false false", r.link.Paired(), r.link.SlotFree())
	}

	late, _, err := dial(t, r.url, "http://localhost:4321")
	if err != nil {
		t.Fatalf("upgrade during unpair: want upgraded then closed, got %v", err)
	}
	expectBusy(t, late)
	send(t, b, HelloMessage{Type: TypeHello, ProtocolVersion: ProtocolVersion, Token: testCode})
	expectBusy(t, b)

	close(release)
	waitSlotFree(t, r) // the slot frees after the callback returns, not as it does
	pair(t, r)
}

// R15(c): an unread cluster message from a host that went away is dropped.
func TestClusterDrainedOnUnpair(t *testing.T) {
	r := newRig(t, time.Hour)
	done := make(chan struct{})
	r.link.OnUnpaired(func() { close(done) })
	c := pair(t, r)
	send(t, c, ClusterMessage{Type: TypeCluster, Brokers: []Broker{{NodeID: 1, Alive: true}}})
	waitFor(t, func() bool { return len(r.link.cluster) == 1 })
	c.CloseNow()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("OnUnpaired not called")
	}
	select {
	case m := <-r.link.Cluster():
		t.Fatalf("stale cluster still readable: %+v", m)
	default:
	}
}

func TestCloseUnpairsAndRefuses(t *testing.T) {
	r := newRig(t, time.Hour)
	c := pair(t, r)
	r.link.Close()
	if _, _, err := recv(t, c, 3*time.Second); err == nil {
		t.Fatal("host socket should be closed")
	}
	waitFor(t, func() bool { return !r.link.Paired() })
	if _, _, err := dial(t, r.url, "http://localhost:4321"); err == nil {
		t.Fatal("upgrade after Close should be refused")
	}
}

// The cluster message's topic list reaches OnTopics in the read loop; a
// message without one (an older host) does not call it.
func TestClusterTopicsCallback(t *testing.T) {
	r := newRig(t, time.Hour)
	got := make(chan []TopicID, 4)
	r.link.OnTopics(func(ts []TopicID) { got <- ts })
	c := pair(t, r)
	send(t, c, ClusterMessage{Type: TypeCluster, ControllerID: 1})
	send(t, c, ClusterMessage{Type: TypeCluster, ControllerID: 2, Topics: []TopicID{{Name: "orders", TopicID: "6ba7b810-9dad-11d1-80b4-00c04fd430c8"}}})
	select {
	case ts := <-got:
		if len(ts) != 1 || ts[0].Name != "orders" || ts[0].TopicID != "6ba7b810-9dad-11d1-80b4-00c04fd430c8" {
			t.Fatalf("got %+v", ts)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no topics")
	}
	select {
	case ts := <-got:
		t.Fatalf("called again with %+v", ts)
	case <-time.After(200 * time.Millisecond):
	}
}
