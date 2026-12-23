package bridge

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/hostlink"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const code = "ABC234"

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func canDial(addr string) bool {
	c, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
	if err != nil {
		return false
	}
	c.Close()
	return true
}

// fakeHost pairs with the bridge and answers metadata requests; every request
// it sees is reported on reqs. It never calls t.Fatal off the test goroutine.
type fakeHost struct {
	c    *websocket.Conn
	reqs chan hostlink.RequestMessage
}

func startHost(t *testing.T, wsAddr string, basePort int) *fakeHost {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	h := http.Header{}
	h.Set("Origin", "http://localhost:4321")
	c, _, err := websocket.Dial(ctx, "ws://"+wsAddr+"/", &websocket.DialOptions{HTTPHeader: h})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	c.SetReadLimit(64 << 20)
	t.Cleanup(func() { c.CloseNow() })
	write := func(v any) error {
		b, _ := json.Marshal(v)
		wctx, wcancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer wcancel()
		return c.Write(wctx, websocket.MessageText, b)
	}
	if err := write(hostlink.HelloMessage{Type: hostlink.TypeHello, ProtocolVersion: hostlink.ProtocolVersion, Token: code}); err != nil {
		t.Fatal(err)
	}
	_, b, err := c.Read(ctx)
	var w hostlink.WelcomeMessage
	if err != nil || json.Unmarshal(b, &w) != nil || w.Type != hostlink.TypeWelcome || w.BasePort != basePort {
		t.Fatalf("want welcome, got %s %v", b, err)
	}
	if err := write(hostlink.ClusterMessage{Type: hostlink.TypeCluster, ControllerID: 1,
		Brokers: []hostlink.Broker{{ID: "broker-1", NodeID: 1, Alive: true}}}); err != nil {
		t.Fatal(err)
	}
	fh := &fakeHost{c: c, reqs: make(chan hostlink.RequestMessage, 16)}
	answer := `{"brokers":[{"nodeId":1,"host":"127.0.0.1","port":` + strconv.Itoa(basePort) + `}],"controllerId":1,"topics":[]}`
	go func() {
		for {
			_, b, err := c.Read(context.Background())
			if err != nil {
				return
			}
			var m hostlink.RequestMessage
			if json.Unmarshal(b, &m) != nil || m.Type != hostlink.TypeRequest {
				continue
			}
			fh.reqs <- m
			if m.ExpectResponse && m.API == "metadata" {
				write(hostlink.ResponseMessage{Type: hostlink.TypeResponse, ID: m.ID, Body: json.RawMessage(answer)})
			}
		}
	}()
	return fh
}

func readFrame(t *testing.T, c net.Conn) (corr int32, rest []byte) {
	t.Helper()
	c.SetReadDeadline(time.Now().Add(5 * time.Second))
	var sz [4]byte
	if _, err := io.ReadFull(c, sz[:]); err != nil {
		t.Fatalf("read size: %v", err)
	}
	buf := make([]byte, binary.BigEndian.Uint32(sz[:]))
	if _, err := io.ReadFull(c, buf); err != nil {
		t.Fatalf("read frame: %v", err)
	}
	return int32(binary.BigEndian.Uint32(buf)), buf[4:]
}

func TestBridgeEndToEnd(t *testing.T) {
	base := freePort(t)
	b, err := New(Options{WSPort: 0, BasePort: base, Code: code, Version: "test", Tick: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- b.Run(ctx) }()
	defer cancel()

	brokerAddr := "127.0.0.1:" + strconv.Itoa(base)
	if canDial(brokerAddr) {
		t.Fatal("no listener may open before a host pairs")
	}
	host := startHost(t, b.Addr(), base)
	waitFor(t, "broker listener", func() bool { return canDial(brokerAddr) })

	cl, err := net.Dial("tcp", brokerAddr)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	f := kmsg.NewRequestFormatter(kmsg.FormatterClientID("cli"))

	// Produce acks=0 (corr 1) then Metadata (corr 2): the first frame back
	// must be the Metadata answer, so the Produce wrote none.
	batch := []byte{} // an empty records field is a valid (empty) partition
	prod := kmsg.NewPtrProduceRequest()
	prod.Version = 9
	prod.Acks = 0
	pt := kmsg.NewProduceRequestTopic()
	pt.Topic = "orders"
	pp := kmsg.NewProduceRequestTopicPartition()
	pp.Records = batch
	pt.Partitions = append(pt.Partitions, pp)
	prod.Topics = append(prod.Topics, pt)
	md := kmsg.NewPtrMetadataRequest()
	md.Version = 12
	// AppendRequest patches the length at dst[0], so encode each frame alone.
	frames := append(f.AppendRequest(nil, prod, 1), f.AppendRequest(nil, md, 2)...)
	if _, err := cl.Write(frames); err != nil {
		t.Fatal(err)
	}
	corr, rest := readFrame(t, cl)
	if corr != 2 {
		t.Fatalf("first response has correlation id %d, want 2 (acks=0 must not answer)", corr)
	}
	resp := kmsg.NewPtrMetadataResponse()
	resp.Version = 12
	if err := resp.ReadFrom(rest[1:]); err != nil { // skip the empty header tag buffer
		t.Fatal(err)
	}
	if len(resp.Brokers) != 1 || resp.Brokers[0].Port != int32(base) {
		t.Fatalf("metadata %+v", resp)
	}

	got := map[string]hostlink.RequestMessage{}
	for len(got) < 2 {
		select {
		case m := <-host.reqs:
			got[m.API] = m
		case <-time.After(5 * time.Second):
			t.Fatalf("host saw only %v", got)
		}
	}
	if p := got["produce"]; p.ExpectResponse || p.ConnID == "" || p.NodeID != 1 {
		t.Fatalf("produce relayed as %+v", p)
	}

	// R17 / Review Focus 1: a pending Produce (acks=1) on cl and a pending
	// Fetch on a second connection; the host never answers them and then goes
	// away. Each client gets the fallback, then its connection closes, and the
	// listener refuses new connections.
	cl2, err := net.Dial("tcp", brokerAddr)
	if err != nil {
		t.Fatal(err)
	}
	defer cl2.Close()
	prod.Acks = 1
	prod.TimeoutMillis = 30000
	fetch := kmsg.NewPtrFetchRequest()
	fetch.Version = 12
	fetch.MaxWaitMillis = 500
	fetch.MinBytes = 1
	fetch.MaxBytes = 1 << 20
	ft := kmsg.NewFetchRequestTopic()
	ft.Topic = "orders"
	fp := kmsg.NewFetchRequestTopicPartition()
	fp.PartitionMaxBytes = 1 << 20
	ft.Partitions = append(ft.Partitions, fp)
	fetch.Topics = append(fetch.Topics, ft)
	if _, err := cl.Write(f.AppendRequest(nil, prod, 3)); err != nil {
		t.Fatal(err)
	}
	if _, err := cl2.Write(f.AppendRequest(nil, fetch, 4)); err != nil {
		t.Fatal(err)
	}
	pending := map[string]bool{}
	for !pending["produce"] || !pending["fetch"] {
		select {
		case m := <-host.reqs:
			pending[m.API] = true
		case <-time.After(5 * time.Second):
			t.Fatalf("host saw only %v", pending)
		}
	}
	host.c.CloseNow()

	corr, rest = readFrame(t, cl)
	pr := kmsg.NewPtrProduceResponse()
	pr.Version = 9
	if err := pr.ReadFrom(rest[1:]); err != nil || corr != 3 {
		t.Fatalf("produce fallback corr %d: %v", corr, err)
	}
	if e := pr.Topics[0].Partitions[0].ErrorCode; e != 7 {
		t.Fatalf("produce fallback error %d, want 7", e)
	}
	corr, rest = readFrame(t, cl2)
	fr := kmsg.NewPtrFetchResponse()
	fr.Version = 12
	if err := fr.ReadFrom(rest[1:]); err != nil || corr != 4 {
		t.Fatalf("fetch fallback corr %d: %v", corr, err)
	}
	if e := fr.Topics[0].Partitions[0].ErrorCode; e != 6 {
		t.Fatalf("fetch fallback error %d, want 6", e)
	}
	for _, c := range []net.Conn{cl, cl2} {
		c.SetReadDeadline(time.Now().Add(5 * time.Second))
		if n, err := c.Read(make([]byte, 1)); err == nil || n != 0 {
			t.Fatalf("connection should close after the fallback (n=%d err=%v)", n, err)
		} else if ne, ok := err.(net.Error); ok && ne.Timeout() {
			t.Fatal("connection not closed after the fallback")
		}
	}
	if canDial(brokerAddr) {
		t.Fatal("listener still accepting after the host left")
	}

	// A new host pairs and its cluster opens the listener again. The listener
	// closes a moment before the old host's slot is free ("busy" until then).
	waitFor(t, "pairing slot", b.SlotFree)
	startHost(t, b.Addr(), base)
	waitFor(t, "listener reopen", func() bool { return canDial(brokerAddr) })

	cancel()
	select {
	case err := <-runErr:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after ctx ended")
	}
	if canDial(brokerAddr) {
		t.Fatal("listener still open after shutdown")
	}
	if canDial(b.Addr()) {
		t.Fatal("WebSocket listener still open after shutdown")
	}
}

func TestNewBindsLoopbackOnly(t *testing.T) {
	b, err := New(Options{WSPort: 0, BasePort: freePort(t), Code: code, Version: "test"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { b.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()
	host, _, err := net.SplitHostPort(b.Addr())
	if err != nil || host != "127.0.0.1" {
		t.Fatalf("addr %q", b.Addr())
	}
}
