package e2e_test

// End-to-end tests: the bridge runs in-process, internal/fakehost pairs with
// it as the engine host, and a real franz-go client talks Kafka to it.

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/bridge"
	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/fakehost"
	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/relay"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const code = "E2E234"

// lockedBuf collects the bridge's log (listener bind errors).
type lockedBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuf) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

type env struct {
	t    *testing.T
	b    *bridge.Bridge
	base int
	host *fakehost.Host
}

func (e *env) addr(nodeID int) string {
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(e.base+nodeID-1))
}

// freeBase picks three contiguous free ports on 127.0.0.1 in 20000-31999:
// below the ephemeral ranges (Linux 32768+, Windows 49152+), where outgoing
// test connections would otherwise grab the next ports, and clear of a real
// bridge's defaults (19092, 19190).
func freeBase() (int, bool) {
	base := 20000 + rand.IntN(12000-2)
	for i := 0; i <= 2; i++ {
		l, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(base+i)))
		if err != nil {
			return 0, false
		}
		defer l.Close()
	}
	return base, true
}

func canDial(addr string) bool {
	c, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
	if err != nil {
		return false
	}
	c.Close()
	return true
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func pair(t *testing.T, wsAddr string) *fakehost.Host {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	h, err := fakehost.Dial(ctx, wsAddr, code)
	if err != nil {
		t.Fatalf("pair: %v", err)
	}
	t.Cleanup(h.Close)
	return h
}

// start runs a bridge on a free port range, pairs a fake host and waits for
// the three broker listeners. A bind collision retries on a new range.
func start(t *testing.T) *env { return startMode(t, false) }

// startGateway is start with the fake host in gateway mode: Apache Iggy's
// Kafka gateway 0.2.0 table, served on one listener (node 1).
func startGateway(t *testing.T) *env { return startMode(t, true) }

func startMode(t *testing.T, gateway bool) *env {
	t.Helper()
	dialHost, nodes := fakehost.Dial, 3
	if gateway {
		dialHost, nodes = fakehost.DialGateway, 1
	}
	for attempt := 0; attempt < 10; attempt++ {
		base, ok := freeBase()
		if !ok {
			continue
		}
		log := &lockedBuf{}
		b, err := bridge.New(bridge.Options{WSPort: 0, BasePort: base, Code: code, Version: "e2e", Tick: 50 * time.Millisecond, Log: log})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		runErr := make(chan error, 1)
		go func() { runErr <- b.Run(ctx) }()
		stop := func() {
			cancel()
			select {
			case <-runErr:
			case <-time.After(10 * time.Second):
				t.Error("bridge Run did not return")
			}
		}
		e := &env{t: t, b: b, base: base}
		ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
		h, err := dialHost(ctx2, b.Addr(), code)
		cancel2()
		if err != nil {
			stop()
			t.Fatalf("pair: %v", err)
		}
		e.host = h
		up := func() bool {
			for n := 1; n <= nodes; n++ {
				if !canDial(e.addr(n)) {
					return false
				}
			}
			return true
		}
		// The log also carries the served API table's notes: only a
		// listener's bind error means a port was taken.
		bindErr := func() bool { return strings.Contains(log.String(), "listen tcp") }
		deadline := time.Now().Add(5 * time.Second)
		ready := false
		for !bindErr() && !ready && time.Now().Before(deadline) {
			if ready = up(); !ready {
				time.Sleep(20 * time.Millisecond)
			}
		}
		time.Sleep(20 * time.Millisecond) // let Apply report any bind error
		if bindErr() {
			h.Close()
			stop()
			continue // a port was taken meanwhile; try another range
		}
		if !ready {
			h.Close()
			stop()
			t.Fatal("broker listeners did not open")
		}
		t.Cleanup(stop)
		t.Cleanup(h.Close) // runs before stop
		return e
	}
	t.Fatal("no free port range for the brokers")
	return nil
}

// client builds a kgo client tuned for fast tests. It keeps kgo's default
// compression, [snappy, none], so produce batches reach the bridge compressed.
func (e *env) client(opts ...kgo.Opt) *kgo.Client {
	e.t.Helper()
	base := []kgo.Opt{
		kgo.SeedBrokers(e.addr(1), e.addr(3)),
		kgo.DisableIdempotentWrite(),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.DefaultProduceTopic("orders"),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.MetadataMinAge(50 * time.Millisecond),
		kgo.FetchMaxWait(200 * time.Millisecond),
		kgo.DialTimeout(time.Second),
		kgo.RetryBackoffFn(func(int) time.Duration { return 50 * time.Millisecond }),
	}
	cl, err := kgo.NewClient(append(base, opts...)...)
	if err != nil {
		e.t.Fatal(err)
	}
	e.t.Cleanup(cl.Close)
	return cl
}

// consume reads n records from the given partitions, failing on any fetch error.
func (e *env) consume(topic string, parts []int32, n int) []*kgo.Record {
	e.t.Helper()
	offs := map[int32]kgo.Offset{}
	for _, p := range parts {
		offs[p] = kgo.NewOffset().AtStart()
	}
	cl := e.client(kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: offs}))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var got []*kgo.Record
	for len(got) < n {
		fs := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			e.t.Fatalf("consumed %d of %d records before the deadline", len(got), n)
		}
		for _, fe := range fs.Errors() {
			e.t.Fatalf("fetch error %s/%d: %v", fe.Topic, fe.Partition, fe.Err)
		}
		got = append(got, fs.Records()...)
	}
	return got
}

func produce(t *testing.T, cl *kgo.Client, p int32, key, value string) *kgo.Record {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	r := &kgo.Record{Partition: p, Key: []byte(key), Value: []byte(value)}
	if err := cl.ProduceSync(ctx, r).FirstErr(); err != nil {
		t.Fatalf("produce %s to partition %d: %v", value, p, err)
	}
	return r
}

func TestProduceAndConsume(t *testing.T) {
	e := start(t)
	cl := e.client()

	want := map[int32][]string{}
	for i := 0; i < 10; i++ {
		p := int32(i % 3)
		r := produce(t, cl, p, fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i))
		if r.Offset != int64(len(want[p])) {
			t.Fatalf("record %d at offset %d, want %d", i, r.Offset, len(want[p]))
		}
		want[p] = append(want[p], fmt.Sprintf("k%d=v%d", i, i))
	}

	got := map[int32][]string{}
	for _, r := range e.consume("orders", []int32{0, 1, 2}, 10) {
		if r.Offset != int64(len(got[r.Partition])) {
			t.Fatalf("partition %d: offset %d out of order", r.Partition, r.Offset)
		}
		got[r.Partition] = append(got[r.Partition], string(r.Key)+"="+string(r.Value))
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("consumed %v, want %v", got, want)
	}
}

// Review Focus 2: a cluster message marks broker 2 dead; its listener closes,
// its connections drop, and a kgo producer fails over to the new leader.
func TestBrokerDeathFailover(t *testing.T) {
	e := start(t)
	cl := e.client()
	for i := 0; i < 5; i++ {
		produce(t, cl, 1, fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i))
	}
	raw, err := net.Dial("tcp", e.addr(2))
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()

	e.host.MoveLeader("orders", 1, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := e.host.KillBroker(ctx, 2); err != nil {
		t.Fatal(err)
	}

	raw.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := raw.Read(make([]byte, 1)); !dropped(err) {
		t.Fatalf("broker 2 connection should drop, read returned %v", err)
	}
	waitFor(t, "broker 2 listener to close", func() bool { return !canDial(e.addr(2)) })

	for i := 5; i < 10; i++ {
		produce(t, cl, 1, fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i))
	}
	if via2, via3 := e.host.AppendedVia(2), e.host.AppendedVia(3); via2 != 5 || via3 != 5 {
		t.Fatalf("appended via broker 2: %d, via broker 3: %d; want 5 and 5", via2, via3)
	}
	recs := e.consume("orders", []int32{1}, 10)
	for i, r := range recs {
		if want := fmt.Sprintf("v%d", i); string(r.Value) != want || r.Offset != int64(i) {
			t.Fatalf("record %d: offset %d value %q, want %q", i, r.Offset, r.Value, want)
		}
	}
}

// dropped reports whether a read failed because the peer closed or reset the
// connection, rather than timing out.
func dropped(err error) bool {
	var ne net.Error
	return errors.Is(err, io.EOF) || err != nil && !(errors.As(err, &ne) && ne.Timeout())
}

// Review Focus 1 (R10, R17): the host disconnects with requests in flight on
// three connections: a Produce to broker 1, a Produce to broker 2 and a parked
// Fetch on broker 3. Each gets the contract's fallback (7 for Produce, 6 for
// the Fetch partition) well before its own timeout (10 s, 15 s), new
// connections are refused until a host pairs again, and a fresh host restores
// service.
func TestHostDisconnect(t *testing.T) {
	e := start(t)
	cl := e.client()
	produce(t, cl, 0, "k0", "v0") // loads metadata; Seen("produce") is now 1
	e.host.HoldProduce(true)

	// Raw requests through kgo's own per-broker connections, so the test sees
	// the bridge's error codes. Each targets its partition's leader.
	type answer struct {
		resp kmsg.Response
		err  error
		at   time.Time
	}
	send := func(node int32, req kmsg.Request) <-chan answer {
		ch := make(chan answer, 1)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			resp, err := cl.Broker(int(node)).Request(ctx, req)
			ch <- answer{resp, err, time.Now()}
		}()
		return ch
	}
	prod1 := send(1, heldProduce(0))
	prod2 := send(2, heldProduce(1))
	fetch3 := send(3, parkedFetch(2))
	waitFor(t, "the held produces and the parked fetch to reach the host", func() bool {
		return e.host.Seen("produce") == 3 && e.host.Seen("fetch") == 1
	})

	closed := time.Now()
	e.host.Close()

	wait := func(name string, ch <-chan answer) kmsg.Response {
		t.Helper()
		select {
		case a := <-ch:
			if a.err != nil {
				t.Fatalf("%s: %v", name, a.err)
			}
			if d := a.at.Sub(closed); d > 2*time.Second {
				t.Fatalf("%s answered %v after the host left, want under 2s", name, d)
			}
			return a.resp
		case <-time.After(20 * time.Second):
			t.Fatalf("%s never answered", name)
			return nil
		}
	}
	for _, pr := range []struct {
		name string
		ch   <-chan answer
	}{{"produce via broker 1", prod1}, {"produce via broker 2", prod2}} {
		resp := wait(pr.name, pr.ch).(*kmsg.ProduceResponse)
		if code := resp.Topics[0].Partitions[0].ErrorCode; code != kerr.RequestTimedOut.Code {
			t.Fatalf("%s: partition error %d, want %d (REQUEST_TIMED_OUT)", pr.name, code, kerr.RequestTimedOut.Code)
		}
	}
	fr := wait("fetch via broker 3", fetch3).(*kmsg.FetchResponse)
	if code := fr.Topics[0].Partitions[0].ErrorCode; code != kerr.NotLeaderForPartition.Code {
		t.Fatalf("fetch: partition error %d, want %d (NOT_LEADER_OR_FOLLOWER)", code, kerr.NotLeaderForPartition.Code)
	}

	for n := 1; n <= 3; n++ {
		waitFor(t, "listener "+strconv.Itoa(n)+" to refuse", func() bool { return !canDial(e.addr(n)) })
	}

	// A fresh host pairs; the listeners reopen and producing works again.
	// The listeners close inside the bridge's unpair cleanup, which keeps the
	// pairing slot until it returns (R15b): pairing as soon as they refuse
	// could be closed with "busy", so wait for the slot itself.
	waitFor(t, "the pairing slot to be free", e.b.SlotFree)
	e.host = pair(t, e.b.Addr())
	for n := 1; n <= 3; n++ {
		waitFor(t, "listener "+strconv.Itoa(n)+" to reopen", func() bool { return canDial(e.addr(n)) })
	}
	cl2 := e.client()
	if r := produce(t, cl2, 0, "k1", "v1"); r.Offset != 0 {
		t.Fatalf("first record on the fresh host at offset %d, want 0", r.Offset)
	}
}

// ordersID is the topic id of orders; kgo picks Produce v13 and Fetch v13+,
// which name topics by id, so raw requests carry both name and id.
func ordersID() [16]byte {
	var id [16]byte
	b, _ := hex.DecodeString(strings.ReplaceAll(fakehost.TopicID("orders"), "-", ""))
	copy(id[:], b)
	return id
}

// heldProduce is a one-record acks=all Produce to orders/p with a 10 s timeout.
func heldProduce(p int32) *kmsg.ProduceRequest {
	req := kmsg.NewPtrProduceRequest()
	req.Acks = -1
	req.TimeoutMillis = 10000
	rt := kmsg.NewProduceRequestTopic()
	rt.Topic = "orders"
	rt.TopicID = ordersID()
	rp := kmsg.NewProduceRequestTopicPartition()
	rp.Partition = p
	rp.Records = relay.EncodeBatch([]relay.FetchedRecord{{Value: []byte("raw")}})
	rt.Partitions = append(rt.Partitions, rp)
	req.Topics = append(req.Topics, rt)
	return req
}

// parkedFetch reads orders/p from offset 0 with a 10 s maxWait; the partition
// is empty, so the host parks it.
func parkedFetch(p int32) *kmsg.FetchRequest {
	req := kmsg.NewPtrFetchRequest()
	req.ReplicaID = -1
	req.MaxWaitMillis = 10000
	req.MinBytes = 1
	req.MaxBytes = 1 << 20
	rt := kmsg.NewFetchRequestTopic()
	rt.Topic = "orders"
	rt.TopicID = ordersID()
	rp := kmsg.NewFetchRequestTopicPartition()
	rp.Partition = p
	rp.PartitionMaxBytes = 1 << 20
	rt.Partitions = append(rt.Partitions, rp)
	req.Topics = append(req.Topics, rt)
	return req
}

// R18 / Review Focus 4: a partition whose offsets have gaps (as after
// compaction) is consumed without error, offsets intact, and consumption goes
// on past the gap at the high watermark.
func TestFetchWithOffsetGaps(t *testing.T) {
	e := start(t)
	e.host.AddTopic("gappy", 1)
	offsets := []int64{0, 1, 3, 4, 7}
	var seed []fakehost.Record
	for _, o := range offsets {
		seed = append(seed, fakehost.Record{Offset: o, Timestamp: 1200 * o, Key: []byte(fmt.Sprintf("k%d", o)), Value: []byte(fmt.Sprintf("v%d", o))})
	}
	e.host.Seed("gappy", 0, seed, 8)

	prod := e.client(kgo.DefaultProduceTopic("gappy"))
	recs := e.consume("gappy", []int32{0}, len(offsets))
	for i, r := range recs[:len(offsets)] {
		o := offsets[i]
		if r.Offset != o || string(r.Key) != fmt.Sprintf("k%d", o) || string(r.Value) != fmt.Sprintf("v%d", o) {
			t.Fatalf("record %d: offset %d %q=%q, want offset %d", i, r.Offset, r.Key, r.Value, o)
		}
		if r.Timestamp.UnixMilli() != 1200*o {
			t.Fatalf("record %d: timestamp %d, want %d", i, r.Timestamp.UnixMilli(), 1200*o)
		}
	}
	if len(recs) != len(offsets) {
		t.Fatalf("consumed %d records, want %d", len(recs), len(offsets))
	}
	if r := produce(t, prod, 0, "k8", "v8"); r.Offset != 8 {
		t.Fatalf("produce after the gap at offset %d, want 8", r.Offset)
	}
	recs = e.consume("gappy", []int32{0}, len(offsets)+1)
	if last := recs[len(recs)-1]; len(recs) != len(offsets)+1 || last.Offset != 8 || string(last.Value) != "v8" {
		t.Fatalf("second read ended at offset %d %q after %d records, want offset 8 after %d", last.Offset, last.Value, len(recs), len(offsets)+1)
	}
}

// R19: a partition whose log ends before its high watermark (offsets 0..2,
// HW 5: a tail gap, as after compaction). kgo consumes 0..2, then moves its
// fetch position to 5 instead of asking for 3 forever, and the next record,
// which lands at 5, reaches the same consumer.
func TestFetchTailGap(t *testing.T) {
	e := start(t)
	e.host.AddTopic("tail", 1)
	var seed []fakehost.Record
	for o := int64(0); o < 3; o++ {
		seed = append(seed, fakehost.Record{Offset: o, Timestamp: 1200 * o, Value: []byte(fmt.Sprintf("v%d", o))})
	}
	e.host.Seed("tail", 0, seed, 5)

	cl := e.client(kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{"tail": {0: kgo.NewOffset().AtStart()}}))
	poll := func(want int64) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		for {
			fs := cl.PollFetches(ctx)
			if ctx.Err() != nil {
				t.Fatalf("offset %d not consumed before the deadline", want)
			}
			for _, fe := range fs.Errors() {
				t.Fatalf("fetch error %s/%d: %v", fe.Topic, fe.Partition, fe.Err)
			}
			for _, r := range fs.Records() {
				if string(r.Value) != fmt.Sprintf("v%d", r.Offset) {
					t.Fatalf("offset %d: value %q", r.Offset, r.Value)
				}
				if r.Offset == want {
					return
				}
			}
		}
	}
	poll(2)
	waitFor(t, "the consumer to fetch from offset 5 (past the tail gap)", func() bool {
		return e.host.LastFetchOffset("tail", 0) == 5
	})

	prod := e.client(kgo.DefaultProduceTopic("tail"))
	if r := produce(t, prod, 0, "k5", "v5"); r.Offset != 5 {
		t.Fatalf("produce after the tail gap at offset %d, want 5", r.Offset)
	}
	poll(5)
}

// M1: kgo's default compression is [snappy, none] and it sends the snappy
// batch whenever that is smaller; the bridge decompresses it and the host
// stores the plain records.
func TestDefaultCompressionProduceAndConsume(t *testing.T) {
	e := start(t)
	cl := e.client(kgo.ProducerBatchCompression(kgo.SnappyCompression()))
	value := strings.Repeat("a", 4096)
	produce(t, cl, 0, "k", value)
	recs := e.host.Records("orders", 0)
	if len(recs) != 1 || string(recs[0].Value) != value {
		t.Fatalf("host holds %d records, want the one decompressed record", len(recs))
	}
	got := e.consume("orders", []int32{0}, 1)
	if string(got[0].Value) != value {
		t.Fatalf("consumed %d bytes, want %d", len(got[0].Value), len(value))
	}
}

// ---------- M1: groups, idempotence and admin with kgo defaults ----------

// defaultsClient builds a kgo client that keeps kgo's producer defaults
// (idempotent writes, acks=all, snappy compression); only seeds, metadata age,
// dial timeout and retry backoff are tuned so tests stay fast.
func (e *env) defaultsClient(opts ...kgo.Opt) *kgo.Client {
	e.t.Helper()
	base := []kgo.Opt{
		kgo.SeedBrokers(e.addr(1), e.addr(3)),
		kgo.MetadataMinAge(50 * time.Millisecond),
		kgo.DialTimeout(time.Second),
		kgo.RetryBackoffFn(func(int) time.Duration { return 50 * time.Millisecond }),
	}
	cl, err := kgo.NewClient(append(base, opts...)...)
	if err != nil {
		e.t.Fatal(err)
	}
	e.t.Cleanup(cl.Close)
	return cl
}

// groupClient is a kgo group consumer of topic in group g1. Commits are
// explicit (CommitUncommittedOffsets) so the test decides when they happen.
func (e *env) groupClient(clientID, topic string) *kgo.Client {
	return e.defaultsClient(
		kgo.ClientID(clientID),
		kgo.ConsumerGroup("g1"),
		kgo.ConsumeTopics(topic),
		kgo.DisableAutoCommit(),
		kgo.SessionTimeout(6*time.Second),
		kgo.HeartbeatInterval(500*time.Millisecond),
		kgo.RebalanceTimeout(5*time.Second),
		kgo.FetchMaxWait(200*time.Millisecond),
	)
}

// pollN polls cl until it has at least n records, failing on any fetch error.
func pollN(t *testing.T, cl *kgo.Client, n int) []*kgo.Record {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var got []*kgo.Record
	for len(got) < n {
		fs := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("polled %d of %d records before the deadline", len(got), n)
		}
		for _, fe := range fs.Errors() {
			t.Fatalf("fetch error %s/%d: %v", fe.Topic, fe.Partition, fe.Err)
		}
		got = append(got, fs.Records()...)
	}
	return got
}

func ctx15(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// A topic created with kadm, 20 records from an idempotent snappy producer,
// a group consumer that reads and commits them all, and a second consumer of
// the same group that resumes after the commits: it reads only the one record
// produced after the first consumer left, and never fetches below a committed
// offset.
func TestGroupConsumeCommitResume(t *testing.T) {
	e := start(t)
	ctx := ctx15(t)
	adm := kadm.NewClient(e.defaultsClient())
	ct, err := adm.CreateTopic(ctx, 3, -1, nil, "events")
	if err != nil || ct.Err != nil {
		t.Fatalf("create topic: %v %v", err, ct.Err)
	}
	if ct.NumPartitions != 3 || ct.ReplicationFactor != 3 || ct.ID == (kadm.TopicID{}) {
		t.Fatalf("create topic answered %+v, want 3 partitions, RF 3 and an id", ct)
	}

	prod := e.defaultsClient(kgo.DefaultProduceTopic("events"))
	var recs []*kgo.Record
	for i := 0; i < 20; i++ {
		recs = append(recs, &kgo.Record{Key: []byte(fmt.Sprintf("k%d", i)), Value: []byte(fmt.Sprintf("v%d", i))})
	}
	if err := prod.ProduceSync(ctx, recs...).FirstErr(); err != nil {
		t.Fatalf("produce: %v", err)
	}
	if e.host.Seen("initProducerId") == 0 || e.host.IdempotentBatches() == 0 {
		t.Fatalf("producer was not idempotent: initProducerId %d, idempotent batches %d",
			e.host.Seen("initProducerId"), e.host.IdempotentBatches())
	}

	c1 := e.groupClient("first", "events")
	want := map[string]bool{}
	for i := 0; i < 20; i++ {
		want[fmt.Sprintf("v%d", i)] = true
	}
	for _, r := range pollN(t, c1, 20) {
		if !want[string(r.Value)] {
			t.Fatalf("unexpected or repeated record %s at %d/%d", r.Value, r.Partition, r.Offset)
		}
		delete(want, string(r.Value))
	}
	if err := c1.CommitUncommittedOffsets(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	for _, api := range []string{"findCoordinator", "joinGroup", "syncGroup", "offsetFetch", "offsetCommit"} {
		if e.host.Seen(api) == 0 {
			t.Fatalf("the group consumer sent no %s", api)
		}
	}
	committed, err := adm.FetchOffsets(ctx, "g1")
	if err != nil || committed.Error() != nil {
		t.Fatalf("fetch offsets: %v %v", err, committed.Error())
	}
	var total int64
	committed.Each(func(o kadm.OffsetResponse) { total += o.At })
	if total != 20 {
		t.Fatalf("committed offsets sum to %d, want 20: %v", total, committed)
	}
	c1.Close() // leaves the group

	produce(t, prod, -1, "k20", "v20")
	c2 := e.groupClient("second", "events")
	got := pollN(t, c2, 1)
	if len(got) != 1 || string(got[0].Value) != "v20" {
		t.Fatalf("second consumer read %d records (first %q), want only v20", len(got), got[0].Value)
	}
	committed.Each(func(o kadm.OffsetResponse) {
		if low := e.host.LowestFetchOffset("second", o.Topic, o.Partition); low >= 0 && low < o.At {
			t.Fatalf("second consumer fetched %s/%d from %d, below the committed %d", o.Topic, o.Partition, low, o.At)
		}
	})
}

// kgo opts in to auto creation (AllowAutoTopicCreation sets the Metadata
// flag); the host creates the topic with one partition and the produce lands.
func TestAutoTopicCreationOnProduce(t *testing.T) {
	e := start(t)
	cl := e.defaultsClient(kgo.AllowAutoTopicCreation(), kgo.DefaultProduceTopic("autocreated"))
	r := &kgo.Record{Value: []byte("hello")}
	if err := cl.ProduceSync(ctx15(t), r).FirstErr(); err != nil {
		t.Fatalf("produce to a missing topic: %v", err)
	}
	if r.Partition != 0 || r.Offset != 0 {
		t.Fatalf("record at %d/%d, want 0/0", r.Partition, r.Offset)
	}
	if n := e.host.Partitions("autocreated"); n != 1 {
		t.Fatalf("auto-created topic has %d partitions, want 1", n)
	}
	if recs := e.host.Records("autocreated", 0); len(recs) != 1 || string(recs[0].Value) != "hello" {
		t.Fatalf("host holds %d records, want the one produced", len(recs))
	}
}

// Topic and broker configs and the cluster description come from the host.
func TestDescribeConfigsAndCluster(t *testing.T) {
	e := start(t)
	ctx := ctx15(t)
	cl := e.defaultsClient()
	adm := kadm.NewClient(cl)
	compact := "compact"
	if ct, err := adm.CreateTopic(ctx, 1, 2, map[string]*string{"cleanup.policy": &compact}, "compacted"); err != nil || ct.Err != nil {
		t.Fatalf("create topic: %v %v", err, ct.Err)
	}

	rcs, err := adm.DescribeTopicConfigs(ctx, "orders", "compacted", "missing")
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]kadm.ResourceConfig{}
	for _, rc := range rcs {
		byName[rc.Name] = rc
	}
	cfg := func(topic, key string) kadm.Config {
		t.Helper()
		rc := byName[topic]
		if rc.Err != nil {
			t.Fatalf("describe %s: %v", topic, rc.Err)
		}
		for _, c := range rc.Configs {
			if c.Key == key {
				return c
			}
		}
		t.Fatalf("%s has no %s in %+v", topic, key, rc.Configs)
		return kadm.Config{}
	}
	if c := cfg("orders", "cleanup.policy"); c.MaybeValue() != "delete" || c.Source != kmsg.ConfigSourceDefaultConfig {
		t.Fatalf("orders cleanup.policy = %q source %v, want delete DEFAULT_CONFIG", c.MaybeValue(), c.Source)
	}
	if c := cfg("orders", "retention.ms"); c.MaybeValue() != "604800000" {
		t.Fatalf("orders retention.ms = %q, want 604800000", c.MaybeValue())
	}
	if c := cfg("compacted", "cleanup.policy"); c.MaybeValue() != "compact" || c.Source != kmsg.ConfigSourceDynamicTopicConfig {
		t.Fatalf("compacted cleanup.policy = %q source %v, want compact DYNAMIC_TOPIC_CONFIG", c.MaybeValue(), c.Source)
	}
	if err := byName["missing"].Err; !errors.Is(err, kerr.UnknownTopicOrPartition) {
		t.Fatalf("missing topic: %v, want UNKNOWN_TOPIC_OR_PARTITION", err)
	}

	brs, err := adm.DescribeBrokerConfigs(ctx, 2)
	if err != nil || len(brs) != 1 || brs[0].Err != nil {
		t.Fatalf("describe broker 2: %v %+v", err, brs)
	}
	bc := map[string]string{}
	for _, c := range brs[0].Configs {
		bc[c.Key] = c.MaybeValue()
	}
	if bc["broker.rack"] != "rack-b" || bc["default.replication.factor"] != "3" || bc["min.insync.replicas"] != "1" {
		t.Fatalf("broker 2 configs %v", bc)
	}

	// kadm v1.20.0 has no DescribeCluster helper; the raw request is the API.
	dc, err := kmsg.NewPtrDescribeClusterRequest().RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	if dc.ErrorCode != 0 || dc.ClusterID != "monedula-sim" || dc.ControllerID != 1 || len(dc.Brokers) != 3 {
		t.Fatalf("describe cluster: error %d id %q controller %d, %d brokers", dc.ErrorCode, dc.ClusterID, dc.ControllerID, len(dc.Brokers))
	}
	for i, b := range dc.Brokers {
		wantRack := "rack-" + string(rune('a'+i))
		if b.NodeID != int32(i+1) || b.Host != "127.0.0.1" || b.Port != int32(e.base+i) || b.Rack == nil || *b.Rack != wantRack {
			t.Fatalf("broker %d: %+v, want node %d port %d rack %s", i, b, i+1, e.base+i, wantRack)
		}
	}
}

// consumeIsolated reads topic from the start with the given isolation level
// until no record arrives for a second, and returns the values read.
func (e *env) consumeIsolated(topic string, iso kgo.IsolationLevel) []string {
	e.t.Helper()
	cl := e.defaultsClient(
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchIsolationLevel(iso),
		kgo.FetchMaxWait(200*time.Millisecond),
	)
	var got []string
	for {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		fs := cl.PollFetches(ctx)
		cancel()
		for _, fe := range fs.Errors() {
			if !errors.Is(fe.Err, context.DeadlineExceeded) {
				e.t.Fatalf("fetch error %s/%d: %v", fe.Topic, fe.Partition, fe.Err)
			}
		}
		if fs.NumRecords() == 0 {
			return got
		}
		for _, r := range fs.Records() {
			got = append(got, string(r.Value))
		}
	}
}

// Protocol v4: a franz-go transactional producer commits a transaction over
// two topics and aborts another; a read_committed consumer reads only the
// committed records, a read_uncommitted one reads both. A second producer
// with the same transactional id fences the first and aborts its open
// transaction. The transaction APIs, FindCoordinator key type 1 and the
// transactional bit all go through the bridge to the (fake) host.
func TestTransactionsCommitAbortFence(t *testing.T) {
	e := start(t)
	ctx := ctx15(t)
	adm := kadm.NewClient(e.defaultsClient())
	if ct, err := adm.CreateTopic(ctx, 1, -1, nil, "events"); err != nil || ct.Err != nil {
		t.Fatalf("create topic: %v %v", err, ct.Err)
	}
	newTxnClient := func() *kgo.Client {
		return e.defaultsClient(kgo.TransactionalID("tx-1"), kgo.DefaultProduceTopic("events"), kgo.TransactionTimeout(10*time.Second))
	}
	txnWrite := func(cl *kgo.Client, commit kgo.TransactionEndTry, values ...string) {
		t.Helper()
		if err := cl.BeginTransaction(); err != nil {
			t.Fatalf("begin: %v", err)
		}
		for i, v := range values {
			r := &kgo.Record{Value: []byte(v)}
			if i%2 == 1 {
				r.Topic, r.Partition = "orders", 0
			}
			if err := cl.ProduceSync(ctx, r).FirstErr(); err != nil {
				t.Fatalf("produce %s: %v", v, err)
			}
		}
		if err := cl.EndTransaction(ctx, commit); err != nil {
			t.Fatalf("end %v: %v", commit, err)
		}
	}

	p1 := newTxnClient()
	txnWrite(p1, kgo.TryCommit, "c1", "c2", "c3")
	txnWrite(p1, kgo.TryAbort, "a1", "a2")
	txnWrite(p1, kgo.TryCommit, "c4")
	for _, api := range []string{"initProducerId", "addPartitionsToTxn", "endTxn"} {
		if e.host.Seen(api) == 0 {
			t.Fatalf("the transactional producer sent no %s", api)
		}
	}

	if got := e.consumeIsolated("events", kgo.ReadCommitted()); strings.Join(got, ",") != "c1,c3,c4" {
		t.Fatalf("read_committed events = %v, want c1,c3,c4", got)
	}
	if got := e.consumeIsolated("events", kgo.ReadUncommitted()); strings.Join(got, ",") != "c1,c3,a1,c4" {
		t.Fatalf("read_uncommitted events = %v, want c1,c3,a1,c4", got)
	}

	// An open transaction holds read_committed back at its first record.
	if err := p1.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	if err := p1.ProduceSync(ctx, &kgo.Record{Value: []byte("open")}).FirstErr(); err != nil {
		t.Fatalf("produce open: %v", err)
	}
	if lso := e.host.LastStable("events", 0); lso != 4 {
		t.Fatalf("LSO with an open transaction = %d, want 4", lso)
	}
	if got := e.consumeIsolated("events", kgo.ReadCommitted()); strings.Join(got, ",") != "c1,c3,c4" {
		t.Fatalf("read_committed with an open transaction = %v", got)
	}
	ends, err := adm.ListEndOffsets(ctx, "events")
	if err != nil {
		t.Fatal(err)
	}
	if o, _ := ends.Lookup("events", 0); o.Offset != 5 {
		t.Fatalf("read_uncommitted latest = %d, want 5", o.Offset)
	}

	// A new producer with the same id fences the first; its open
	// transaction is aborted.
	p2 := newTxnClient()
	txnWrite(p2, kgo.TryCommit, "c5")
	if _, epoch, ongoing, _ := e.host.TxnState("tx-1"); epoch < 1 || ongoing {
		t.Fatalf("after the second producer: epoch %d, ongoing %v", epoch, ongoing)
	}
	if err := p1.EndTransaction(ctx, kgo.TryCommit); err == nil {
		t.Fatal("the fenced producer committed")
	}
	if got := e.consumeIsolated("events", kgo.ReadCommitted()); strings.Join(got, ",") != "c1,c3,c4,c5" {
		t.Fatalf("read_committed after the fence = %v, want c1,c3,c4,c5", got)
	}
}

// Protocol v4: DescribeTransactions and ListTransactions show the (fake)
// host's transaction coordinator, as kafka-transactions.sh describe and list
// do: an open transaction is Ongoing with its partitions and start time,
// listed once across the brokers (each lists the ids it coordinates) and
// filtered by state and pattern; a commit leaves it CompleteCommit.
func TestDescribeAndListTransactions(t *testing.T) {
	e := start(t)
	ctx := ctx15(t)
	adm := kadm.NewClient(e.defaultsClient())
	if ct, err := adm.CreateTopic(ctx, 2, -1, nil, "events"); err != nil || ct.Err != nil {
		t.Fatalf("create topic: %v %v", err, ct.Err)
	}
	p := e.defaultsClient(kgo.TransactionalID("tx-list"), kgo.DefaultProduceTopic("events"), kgo.TransactionTimeout(10*time.Second))
	if err := p.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	before := time.Now().UnixMilli()
	if err := p.ProduceSync(ctx, &kgo.Record{Value: []byte("open"), Partition: 1}, &kgo.Record{Value: []byte("open")}).FirstErr(); err != nil {
		t.Fatalf("produce: %v", err)
	}

	described, err := adm.DescribeTransactions(ctx, "tx-list", "nobody")
	if err != nil {
		t.Fatalf("describe: %v", err)
	}
	d := described["tx-list"]
	pid, epoch, _, _ := e.host.TxnState("tx-list")
	if d.Err != nil || d.State != "Ongoing" || d.ProducerID != pid || d.ProducerEpoch != epoch || d.TimeoutMillis != 10000 ||
		d.StartTimestamp <= 0 || d.StartTimestamp > before+1000 || len(d.Topics["events"]) == 0 {
		t.Fatalf("described %+v", d)
	}
	if nb := described["nobody"]; nb.Err == nil {
		t.Fatalf("an unknown transactional id was described: %+v", nb)
	}

	listed, err := adm.ListTransactions(ctx, nil, nil)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(listed) != 1 || listed["tx-list"].State != "Ongoing" || listed["tx-list"].ProducerID != pid || listed["tx-list"].Coordinator != d.Coordinator {
		t.Fatalf("listed %+v (described coordinator %d)", listed, d.Coordinator)
	}
	if l, err := adm.ListTransactions(ctx, nil, []string{"CompleteCommit"}); err != nil || len(l) != 0 {
		t.Fatalf("list CompleteCommit: %v %+v", err, l)
	}
	if l, err := adm.ListTransactionsByTxPattern(ctx, nil, nil, "tx-l.*"); err != nil || len(l) != 1 {
		t.Fatalf("list by pattern: %v %+v", err, l)
	}
	if l, err := adm.ListTransactionsByTxPattern(ctx, nil, nil, "tx"); err != nil || len(l) != 0 {
		t.Fatalf("a pattern matches the whole id: %v %+v", err, l)
	}

	if err := p.EndTransaction(ctx, kgo.TryCommit); err != nil {
		t.Fatal(err)
	}
	described, err = adm.DescribeTransactions(ctx, "tx-list")
	if err != nil {
		t.Fatal(err)
	}
	if d := described["tx-list"]; d.State != "CompleteCommit" || len(d.Topics) != 0 {
		t.Fatalf("after the commit %+v", d)
	}
}

// Protocol v4: DescribeProducers and WriteTxnMarkers, as kafka-transactions.sh
// find-hanging and abort use them. An open transaction shows its producer and
// start offset on the partition; an admin's abort marker on the leader ends it
// behind the coordinator (an older epoch is 47), so read_committed reads past
// its records; the producer's own transaction goes on and commits.
func TestDescribeProducersAndAbortMarker(t *testing.T) {
	e := start(t)
	ctx := ctx15(t)
	adm := kadm.NewClient(e.defaultsClient())
	if ct, err := adm.CreateTopic(ctx, 1, -1, nil, "events"); err != nil || ct.Err != nil {
		t.Fatalf("create topic: %v %v", err, ct.Err)
	}
	p := e.defaultsClient(kgo.TransactionalID("tx-hang"), kgo.DefaultProduceTopic("events"), kgo.TransactionTimeout(10*time.Second))
	if err := p.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	if err := p.ProduceSync(ctx, &kgo.Record{Value: []byte("a1")}, &kgo.Record{Value: []byte("a2")}).FirstErr(); err != nil {
		t.Fatalf("produce: %v", err)
	}
	pid, epoch, _, _ := e.host.TxnState("tx-hang")

	described, err := adm.DescribeProducers(ctx, kadm.TopicsSet{"events": {0: {}}})
	if err != nil {
		t.Fatalf("describe producers: %v", err)
	}
	dp, ok := described["events"].Partitions[0].ActiveProducers[pid]
	if !ok || dp.ProducerEpoch != epoch || dp.CurrentTxnStartOffset != 0 || dp.LastSequence != 1 {
		t.Fatalf("described producers %+v", described["events"].Partitions[0])
	}
	if lso := e.host.LastStable("events", 0); lso != 0 {
		t.Fatalf("LSO with the open transaction = %d, want 0", lso)
	}

	meta, err := adm.Metadata(ctx, "events")
	if err != nil {
		t.Fatal(err)
	}
	leader := meta.Topics["events"].Partitions[0].Leader
	marker := func(epoch int16) int16 {
		t.Helper()
		req := kmsg.NewPtrWriteTxnMarkersRequest()
		m := kmsg.NewWriteTxnMarkersRequestMarker()
		m.ProducerID, m.ProducerEpoch, m.Committed = pid, epoch, false
		mt := kmsg.NewWriteTxnMarkersRequestMarkerTopic()
		mt.Topic, mt.Partitions = "events", []int32{0}
		m.Topics = append(m.Topics, mt)
		req.Markers = append(req.Markers, m)
		kr, err := req.RequestWith(ctx, p.Broker(int(leader)))
		if err != nil {
			t.Fatalf("writeTxnMarkers: %v", err)
		}
		if kr.Version != 2 || len(kr.Markers) != 1 || kr.Markers[0].ProducerID != pid {
			t.Fatalf("writeTxnMarkers response %+v", kr)
		}
		return kr.Markers[0].Topics[0].Partitions[0].ErrorCode
	}
	if code := marker(epoch - 1); code != 47 {
		t.Fatalf("an older epoch's marker = %d, want 47", code)
	}
	if code := marker(epoch); code != 0 {
		t.Fatalf("abort marker = %d", code)
	}
	if lso := e.host.LastStable("events", 0); lso != 2 {
		t.Fatalf("LSO after the abort marker = %d, want 2", lso)
	}
	if got := e.consumeIsolated("events", kgo.ReadCommitted()); len(got) != 0 {
		t.Fatalf("read_committed after the abort marker = %v", got)
	}
	described, err = adm.DescribeProducers(ctx, kadm.TopicsSet{"events": {0: {}}})
	if err != nil {
		t.Fatal(err)
	}
	if dp := described["events"].Partitions[0].ActiveProducers[pid]; dp.CurrentTxnStartOffset != -1 {
		t.Fatalf("after the abort marker %+v", dp)
	}

	// The coordinator still holds the transaction: it goes on and commits.
	if err := p.ProduceSync(ctx, &kgo.Record{Value: []byte("b1")}).FirstErr(); err != nil {
		t.Fatalf("produce after the marker: %v", err)
	}
	if err := p.EndTransaction(ctx, kgo.TryCommit); err != nil {
		t.Fatalf("commit after the marker: %v", err)
	}
	if got := e.consumeIsolated("events", kgo.ReadCommitted()); strings.Join(got, ",") != "b1" {
		t.Fatalf("read_committed after the commit = %v, want b1", got)
	}
}

// ---------- KIP-848 (protocol v4) ----------

// group848Client is a kgo consumer of topic in group g848 that opts in to the
// KIP-848 protocol (the broker advertises ConsumerGroupHeartbeat v1).
func (e *env) group848Client(clientID, topic string) *kgo.Client {
	return e.defaultsClient(
		kgo.ClientID(clientID),
		kgo.ConsumerGroup("g848"),
		kgo.ConsumeTopics(topic),
		kgo.ServerSideBalancer(),
		kgo.DisableAutoCommit(),
		kgo.FetchMaxWait(200*time.Millisecond),
	)
}

// A franz-go consumer with ServerSideBalancer joins with
// ConsumerGroupHeartbeat (never JoinGroup), reads every record of its
// assigned partitions and commits with its member epoch; the committed
// offsets read back.
func TestConsumerGroupProtocolConsumeCommit(t *testing.T) {
	e := start(t)
	ctx := ctx15(t)
	prod := e.client()
	for p := int32(0); p < 3; p++ {
		produce(t, prod, p, fmt.Sprintf("k%d", p), fmt.Sprintf("v%d", p))
	}
	c := e.group848Client("kip848", "orders")
	got := pollN(t, c, 3)
	if len(got) != 3 {
		t.Fatalf("read %d records, want 3", len(got))
	}
	if err := c.CommitUncommittedOffsets(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if e.host.Seen("consumerGroupHeartbeat") == 0 || e.host.Seen("joinGroup") != 0 || e.host.Seen("syncGroup") != 0 {
		t.Fatalf("heartbeats %d, joins %d, syncs %d: want the consumer protocol only",
			e.host.Seen("consumerGroupHeartbeat"), e.host.Seen("joinGroup"), e.host.Seen("syncGroup"))
	}
	committed, err := kadm.NewClient(e.defaultsClient()).FetchOffsets(ctx, "g848")
	if err != nil || committed.Error() != nil {
		t.Fatalf("fetch offsets: %v %v", err, committed.Error())
	}
	var total int64
	committed.Each(func(o kadm.OffsetResponse) { total += o.At })
	if total != 3 {
		t.Fatalf("committed offsets sum to %d, want 3: %v", total, committed)
	}
}

// A setup without KIP-848 answers the first heartbeat 35: franz-go falls back
// to the classic protocol and still consumes.
func TestConsumerGroupProtocolRefusedFallsBackToClassic(t *testing.T) {
	e := start(t)
	e.host.SetConsumerProtocol(false)
	produce(t, e.client(), 1, "k", "v")
	c := e.group848Client("fallback", "orders")
	if got := pollN(t, c, 1); string(got[0].Value) != "v" {
		t.Fatalf("read %q", got[0].Value)
	}
	if e.host.Seen("consumerGroupHeartbeat") == 0 || e.host.Seen("joinGroup") == 0 {
		t.Fatalf("heartbeats %d, joins %d: want a refused heartbeat, then a classic join",
			e.host.Seen("consumerGroupHeartbeat"), e.host.Seen("joinGroup"))
	}
}

// A commit with a stale member epoch is refused 113 by the host and reaches
// the client as STALE_MEMBER_EPOCH.
func TestOffsetCommitStaleMemberEpoch(t *testing.T) {
	e := start(t)
	ctx := ctx15(t)
	produce(t, e.client(), 0, "k", "v")
	c := e.group848Client("stale", "orders")
	pollN(t, c, 1)
	if err := c.CommitUncommittedOffsets(ctx); err != nil {
		t.Fatalf("commit at the current epoch: %v", err)
	}
	// The member's id and epoch, then a raw OffsetCommit at an older epoch.
	memberID, epoch := c.GroupMetadata()
	req := kmsg.NewPtrOffsetCommitRequest()
	req.Version = 9
	req.Group, req.MemberID, req.Generation = "g848", memberID, epoch-1
	rt := kmsg.NewOffsetCommitRequestTopic()
	rt.Topic = "orders" // v9; kgo may send v10, which names it by id
	id, _ := hex.DecodeString(strings.ReplaceAll(fakehost.TopicID("orders"), "-", ""))
	copy(rt.TopicID[:], id)
	rp := kmsg.NewOffsetCommitRequestTopicPartition()
	rp.Partition, rp.Offset = 0, 1
	rt.Partitions = []kmsg.OffsetCommitRequestTopicPartition{rp}
	req.Topics = []kmsg.OffsetCommitRequestTopic{rt}
	resp, err := req.RequestWith(ctx, e.defaultsClient())
	if err != nil {
		t.Fatal(err)
	}
	if code := resp.Topics[0].Partitions[0].ErrorCode; code != kerr.StaleMemberEpoch.Code {
		t.Fatalf("stale commit answered %d, want %d", code, kerr.StaleMemberEpoch.Code)
	}
}

// ---------- Apache Iggy's Kafka gateway: a served API table ----------

// gwClient builds a kgo client against the gateway's one listener with kgo's
// producer defaults (idempotent writes: the gateway hands out producer ids).
func (e *env) gwClient(opts ...kgo.Opt) *kgo.Client {
	e.t.Helper()
	base := []kgo.Opt{
		kgo.SeedBrokers(e.addr(1)),
		kgo.MetadataMinAge(50 * time.Millisecond),
		kgo.FetchMaxWait(200 * time.Millisecond),
		kgo.DialTimeout(time.Second),
		kgo.RetryBackoffFn(func(int) time.Duration { return 50 * time.Millisecond }),
	}
	cl, err := kgo.NewClient(append(base, opts...)...)
	if err != nil {
		e.t.Fatal(err)
	}
	e.t.Cleanup(cl.Close)
	return cl
}

// gwGroupClient is a group consumer of orders with explicit commits.
func (e *env) gwGroupClient(clientID, group string, opts ...kgo.Opt) *kgo.Client {
	return e.gwClient(append([]kgo.Opt{
		kgo.ClientID(clientID),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics("orders"),
		kgo.DisableAutoCommit(),
		kgo.SessionTimeout(6 * time.Second),
		kgo.HeartbeatInterval(500 * time.Millisecond),
		kgo.RebalanceTimeout(5 * time.Second),
	}, opts...)...)
}

// The gateway's table reaches franz-go (24 keys, Produce advertised from v0,
// no ConsumerGroupHeartbeat, no transactions, no features), and records
// produced by an idempotent producer are consumed back from every partition.
func TestGatewayProduceAndConsume(t *testing.T) {
	e := startGateway(t)
	ctx := ctx15(t)
	if !e.host.APITables() {
		t.Fatal("the welcome did not say apiTables")
	}
	vs, err := kadm.NewClient(e.gwClient()).ApiVersions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sorted := vs.Sorted()
	if len(sorted) != 1 || sorted[0].NodeID != 1 || sorted[0].Err != nil {
		t.Fatalf("api versions %+v", sorted)
	}
	v := sorted[0]
	if n := len(v.Raw().ApiKeys); n != 24 {
		t.Fatalf("%d keys, want the gateway's 24", n)
	}
	if lo, hi, ok := v.KeyVersions(0); !ok || lo != 0 || hi != 9 {
		t.Fatalf("Produce %d-%d %v, want 0-9", lo, hi, ok)
	}
	for _, k := range []int16{21, 24, 26, 29, 68} {
		if _, _, ok := v.KeyVersions(k); ok {
			t.Fatalf("key %d advertised", k)
		}
	}
	if len(v.Raw().FinalizedFeatures) != 0 {
		t.Fatalf("features %+v", v.Raw().FinalizedFeatures)
	}

	prod := e.gwClient(kgo.DefaultProduceTopic("orders"), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	want := map[string]bool{}
	for i := 0; i < 9; i++ {
		produce(t, prod, int32(i%3), fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i))
		want[fmt.Sprintf("v%d", i)] = true
	}
	if e.host.IdempotentBatches() == 0 {
		t.Fatal("the producer was not idempotent")
	}
	offs := map[int32]kgo.Offset{0: kgo.NewOffset().AtStart(), 1: kgo.NewOffset().AtStart(), 2: kgo.NewOffset().AtStart()}
	cons := e.gwClient(kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{"orders": offs}))
	for _, r := range pollN(t, cons, 9) {
		if !want[string(r.Value)] {
			t.Fatalf("unexpected or repeated record %s", r.Value)
		}
		delete(want, string(r.Value))
	}
}

// A group consumer commits what it read; a second consumer of the group
// resumes after the commits and reads only the record produced since.
func TestGatewayGroupCommitResume(t *testing.T) {
	e := startGateway(t)
	ctx := ctx15(t)
	prod := e.gwClient(kgo.DefaultProduceTopic("orders"))
	for i := 0; i < 6; i++ {
		produce(t, prod, -1, fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i))
	}
	c1 := e.gwGroupClient("first", "g1")
	if got := pollN(t, c1, 6); len(got) != 6 {
		t.Fatalf("read %d records, want 6", len(got))
	}
	if err := c1.CommitUncommittedOffsets(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	c1.Close()
	produce(t, prod, -1, "k6", "v6")
	got := pollN(t, e.gwGroupClient("second", "g1"), 1)
	if len(got) != 1 || string(got[0].Value) != "v6" {
		t.Fatalf("the second consumer read %d records (first %q), want only v6", len(got), got[0].Value)
	}
}

// OffsetDelete (key 47, relayed because the served table lists it) through
// kadm: refused with 86 while a member of the group subscribes to the topic,
// then the committed offset goes once the group is empty.
func TestGatewayDeleteOffsets(t *testing.T) {
	e := startGateway(t)
	ctx := ctx15(t)
	prod := e.gwClient(kgo.DefaultProduceTopic("orders"), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	produce(t, prod, 0, "k", "v")
	c := e.gwGroupClient("del", "gd")
	pollN(t, c, 1)
	if err := c.CommitUncommittedOffsets(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	adm := kadm.NewClient(e.gwClient())
	set := kadm.TopicsSet{"orders": {0: struct{}{}}}
	res, err := adm.DeleteOffsets(ctx, "gd", set)
	if err != nil {
		t.Fatal(err)
	}
	if perr, ok := res.Lookup("orders", 0); !ok || !errors.Is(perr, kerr.GroupSubscribedToTopic) {
		t.Fatalf("with a subscribed member: %v %v, want GROUP_SUBSCRIBED_TO_TOPIC", perr, ok)
	}
	c.Close()
	res, err = adm.DeleteOffsets(ctx, "gd", set)
	if err != nil || res.Error() != nil {
		t.Fatalf("delete: %v %v", err, res.Error())
	}
	if e.host.Seen("offsetDelete") != 2 {
		t.Fatalf("host saw %d offsetDelete requests, want 2", e.host.Seen("offsetDelete"))
	}
	committed, err := adm.FetchOffsets(ctx, "gd")
	if err != nil || committed.Error() != nil {
		t.Fatalf("fetch offsets: %v %v", err, committed.Error())
	}
	if o, ok := committed.Lookup("orders", 0); ok && o.At >= 0 {
		t.Fatalf("orders/0 still committed at %d", o.At)
	}
}

// DeleteRecords (key 21) is not in the gateway's table: kadm fails before
// sending anything, and no request reaches the host.
func TestGatewayDeleteRecordsNeverSent(t *testing.T) {
	e := startGateway(t)
	ctx := ctx15(t)
	produce(t, e.gwClient(kgo.DefaultProduceTopic("orders"), kgo.RecordPartitioner(kgo.ManualPartitioner())), 0, "k", "v")
	var os kadm.Offsets
	os.Add(kadm.Offset{Topic: "orders", Partition: 0, At: 1})
	res, err := kadm.NewClient(e.gwClient()).DeleteRecords(ctx, os)
	if err == nil {
		err = res.Error()
	}
	if err == nil {
		t.Fatal("DeleteRecords succeeded against the gateway's table")
	}
	// franz-go's errBrokerTooOld (unexported): the key is not advertised,
	// so it refuses to send the request.
	if !strings.Contains(err.Error(), "broker is too old") {
		t.Fatalf("DeleteRecords failed with %v, want franz-go's refusal of an unadvertised key", err)
	}
	if e.host.Seen("deleteRecords") != 0 {
		t.Fatalf("host saw %d deleteRecords requests", e.host.Seen("deleteRecords"))
	}
}

// A transactional franz-go producer fails against the gateway: its first
// step, FindCoordinator with key type 1, is answered 53
// TRANSACTIONAL_ID_AUTHORIZATION_FAILED (the gateway's refusal, fatal for
// franz-go), so it never sends InitProducerId and nothing transactional
// reaches the host.
func TestGatewayTransactionalProducerFails(t *testing.T) {
	e := startGateway(t)
	ctx := ctx15(t)
	cl := e.gwClient(kgo.TransactionalID("tx-gw"), kgo.DefaultProduceTopic("orders"), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	var err error
	if err = cl.BeginTransaction(); err == nil {
		err = cl.ProduceSync(ctx, &kgo.Record{Partition: 0, Value: []byte("v")}).FirstErr()
	}
	if err == nil {
		t.Fatal("a transactional produce succeeded against the gateway's table")
	}
	if !errors.Is(err, kerr.TransactionalIDAuthorizationFailed) || e.host.Seen("findCoordinator") == 0 {
		t.Fatalf("transactional producer failed with %v after %d findCoordinator requests, want 53 from FindCoordinator",
			err, e.host.Seen("findCoordinator"))
	}
	for _, api := range []string{"initProducerId", "produce", "addPartitionsToTxn", "endTxn"} {
		if e.host.Seen(api) != 0 {
			t.Fatalf("host saw %d %s requests", e.host.Seen(api), api)
		}
	}
}

// franz-go with ServerSideBalancer (KIP-848) and key 68 absent from the
// table: it never sends ConsumerGroupHeartbeat and runs the classic protocol
// (kgo's should848 needs the key advertised), consuming as usual.
func TestGatewayServerSideBalancerFallsBackToClassic(t *testing.T) {
	e := startGateway(t)
	produce(t, e.gwClient(kgo.DefaultProduceTopic("orders"), kgo.RecordPartitioner(kgo.ManualPartitioner())), 1, "k", "v")
	c := e.gwGroupClient("ssb", "g848", kgo.ServerSideBalancer())
	if got := pollN(t, c, 1); string(got[0].Value) != "v" {
		t.Fatalf("read %q", got[0].Value)
	}
	if e.host.Seen("consumerGroupHeartbeat") != 0 || e.host.Seen("joinGroup") == 0 || e.host.Seen("syncGroup") == 0 {
		t.Fatalf("heartbeats %d, joins %d, syncs %d: want the classic protocol only",
			e.host.Seen("consumerGroupHeartbeat"), e.host.Seen("joinGroup"), e.host.Seen("syncGroup"))
	}
}
