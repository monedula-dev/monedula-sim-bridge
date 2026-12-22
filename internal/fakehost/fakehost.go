// Package fakehost is a minimal in-memory engine host for tests. It pairs
// with the bridge over its WebSocket and answers every API of
// docs/protocol-v4.md, so it doubles as reference material for the browser
// host.
//
// The model is deliberately tiny: three brokers (nodeId 1-3, racks rack-a to
// rack-c), topic "orders" with three partitions led by 1, 2 and 3, every
// replica in sync, and acks honoured at once (an append moves the high
// watermark straight away). Groups have a single member at a time and
// rebalance at once (fakehost_groups.go), with either protocol
// (fakehost_consumer_group.go). In gateway mode (DialGateway,
// fakehost_gateway.go) it is one node serving Apache Iggy's Kafka gateway
// 0.2.0 API table instead.
package fakehost

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/coder/websocket"
)

// Origin is the Origin header the fake host dials with (Astro dev).
const Origin = "http://localhost:4321"

// Kafka error codes used in answers.
const (
	errNone              = 0
	errOffsetOutOfRange  = 1
	errUnknownTopic      = 3
	errLeaderUnavailable = 5
	errNotLeader         = 6
	errOutOfOrderSeq     = 45
	errInvalidEpoch      = 47
	errInvalidTxnState   = 48
)

// Record is one materialized log entry. Offsets may have gaps.
type Record struct {
	Offset    int64  `json:"offset"`
	Timestamp int64  `json:"timestamp"`
	Key       []byte `json:"key"`   // nil encodes as JSON null
	Value     []byte `json:"value"` // base64 in JSON, as the contract asks

	txnPID  int64 // the transactional producer that wrote it, 0 for none
	aborted bool  // its transaction aborted
}

type partition struct {
	leader      int
	replicas    []int
	leaderEpoch int32
	records     []Record // offset order
	hw          int64    // high watermark = log end, acks are immediate
	logStart    int64
	open        map[int64]int64 // producer id -> first offset of its open transaction
}

type topic struct {
	id      string
	parts   []*partition
	configs map[string]string // modelled configs set at creation
}

// seqKey identifies an idempotent producer's partition.
type seqKey struct {
	pid   int64
	topic string
	part  int32
}

// seqBatch is one accepted idempotent batch.
type seqBatch struct {
	baseSeq    int32
	count      int
	baseOffset int64
}

// seqState holds the last 5 accepted batches of one producer epoch.
type seqState struct {
	epoch   int16
	batches []seqBatch
}

// Host is a paired fake engine host.
type Host struct {
	c        *websocket.Conn
	basePort int
	tables   bool // paired at version 5 with tables
	// lightning: the welcome said lightning (protocol v5, additive)
	lightning bool
	// gateway: one node (nodeId 1) serving the Iggy gateway's table and
	// refusals (fakehost_gateway.go); apiTables: the welcome said apiTables.
	gateway   bool
	apiTables bool
	done      chan struct{}

	mu          sync.Mutex
	alive       map[int]bool // nodeId -> alive
	topics      map[string]*topic
	changed     chan struct{} // closed and replaced on every append
	holdProduce bool
	ticks       int64
	seen        map[string]int   // requests seen per api
	appendedVia map[int]int      // records appended per nodeId
	lastFetch   map[string]int64 // "topic/partition" -> latest fetchOffset asked
	lowFetch    map[string]int64 // "clientId/topic/partition" -> lowest fetchOffset asked
	idemBatches int

	producers  map[int64]int16 // producerId -> current epoch
	nextPID    int64
	seqs       map[seqKey]*seqState
	groups     map[string]*group
	nextMember int
	txns       map[string]*txn // transactional id -> coordinator state
	no848      bool            // consumerGroupHeartbeat answers 35 (SetConsumerProtocol)
	// lightningAnswer answers lightning.query (nil: no answer, as an older host)
	lightningAnswer func(body json.RawMessage) any
}

// Dial connects to the bridge at wsAddr (host:port), pairs with code at
// protocol version 4 and sends the initial cluster message.
func Dial(ctx context.Context, wsAddr, code string) (*Host, error) {
	return dial(ctx, wsAddr, code, 0, false)
}

// DialTables is Dial offering maxProtocolVersion 5 (tables); Tables reports
// whether the bridge's welcome accepted it.
func DialTables(ctx context.Context, wsAddr, code string) (*Host, error) {
	return dial(ctx, wsAddr, code, 5, false)
}

// Tables reports whether the bridge paired at version 5 with tables.
func (h *Host) Tables() bool { return h.tables }

// Lightning reports whether the welcome said lightning (protocol v5, additive).
func (h *Host) Lightning() bool { return h.lightning }

// SendLightningTables sends lightning.tables with these topics.
func (h *Host) SendLightningTables(ctx context.Context, topics ...string) error {
	if topics == nil {
		topics = []string{}
	}
	return h.send(ctx, map[string]any{"type": "lightning.tables", "tables": topics})
}

// AnswerLightning sets how the host answers lightning.query requests: f gets
// the request body and returns the response body (nil: no answer).
func (h *Host) AnswerLightning(f func(body json.RawMessage) any) {
	h.mu.Lock()
	h.lightningAnswer = f
	h.mu.Unlock()
}

// SendRaw sends one prepared JSON message (a tables.* message).
func (h *Host) SendRaw(ctx context.Context, b []byte) error {
	return h.c.Write(ctx, websocket.MessageText, b)
}

func dial(ctx context.Context, wsAddr, code string, maxVersion int, gateway bool) (*Host, error) {
	hdr := http.Header{}
	hdr.Set("Origin", Origin)
	c, _, err := websocket.Dial(ctx, "ws://"+wsAddr+"/", &websocket.DialOptions{HTTPHeader: hdr})
	if err != nil {
		return nil, err
	}
	c.SetReadLimit(64 << 20)
	h := &Host{
		c: c, done: make(chan struct{}),
		alive:       map[int]bool{1: true, 2: true, 3: true},
		topics:      map[string]*topic{},
		changed:     make(chan struct{}),
		seen:        map[string]int{},
		appendedVia: map[int]int{},
		lastFetch:   map[string]int64{},
		lowFetch:    map[string]int64{},
		producers:   map[int64]int16{},
		nextPID:     4001,
		seqs:        map[seqKey]*seqState{},
		groups:      map[string]*group{},
		txns:        map[string]*txn{},
		gateway:     gateway,
	}
	if gateway {
		h.alive = map[int]bool{1: true}
		h.addTopic("orders", 1, 1, 1)
	} else {
		h.addTopic("orders", 1, 2, 3)
	}

	hello := map[string]any{"type": "hello", "protocolVersion": 4, "token": code, "kafkaBaseline": "kafka-4.4-stable"}
	if maxVersion > 0 {
		hello["maxProtocolVersion"] = maxVersion
	}
	if gateway {
		hello["apiTables"] = true
	}
	if err := h.send(ctx, hello); err != nil {
		c.CloseNow()
		return nil, err
	}
	_, b, err := c.Read(ctx)
	if err != nil {
		c.CloseNow()
		return nil, err
	}
	var w struct {
		Type      string `json:"type"`
		Reason    string `json:"reason"`
		BasePort  int    `json:"basePort"`
		Tables    bool   `json:"tables"`
		Lightning bool   `json:"lightning"`
		APITables bool   `json:"apiTables"`
	}
	if err := json.Unmarshal(b, &w); err != nil || w.Type != "welcome" {
		c.CloseNow()
		return nil, errors.New("fakehost: not welcomed: " + string(b))
	}
	h.basePort = w.BasePort
	h.tables = w.Tables
	h.lightning = w.Lightning
	h.apiTables = w.APITables
	if err := h.SendCluster(ctx); err != nil {
		c.CloseNow()
		return nil, err
	}
	go h.readLoop()
	return h, nil
}

// ---------- controls for tests ----------

// AddTopic creates (or replaces) a topic with one partition per leader.
func (h *Host) AddTopic(name string, leaders ...int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.addTopic(name, leaders...)
}

func (h *Host) addTopic(name string, leaders ...int) {
	t := &topic{id: TopicID(name)}
	replicas := []int{1, 2, 3}
	if h.gateway {
		replicas = []int{1} // the gateway is every partition's only replica
	}
	for _, l := range leaders {
		t.parts = append(t.parts, &partition{leader: l, replicas: replicas})
	}
	h.topics[name] = t
}

// createTopic adds a topic as createTopics does: partition i is led by the
// i-th alive broker (round robin by nodeId) and replicated to the next rf-1;
// mu must be held and rf must not exceed the alive brokers.
func (h *Host) createTopic(name string, partitions int, rf int, configs map[string]string) *topic {
	alive := h.aliveSorted()
	t := &topic{id: TopicID(name), configs: configs}
	for i := 0; i < partitions; i++ {
		p := &partition{leader: alive[i%len(alive)]}
		for j := 0; j < rf; j++ {
			p.replicas = append(p.replicas, alive[(i+j)%len(alive)])
		}
		t.parts = append(t.parts, p)
	}
	h.topics[name] = t
	return t
}

// aliveSorted lists alive nodeIds in order; mu must be held.
func (h *Host) aliveSorted() []int {
	var ids []int
	for id := 1; id <= 3; id++ {
		if h.alive[id] {
			ids = append(ids, id)
		}
	}
	return ids
}

// defaultRF is the playground default replication factor, min(3, alive);
// mu must be held.
func (h *Host) defaultRF() int { return min(3, len(h.aliveSorted())) }

// Seed replaces a partition's log with recs (offset order, gaps allowed) and
// sets its high watermark. The topic must exist.
func (h *Host) Seed(name string, p int32, recs []Record, hw int64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	part := h.topics[name].parts[p]
	part.records = append([]Record(nil), recs...)
	part.hw = hw
	h.wake()
}

// MoveLeader makes nodeID the leader of a partition and bumps its epoch.
func (h *Host) MoveLeader(name string, p int32, nodeID int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	part := h.topics[name].parts[p]
	part.leader = nodeID
	part.leaderEpoch++
}

// KillBroker marks a broker dead and sends a new cluster message, so the
// bridge closes its listener and connections.
func (h *Host) KillBroker(ctx context.Context, nodeID int) error {
	h.mu.Lock()
	h.alive[nodeID] = false
	h.mu.Unlock()
	return h.SendCluster(ctx)
}

// HoldProduce makes the host leave produce requests unanswered while on.
func (h *Host) HoldProduce(on bool) {
	h.mu.Lock()
	h.holdProduce = on
	h.mu.Unlock()
}

// Seen reports how many requests of an api ("produce", ...) arrived.
func (h *Host) Seen(api string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.seen[api]
}

// AppendedVia reports how many records were appended through a broker.
func (h *Host) AppendedVia(nodeID int) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.appendedVia[nodeID]
}

// LastFetchOffset reports the fetchOffset of the latest fetch request for a
// partition, or -1 if none arrived.
func (h *Host) LastFetchOffset(name string, p int32) int64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	if off, ok := h.lastFetch[name+"/"+strconv.Itoa(int(p))]; ok {
		return off
	}
	return -1
}

// Records returns a copy of a partition's log.
func (h *Host) Records(name string, p int32) []Record {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]Record(nil), h.topics[name].parts[p].records...)
}

// IdempotentBatches reports how many produce batches carried a producer id.
func (h *Host) IdempotentBatches() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.idemBatches
}

// LowestFetchOffset reports the lowest fetchOffset a client id asked for a
// partition, or -1 if it never fetched it.
func (h *Host) LowestFetchOffset(clientID, name string, p int32) int64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	if off, ok := h.lowFetch[clientID+"/"+name+"/"+strconv.Itoa(int(p))]; ok {
		return off
	}
	return -1
}

// Partitions reports a topic's partition count, 0 when it does not exist.
func (h *Host) Partitions(name string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	if t, ok := h.topics[name]; ok {
		return len(t.parts)
	}
	return 0
}

// Close disconnects from the bridge, like a closed browser tab.
func (h *Host) Close() {
	h.c.CloseNow()
	<-h.done
}

// Done is closed when the socket is gone.
func (h *Host) Done() <-chan struct{} { return h.done }

// SendCluster sends the current broker list.
func (h *Host) SendCluster(ctx context.Context) error {
	h.mu.Lock()
	type broker struct {
		ID     string `json:"id"`
		NodeID int    `json:"nodeId"`
		Alive  bool   `json:"alive"`
	}
	var brokers []broker
	controller := -1
	if h.gateway {
		brokers = append(brokers, broker{ID: "gateway-1", NodeID: 1, Alive: h.alive[1]})
		if h.alive[1] {
			controller = 1
		}
	} else {
		for id := 1; id <= 3; id++ {
			brokers = append(brokers, broker{ID: "broker-" + strconv.Itoa(id), NodeID: id, Alive: h.alive[id]})
			if h.alive[id] && controller < 0 {
				controller = id
			}
		}
	}
	gatewayTable := h.gateway && h.apiTables
	h.mu.Unlock()
	m := map[string]any{"type": "cluster", "brokers": brokers, "controllerId": controller}
	if gatewayTable {
		m["apis"] = GatewayAPIs()
	}
	return h.send(ctx, m)
}

// TopicID derives a stable UUID (version 8 layout) from a topic name.
func TopicID(name string) string {
	s := sha256.Sum256([]byte("topic:" + name))
	b := s[:16]
	b[6] = 0x80 | b[6]&0x0f
	b[8] = 0x80 | b[8]&0x3f
	x := hex.EncodeToString(b)
	return x[0:8] + "-" + x[8:12] + "-" + x[12:16] + "-" + x[16:20] + "-" + x[20:32]
}

// ---------- socket ----------

func (h *Host) send(ctx context.Context, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return h.c.Write(ctx, websocket.MessageText, b)
}

type request struct {
	Type           string          `json:"type"`
	ID             int64           `json:"id"`
	ConnID         string          `json:"connId"`
	NodeID         int             `json:"nodeId"`
	ClientID       string          `json:"clientId"`
	API            string          `json:"api"`
	ExpectResponse bool            `json:"expectResponse"`
	Body           json.RawMessage `json:"body"`
}

func (h *Host) readLoop() {
	defer close(h.done)
	for {
		_, b, err := h.c.Read(context.Background())
		if err != nil {
			return
		}
		var m request
		if json.Unmarshal(b, &m) != nil {
			continue
		}
		switch m.Type {
		case "tick":
			h.mu.Lock()
			h.ticks++
			h.mu.Unlock()
		case "request":
			// One goroutine per request: a parked fetch must not block others.
			go h.handle(m)
		}
		// conn.open, conn.client and conn.close need no answer.
	}
}

func (h *Host) handle(m request) {
	h.mu.Lock()
	h.seen[m.API]++
	h.mu.Unlock()
	var body any
	var err error
	switch m.API {
	case "metadata":
		body, err = h.metadata(m.Body)
	case "produce":
		body, err = h.produce(m.NodeID, m.Body)
	case "fetch":
		body, err = h.fetch(m.ClientID, m.NodeID, m.Body)
	case "listOffsets":
		body, err = h.listOffsets(m.NodeID, m.Body)
	case "initProducerId":
		body, err = h.initProducerID(m.Body)
	case "findCoordinator":
		body, err = h.findCoordinator(m.Body)
	case "joinGroup":
		body, err = h.joinGroup(m.ConnID, m.NodeID, m.Body)
	case "syncGroup":
		body, err = h.syncGroup(m.NodeID, m.Body)
	case "heartbeat":
		body, err = h.heartbeat(m.NodeID, m.Body)
	case "leaveGroup":
		body, err = h.leaveGroup(m.Body)
	case "offsetCommit":
		body, err = h.offsetCommit(m.NodeID, m.Body)
	case "offsetFetch":
		body, err = h.offsetFetch(m.Body)
	case "createTopics":
		body, err = h.createTopics(m.Body)
	case "describeConfigs":
		body, err = h.describeConfigs(m.Body)
	case "describeCluster":
		body, err = h.describeCluster()
	case "offsetDelete":
		body, err = h.offsetDelete(m.NodeID, m.Body)
	case "addPartitionsToTxn":
		body, err = h.addPartitionsToTxn(m.Body)
	case "addOffsetsToTxn":
		body, err = h.addOffsetsToTxn(m.Body)
	case "endTxn":
		body, err = h.endTxn(m.Body)
	case "txnOffsetCommit":
		body, err = h.txnOffsetCommit(m.NodeID, m.Body)
	case "describeTransactions":
		body, err = h.describeTransactions(m.NodeID, m.Body)
	case "listTransactions":
		body, err = h.listTransactions(m.NodeID, m.Body)
	case "consumerGroupHeartbeat":
		body, err = h.consumerGroupHeartbeat(m.ConnID, m.NodeID, m.Body)
	case "describeProducers":
		body, err = h.describeProducers(m.NodeID, m.Body)
	case "writeTxnMarkers":
		body, err = h.writeTxnMarkers(m.NodeID, m.Body)
	case "lightning.query":
		h.mu.Lock()
		f := h.lightningAnswer
		h.mu.Unlock()
		if f != nil {
			body = f(m.Body)
		}
	default:
		return
	}
	if err != nil || body == nil || !m.ExpectResponse {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	h.send(ctx, map[string]any{"type": "response", "id": m.ID, "body": body})
}

// lookup finds a partition and checks leadership; mu must be held.
func (h *Host) lookup(name string, p int32, nodeID int) (*partition, int) {
	t, ok := h.topics[name]
	if !ok || p < 0 || int(p) >= len(t.parts) {
		return nil, errUnknownTopic
	}
	part := t.parts[p]
	if part.leader != nodeID || !h.alive[part.leader] {
		return nil, errNotLeader
	}
	return part, errNone
}

// wake releases parked fetches; mu must be held.
func (h *Host) wake() {
	close(h.changed)
	h.changed = make(chan struct{})
}

// ---------- metadata ----------

func (h *Host) metadata(raw json.RawMessage) (any, error) {
	var req struct {
		Topics                 *[]string `json:"topics"` // null means all topics
		AllowAutoTopicCreation bool      `json:"allowAutoTopicCreation"`
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	type brokerOut struct {
		NodeID int    `json:"nodeId"`
		Host   string `json:"host"`
		Port   int    `json:"port"`
	}
	type partOut struct {
		Partition   int32 `json:"partition"`
		Leader      int   `json:"leader"`
		LeaderEpoch int32 `json:"leaderEpoch"`
		Replicas    []int `json:"replicas"`
		ISR         []int `json:"isr"`
		Error       int   `json:"error"`
	}
	type topicOut struct {
		Name       string    `json:"name"`
		TopicID    string    `json:"topicId"`
		Error      int       `json:"error"`
		Partitions []partOut `json:"partitions"`
	}
	out := struct {
		Brokers      []brokerOut `json:"brokers"`
		ControllerID int         `json:"controllerId"`
		Topics       []topicOut  `json:"topics"`
	}{Brokers: []brokerOut{}, ControllerID: -1, Topics: []topicOut{}}
	for _, id := range h.aliveSorted() {
		out.Brokers = append(out.Brokers, brokerOut{NodeID: id, Host: "127.0.0.1", Port: h.basePort + id - 1})
		if out.ControllerID < 0 {
			out.ControllerID = id
		}
	}
	var names []string
	if req.Topics == nil {
		for n := range h.topics {
			names = append(names, n)
		}
		sort.Strings(names)
	} else {
		names = *req.Topics
	}
	for _, n := range names {
		t, ok := h.topics[n]
		if !ok {
			code := errUnknownTopic
			if req.AllowAutoTopicCreation && req.Topics != nil && h.defaultRF() > 0 {
				// Created with the defaults; a broker answers 5 for it until
				// the client asks again.
				h.createTopic(n, 1, h.defaultRF(), nil)
				code = errLeaderUnavailable
			}
			out.Topics = append(out.Topics, topicOut{Name: n, TopicID: TopicID(n), Error: code, Partitions: []partOut{}})
			continue
		}
		to := topicOut{Name: n, TopicID: t.id, Partitions: []partOut{}}
		for i, p := range t.parts {
			isr := []int{}
			for _, r := range p.replicas {
				if h.alive[r] {
					isr = append(isr, r)
				}
			}
			po := partOut{Partition: int32(i), Leader: p.leader, LeaderEpoch: p.leaderEpoch, Replicas: p.replicas, ISR: isr}
			if !h.alive[p.leader] {
				po.Leader, po.Error = -1, errLeaderUnavailable
			}
			to.Partitions = append(to.Partitions, po)
		}
		out.Topics = append(out.Topics, to)
	}
	return out, nil
}

// ---------- produce ----------

func (h *Host) produce(nodeID int, raw json.RawMessage) (any, error) {
	var req struct {
		Acks            int     `json:"acks"`
		TransactionalID *string `json:"transactionalId"`
		Topics          []struct {
			Name       string `json:"name"`
			Partitions []struct {
				Partition     int32 `json:"partition"`
				ProducerID    int64 `json:"producerId"`
				ProducerEpoch int16 `json:"producerEpoch"`
				BaseSequence  int32 `json:"baseSequence"`
				Txn           bool  `json:"txn"`
				Records       []struct {
					Key   []byte `json:"key"`
					Value []byte `json:"value"`
				} `json:"records"`
			} `json:"partitions"`
		} `json:"topics"`
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.holdProduce {
		return nil, nil
	}
	type partOut struct {
		Partition  int32  `json:"partition"`
		Error      int    `json:"error"`
		BaseOffset *int64 `json:"baseOffset,omitempty"`
	}
	type topicOut struct {
		Name       string    `json:"name"`
		Partitions []partOut `json:"partitions"`
	}
	var out struct {
		Topics []topicOut `json:"topics"`
	}
	ts := h.ticks * 1200 // sim time in ms
	for _, t := range req.Topics {
		to := topicOut{Name: t.Name}
		for _, p := range t.Partitions {
			part, code := h.lookup(t.Name, p.Partition, nodeID)
			if part != nil && (p.Txn || req.TransactionalID != nil) {
				code = h.produceTxnCheck(req.TransactionalID, t.Name, p.Partition, p.ProducerID, p.ProducerEpoch, part)
			}
			if part == nil || code != errNone {
				to.Partitions = append(to.Partitions, partOut{Partition: p.Partition, Error: code})
				continue
			}
			var txnPID int64
			if p.Txn {
				txnPID = p.ProducerID
			}
			key := seqKey{p.ProducerID, t.Name, p.Partition}
			if p.ProducerID >= 0 {
				h.idemBatches++
				code, dup := h.checkSequence(key, p.ProducerEpoch, p.BaseSequence, len(p.Records))
				if code != errNone || dup != nil {
					to.Partitions = append(to.Partitions, partOut{Partition: p.Partition, Error: code, BaseOffset: dup})
					continue
				}
			}
			base := part.hw
			if p.ProducerID >= 0 {
				h.rememberSequence(key, p.ProducerEpoch, seqBatch{p.BaseSequence, len(p.Records), base})
			}
			for _, r := range p.Records {
				part.records = append(part.records, Record{Offset: part.hw, Timestamp: ts, Key: r.Key, Value: r.Value, txnPID: txnPID})
				part.hw++
			}
			h.appendedVia[nodeID] += len(p.Records)
			to.Partitions = append(to.Partitions, partOut{Partition: p.Partition, BaseOffset: &base})
		}
		out.Topics = append(out.Topics, to)
	}
	h.wake()
	return out, nil
}

// checkSequence applies the contract's idempotence rules to a batch; mu must
// be held. A duplicate of one of the last 5 accepted batches returns its
// original base offset; code is 47 for an unknown producer id or epoch and 45
// for a sequence other than the next expected one (0 for a new epoch).
func (h *Host) checkSequence(k seqKey, epoch int16, baseSeq int32, count int) (code int, dup *int64) {
	if cur, ok := h.producers[k.pid]; !ok || cur != epoch {
		return errInvalidEpoch, nil
	}
	st := h.seqs[k]
	if st == nil || st.epoch != epoch {
		if baseSeq != 0 {
			return errOutOfOrderSeq, nil
		}
		return errNone, nil
	}
	for _, b := range st.batches {
		if b.baseSeq == baseSeq && b.count == count {
			off := b.baseOffset
			return errNone, &off
		}
	}
	last := st.batches[len(st.batches)-1]
	if baseSeq != last.baseSeq+int32(last.count) {
		return errOutOfOrderSeq, nil
	}
	return errNone, nil
}

// rememberSequence records an accepted batch, keeping the last 5; mu must be
// held.
func (h *Host) rememberSequence(k seqKey, epoch int16, b seqBatch) {
	st := h.seqs[k]
	if st == nil || st.epoch != epoch {
		st = &seqState{epoch: epoch}
		h.seqs[k] = st
	}
	st.batches = append(st.batches, b)
	if len(st.batches) > 5 {
		st.batches = st.batches[1:]
	}
}

// ---------- fetch ----------

type fetchReq struct {
	MaxWaitMs      int  `json:"maxWaitMs"`
	IsolationLevel int8 `json:"isolationLevel"`
	Topics         []struct {
		Name       string `json:"name"`
		Partitions []struct {
			Partition         int32 `json:"partition"`
			FetchOffset       int64 `json:"fetchOffset"`
			PartitionMaxBytes int   `json:"partitionMaxBytes"`
		} `json:"partitions"`
	} `json:"topics"`
}

type fetchPart struct {
	Partition      int32    `json:"partition"`
	Error          int      `json:"error"`
	HighWatermark  *int64   `json:"highWatermark,omitempty"`
	LogStartOffset *int64   `json:"logStartOffset,omitempty"`
	LastStable     *int64   `json:"lastStableOffset,omitempty"`
	Records        []Record `json:"records"`
}

type fetchTopic struct {
	Name       string      `json:"name"`
	Partitions []fetchPart `json:"partitions"`
}

func (h *Host) fetch(clientID string, nodeID int, raw json.RawMessage) (any, error) {
	var req fetchReq
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	h.mu.Lock()
	for _, t := range req.Topics {
		for _, p := range t.Partitions {
			tp := t.Name + "/" + strconv.Itoa(int(p.Partition))
			h.lastFetch[tp] = p.FetchOffset
			if low, ok := h.lowFetch[clientID+"/"+tp]; !ok || p.FetchOffset < low {
				h.lowFetch[clientID+"/"+tp] = p.FetchOffset
			}
		}
	}
	h.mu.Unlock()
	deadline := time.NewTimer(time.Duration(req.MaxWaitMs) * time.Millisecond)
	defer deadline.Stop()
	for {
		out, ready, changed := h.fetchOnce(nodeID, &req)
		if ready || req.MaxWaitMs <= 0 {
			return out, nil
		}
		// Park until something is appended, maxWaitMs passes or we leave.
		select {
		case <-changed:
		case <-deadline.C:
			out, _, _ = h.fetchOnce(nodeID, &req)
			return out, nil
		case <-h.done:
			return nil, nil
		}
	}
}

// fetchOnce builds an answer; ready means it has records or an error.
func (h *Host) fetchOnce(nodeID int, req *fetchReq) (out map[string][]fetchTopic, ready bool, changed <-chan struct{}) {
	h.mu.Lock()
	defer h.mu.Unlock()
	topics := []fetchTopic{}
	for _, t := range req.Topics {
		ft := fetchTopic{Name: t.Name, Partitions: []fetchPart{}}
		for _, p := range t.Partitions {
			fp := fetchPart{Partition: p.Partition, Records: []Record{}}
			part, code := h.lookup(t.Name, p.Partition, nodeID)
			switch {
			case part == nil:
				fp.Error = code
			case p.FetchOffset < part.logStart || p.FetchOffset > part.hw:
				fp.Error = errOffsetOutOfRange
			default:
				hw, ls, lso := part.hw, part.logStart, part.lso()
				fp.HighWatermark, fp.LogStartOffset, fp.LastStable = &hw, &ls, &lso
				// read_committed: below the LSO, aborted records left out.
				committed := req.IsolationLevel == 1
				end := hw
				if committed {
					end = lso
				}
				size := 0
				for _, r := range part.records {
					if r.Offset < p.FetchOffset || r.Offset >= end || (committed && r.aborted) {
						continue
					}
					size += len(r.Key) + len(r.Value)
					if len(fp.Records) > 0 && size > p.PartitionMaxBytes {
						break // at least one record, then up to the limit
					}
					fp.Records = append(fp.Records, r)
				}
				// Aborted records only below the LSO: the bridge skips the
				// client to the LSO at once (a tail gap).
				if committed && len(fp.Records) == 0 && end > p.FetchOffset {
					ready = true
				}
			}
			if fp.Error != errNone || len(fp.Records) > 0 {
				ready = true
			}
			ft.Partitions = append(ft.Partitions, fp)
		}
		topics = append(topics, ft)
	}
	return map[string][]fetchTopic{"topics": topics}, ready, h.changed
}

// ---------- listOffsets ----------

func (h *Host) listOffsets(nodeID int, raw json.RawMessage) (any, error) {
	var req struct {
		IsolationLevel int8 `json:"isolationLevel"`
		Topics         []struct {
			Name       string `json:"name"`
			Partitions []struct {
				Partition int32 `json:"partition"`
				Timestamp int64 `json:"timestamp"`
			} `json:"partitions"`
		} `json:"topics"`
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	type partOut struct {
		Partition int32  `json:"partition"`
		Error     int    `json:"error"`
		Offset    *int64 `json:"offset,omitempty"`
		Timestamp int64  `json:"timestamp"`
	}
	type topicOut struct {
		Name       string    `json:"name"`
		Partitions []partOut `json:"partitions"`
	}
	var out struct {
		Topics []topicOut `json:"topics"`
	}
	for _, t := range req.Topics {
		to := topicOut{Name: t.Name}
		for _, p := range t.Partitions {
			po := partOut{Partition: p.Partition, Timestamp: -1}
			part, code := h.lookup(t.Name, p.Partition, nodeID)
			if part == nil {
				po.Error = code
			} else {
				off := part.hw // -1 latest; other timestamps also answer latest in v1
				if req.IsolationLevel == 1 {
					off = part.lso() // read_committed: latest is the LSO
				}
				if p.Timestamp == -2 {
					off = part.logStart
				}
				po.Offset = &off
			}
			to.Partitions = append(to.Partitions, po)
		}
		out.Topics = append(out.Topics, to)
	}
	return out, nil
}
