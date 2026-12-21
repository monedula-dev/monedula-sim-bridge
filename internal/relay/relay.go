// Package relay turns client requests into the host's JSON
// (docs/protocol-v4.md), sends them over the host link and maps the answers,
// or the contract's fallbacks, back to protocol responses. Group and offset
// APIs live in relay_groups.go, topic and cluster admin APIs in relay_admin.go,
// admin writes (DeleteGroups and OffsetDelete among them) in relay_write.go,
// DeleteRecords in relay_records.go, the transaction APIs in relay_txn.go,
// DescribeTransactions and ListTransactions in relay_txn_listing.go,
// ConsumerGroupHeartbeat in relay_consumer_group.go; the ACL APIs
// (relay_acls.go) never reach the host.
package relay

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/brokersrv"
	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/compress"
	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/hostlink"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Requester sends one request to the host. *hostlink.Link satisfies it.
type Requester interface {
	Request(ctx context.Context, req hostlink.RequestMessage, timeout time.Duration) (json.RawMessage, error)
}

// Error codes (Kafka's numeric codes).
const (
	errCorruptMessage          int16 = 2
	errLeaderNotAvailable      int16 = 5
	errNotLeader               int16 = 6
	errRequestTimedOut         int16 = 7
	errCoordinatorNotAvailable int16 = 15
	errUnsupportedCodec        int16 = 76
	errMemberIDRequired        int16 = 79
	errUnknownTopicID          int16 = 100
)

const defaultTimeout = 30 * time.Second

// Relay implements brokersrv.RequestHandler.
type Relay struct {
	host Requester

	mu sync.Mutex
	// byID and byName map topic ids and names, learned from Metadata and
	// CreateTopics answers (R9). Responses echo the request's TopicID where
	// they can; byName serves answers that list topics the request did not.
	byID   map[[16]byte]string
	byName map[string][16]byte
	// sessions holds each connection's session timeout from its last
	// JoinGroup; SyncGroup waits that long plus 5 s.
	sessions map[string]time.Duration
}

// New returns a Relay that forwards to host.
func New(host Requester) *Relay {
	return &Relay{host: host, byID: map[[16]byte]string{}, byName: map[string][16]byte{}, sessions: map[string]time.Duration{}}
}

// ConnClosed forgets what the relay keeps per client connection.
func (r *Relay) ConnClosed(connID string) {
	r.mu.Lock()
	delete(r.sessions, connID)
	r.mu.Unlock()
}

type handlerFunc func(*Relay, *hostCall, []byte) ([]byte, bool, error)

// handlers maps each relayed API key to its handler.
var handlers = map[int16]handlerFunc{
	0:  (*Relay).produce,
	1:  (*Relay).fetch,
	2:  (*Relay).listOffsets,
	3:  (*Relay).metadata,
	8:  (*Relay).offsetCommit,
	9:  (*Relay).offsetFetch,
	10: (*Relay).findCoordinator,
	11: (*Relay).joinGroup,
	12: (*Relay).heartbeat,
	13: (*Relay).leaveGroup,
	14: (*Relay).syncGroup,
	15: (*Relay).describeGroups,
	16: (*Relay).listGroups,
	19: (*Relay).createTopics,
	20: (*Relay).deleteTopics,
	21: (*Relay).deleteRecords,
	29: (*Relay).describeACLs,
	30: (*Relay).createACLs,
	31: (*Relay).deleteACLs,
	33: (*Relay).alterConfigs,
	37: (*Relay).createPartitions,
	42: (*Relay).deleteGroups,
	// OffsetDelete: relayed only when a served API table lists it
	// (relay_write.go).
	47: (*Relay).offsetDelete,
	44: (*Relay).incrementalAlterConfigs,
	22: (*Relay).initProducerID,
	32: (*Relay).describeConfigs,
	35: (*Relay).describeLogDirs,
	55: (*Relay).describeQuorum,
	60: (*Relay).describeCluster,
	69: (*Relay).consumerGroupDescribe,
	// Protocol v4: transactions (relay_txn.go).
	24: (*Relay).addPartitionsToTxn,
	25: (*Relay).addOffsetsToTxn,
	26: (*Relay).endTxn,
	28: (*Relay).txnOffsetCommit,
	// protocol v4: KIP-848 consumer groups (relay_consumer_group.go)
	68: (*Relay).consumerGroupHeartbeat,
	// Protocol v4: the transaction coordinator's state (relay_txn_listing.go).
	65: (*Relay).describeTransactions,
	66: (*Relay).listTransactions,
	// Protocol v4: hanging transactions (relay_txn_markers.go).
	61: (*Relay).describeProducers,
	27: (*Relay).writeTxnMarkers,
}

// Handle implements brokersrv.RequestHandler. A malformed body or an
// unsupported key returns an error (the connection closes); host timeouts and
// a missing host produce the contract's fallback answers.
func (r *Relay) Handle(ctx context.Context, c brokersrv.ConnInfo, key, version int16, clientID string, body []byte) ([]byte, bool, error) {
	h, ok := handlers[key]
	if !ok {
		return nil, false, fmt.Errorf("relay: unsupported api key %d", key)
	}
	return h(r, &hostCall{r: r, ctx: ctx, conn: c, version: version, clientID: clientID}, body)
}

// hostCall carries one request's routing fields.
type hostCall struct {
	r        *Relay
	ctx      context.Context
	conn     brokersrv.ConnInfo
	version  int16
	clientID string
}

// errFallback means the host gave no usable answer; callers build the
// contract's fallback response.
var errFallback = errors.New("relay: no usable host answer")

// send marshals body, relays it and decodes the answer into out. It returns
// errFallback on a timeout, a missing host or an unreadable answer, and the
// ctx error when the client connection went away.
func (h *hostCall) send(api string, expect bool, timeout time.Duration, body, out any) error {
	b, err := json.Marshal(body)
	if err != nil {
		return err
	}
	raw, err := h.r.host.Request(h.ctx, hostlink.RequestMessage{
		ConnID: h.conn.ConnID, NodeID: h.conn.NodeID, API: api, APIVersion: int(h.version),
		ClientID: h.clientID, ExpectResponse: expect, Body: b,
	}, timeout)
	if cerr := h.ctx.Err(); cerr != nil {
		return cerr
	}
	if err != nil {
		return errFallback
	}
	if !expect {
		return nil
	}
	if json.Unmarshal(raw, out) != nil {
		return errFallback
	}
	return nil
}

func isFallback(err error) bool { return errors.Is(err, errFallback) }

// read decodes the request body at this call's version.
func (h *hostCall) read(req kmsg.Request, body []byte) error {
	req.SetVersion(h.version)
	return req.ReadFrom(body)
}

// ask sends body and decodes the answer into out. ok is false when the
// contract's fallback applies; err is set only when the client went away.
func (h *hostCall) ask(api string, timeout time.Duration, body, out any) (ok bool, err error) {
	err = h.send(api, true, timeout, body, out)
	if isFallback(err) {
		return false, nil
	}
	return err == nil, err
}

// newResponse returns resp set to this call's version.
func newResponse[T kmsg.Response](h *hostCall, resp T) T {
	resp.SetVersion(h.version)
	return resp
}

func reply(resp kmsg.Response) ([]byte, bool, error) { return resp.AppendTo(nil), true, nil }

// hostError is the error code and optional message every host answer may
// carry (Review Focus 3: the message reaches the client where the version
// has an error message field; kmsg leaves it out of versions without one).
type hostError struct {
	Error   int16   `json:"error"`
	Message *string `json:"message"`
}

// logDropped logs a non-empty host message the response version has no field
// for, so whoever runs the bridge sees why a client was refused. where is a
// format for the group or topic the answer is about.
func logDropped(e hostError, api, where string, args ...any) {
	if e.Message == nil || *e.Message == "" {
		return
	}
	log.Printf("relay: %s %s: error %d: %s", api, fmt.Sprintf(where, args...), e.Error, *e.Message)
}

// ---------- topic ids (R9) ----------

func (r *Relay) learn(name string, id [16]byte) {
	if name == "" || id == ([16]byte{}) {
		return
	}
	r.mu.Lock()
	// A name with a new id is a recreated topic: its old id names nothing.
	if old, ok := r.byName[name]; ok && old != id {
		delete(r.byID, old)
	}
	r.byID[id] = name
	r.byName[name] = id
	r.mu.Unlock()
}

// SetTopics replaces the ids the relay knows with the host's list of served
// topics (the cluster message's, name -> id): an id of a topic that is gone,
// or was created again under a new id, names nothing any more, so a request
// with it gets UNKNOWN_TOPIC_ID (100), as from a broker after the deletion.
func (r *Relay) SetTopics(topics map[string]string) {
	byID := make(map[[16]byte]string, len(topics))
	byName := make(map[string][16]byte, len(topics))
	for name, s := range topics {
		if id, ok := parseUUID(s); ok && name != "" && id != ([16]byte{}) {
			byID[id] = name
			byName[name] = id
		}
	}
	r.mu.Lock()
	r.byID, r.byName = byID, byName
	r.mu.Unlock()
}

func (r *Relay) idOf(name string) ([16]byte, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	id, ok := r.byName[name]
	return id, ok
}

func (r *Relay) nameOf(id [16]byte) (string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	n, ok := r.byID[id]
	return n, ok
}

// parseUUID parses the canonical 8-4-4-4-12 hex form.
func parseUUID(s string) ([16]byte, bool) {
	var id [16]byte
	if len(s) != 36 || s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
		return id, false
	}
	h := s[0:8] + s[9:13] + s[14:18] + s[19:23] + s[24:36]
	if _, err := hex.Decode(id[:], []byte(h)); err != nil {
		return [16]byte{}, false
	}
	return id, true
}

// ---------- Metadata ----------

type metadataAnswer struct {
	Brokers []struct {
		NodeID int32   `json:"nodeId"`
		Host   string  `json:"host"`
		Port   int32   `json:"port"`
		Rack   *string `json:"rack"`
	} `json:"brokers"`
	ControllerID int32 `json:"controllerId"`
	Topics       []struct {
		Name       string `json:"name"`
		TopicID    string `json:"topicId"`
		Error      int16  `json:"error"`
		Partitions []struct {
			Partition   int32   `json:"partition"`
			Leader      int32   `json:"leader"`
			LeaderEpoch int32   `json:"leaderEpoch"`
			Replicas    []int32 `json:"replicas"`
			ISR         []int32 `json:"isr"`
			Error       int16   `json:"error"`
		} `json:"partitions"`
	} `json:"topics"`
}

type metadataBody struct {
	Topics                 []string `json:"topics"`
	AllowAutoTopicCreation bool     `json:"allowAutoTopicCreation"`
}

func (r *Relay) metadata(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrMetadataRequest()
	req.SetVersion(h.version)
	if err := req.ReadFrom(body); err != nil {
		return nil, false, err
	}
	resp := kmsg.NewPtrMetadataResponse()
	resp.SetVersion(h.version)

	// v0: an empty list means all topics; v1+: null means all topics.
	all := req.Topics == nil || (h.version == 0 && len(req.Topics) == 0)
	var names []string
	var unknownIDs [][16]byte
	if !all {
		names = []string{}
		for _, t := range req.Topics {
			switch {
			// A topic asked for by id may carry an empty name (Kafka's Java
			// consumer sends "" with the id): the id decides.
			case t.Topic != nil && (*t.Topic != "" || t.TopicID == [16]byte{}):
				names = append(names, *t.Topic)
			default:
				if n, ok := r.nameOf(t.TopicID); ok {
					names = append(names, n)
				} else {
					unknownIDs = append(unknownIDs, t.TopicID)
				}
			}
		}
	}
	// Ids this relay has not learned yet: a client that knows a topic only by
	// its id (a KIP-848 assignment, which names topics by id, to a regex
	// subscription that never asked for the names) asks for them by id. The
	// host answers every topic with its id, so the relay learns them all and
	// resolves the ids it can; the rest stay unknown, as on a broker.
	if len(unknownIDs) > 0 {
		var every metadataAnswer
		if err := h.send("metadata", true, defaultTimeout, metadataBody{Topics: nil}, &every); err == nil {
			for _, at := range every.Topics {
				if id, ok := parseUUID(at.TopicID); ok && at.Error == 0 {
					r.learn(at.Name, id)
				}
			}
			still := unknownIDs[:0]
			for _, id := range unknownIDs {
				if n, ok := r.nameOf(id); ok {
					names = append(names, n)
				} else {
					still = append(still, id)
				}
			}
			unknownIDs = still
		}
	}
	addUnknown := func() {
		for _, id := range unknownIDs {
			t := kmsg.NewMetadataResponseTopic()
			t.TopicID = id
			t.ErrorCode = errUnknownTopicID
			resp.Topics = append(resp.Topics, t)
		}
	}

	// Even when only unknown ids were asked for, the host is asked (with an
	// empty list) because the brokers still come from its answer.
	// M1-R5: v0-v3 have no flag and mean true.
	autoCreate := req.AllowAutoTopicCreation || h.version < 4
	var ans metadataAnswer
	err := h.send("metadata", true, defaultTimeout, metadataBody{Topics: names, AllowAutoTopicCreation: autoCreate}, &ans)
	switch {
	case isFallback(err):
		// R10: no brokers, controller -1, each requested topic error 5.
		for _, n := range names {
			t := kmsg.NewMetadataResponseTopic()
			t.Topic = kmsg.StringPtr(n)
			t.ErrorCode = errLeaderNotAvailable
			resp.Topics = append(resp.Topics, t)
		}
		addUnknown()
		return resp.AppendTo(nil), true, nil
	case err != nil:
		return nil, false, err
	}

	for _, b := range ans.Brokers {
		mb := kmsg.NewMetadataResponseBroker()
		mb.NodeID, mb.Host, mb.Port, mb.Rack = b.NodeID, b.Host, b.Port, b.Rack
		resp.Brokers = append(resp.Brokers, mb)
	}
	resp.ControllerID = ans.ControllerID
	for _, at := range ans.Topics {
		t := kmsg.NewMetadataResponseTopic()
		t.Topic = kmsg.StringPtr(at.Name)
		t.ErrorCode = at.Error
		// A topic with an error keeps a zero id, as in Kafka, and teaches
		// the relay nothing.
		if id, ok := parseUUID(at.TopicID); ok && at.Error == 0 {
			t.TopicID = id
			r.learn(at.Name, id)
		}
		for _, ap := range at.Partitions {
			p := kmsg.NewMetadataResponseTopicPartition()
			p.Partition, p.Leader, p.LeaderEpoch, p.ErrorCode = ap.Partition, ap.Leader, ap.LeaderEpoch, ap.Error
			p.Replicas = nonNil(ap.Replicas)
			p.ISR = nonNil(ap.ISR)
			p.OfflineReplicas = []int32{}
			t.Partitions = append(t.Partitions, p)
		}
		resp.Topics = append(resp.Topics, t)
	}
	addUnknown()
	return resp.AppendTo(nil), true, nil
}

func nonNil(v []int32) []int32 {
	if v == nil {
		return []int32{}
	}
	return v
}

// ---------- Produce ----------

type jsonRecord struct {
	Key     []byte `json:"key"`
	Value   []byte `json:"value"`
	Headers int    `json:"headers"`
}

type producePartitionBody struct {
	Partition     int32 `json:"partition"`
	ProducerID    int64 `json:"producerId"`
	ProducerEpoch int16 `json:"producerEpoch"`
	BaseSequence  int32 `json:"baseSequence"`
	// Txn is set when the batch's transactional bit is on (protocol v4):
	// its records belong to the producer's open transaction.
	Txn     bool         `json:"txn,omitempty"`
	Records []jsonRecord `json:"records"`
}

type produceTopicBody struct {
	Name       string                 `json:"name"`
	Partitions []producePartitionBody `json:"partitions"`
}

type produceBody struct {
	Acks            int16              `json:"acks"`
	TimeoutMs       int32              `json:"timeoutMs"`
	TransactionalID *string            `json:"transactionalId"`
	Topics          []produceTopicBody `json:"topics"`
}

type produceAnswerPartition struct {
	Partition int32 `json:"partition"`
	hostError
	BaseOffset *int64 `json:"baseOffset"`
}

type produceAnswer struct {
	ThrottleTimeMs int32 `json:"throttleTimeMs"`
	Topics         []struct {
		Name       string                   `json:"name"`
		Partitions []produceAnswerPartition `json:"partitions"`
	} `json:"topics"`
}

type tp struct {
	topic     string
	partition int32
}

// resolveTopic returns the topic name of a request topic; byID is true for
// versions that carry topic ids on the wire.
func (r *Relay) resolveTopic(name string, id [16]byte, byID bool) (string, bool) {
	if !byID {
		return name, true
	}
	return r.nameOf(id)
}

// maxDecompressed is the budget of a whole produce request (zip-bomb guard):
// every record charges max(its decompressed encoded length, 128 bytes)
// (M1-R14), which bounds both the decompressed bytes and the number of
// records relayed; a partition that does not fit what is left answers 76.
const maxDecompressed = 64 << 20

func (r *Relay) produce(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrProduceRequest()
	req.SetVersion(h.version)
	if err := req.ReadFrom(body); err != nil {
		return nil, false, err
	}
	byID := h.version >= 13
	budget := maxDecompressed // shared by every batch of the request (M1-R10)
	timeoutMs := req.TimeoutMillis
	if timeoutMs <= 0 {
		timeoutMs = int32(defaultTimeout / time.Millisecond)
	}

	// local holds the partitions answered here, keyed by request position.
	type pos struct{ t, p int }
	local := map[pos]int16{}
	names := make([]string, len(req.Topics))
	out := produceBody{Acks: req.Acks, TimeoutMs: timeoutMs, TransactionalID: req.TransactionID, Topics: []produceTopicBody{}}
	for ti, t := range req.Topics {
		name, ok := r.resolveTopic(t.Topic, t.TopicID, byID)
		names[ti] = name
		var tb *produceTopicBody
		for pi, p := range t.Partitions {
			if !ok {
				local[pos{ti, pi}] = errUnknownTopicID
				continue
			}
			batches, err := DecodeBatches(p.Records, &budget)
			switch {
			case errors.Is(err, ErrUnsupportedCompression):
				if errors.Is(err, compress.ErrTooLarge) {
					log.Printf("relay: produce %s/%d refused: records over the %d byte request budget (decompressed size, at least 128 bytes a record)", name, p.Partition, maxDecompressed)
				}
				local[pos{ti, pi}] = errUnsupportedCodec
				continue
			case err != nil:
				local[pos{ti, pi}] = errCorruptMessage
				continue
			}
			// Review Focus 4: the idempotence fields come from the batch
			// header. M1-R12: Kafka sends one batch per partition; with
			// more, the first batch's header stands for all (the host checks
			// sequences against its own state).
			pb := producePartitionBody{Partition: p.Partition, ProducerID: -1, ProducerEpoch: -1, BaseSequence: -1, Records: []jsonRecord{}}
			if len(batches) > 0 {
				pb.ProducerID, pb.ProducerEpoch, pb.BaseSequence = batches[0].ProducerID, batches[0].ProducerEpoch, batches[0].BaseSequence
				pb.Txn = batches[0].Transactional
			}
			for _, bt := range batches {
				for _, rec := range bt.Records {
					pb.Records = append(pb.Records, jsonRecord{Key: rec.Key, Value: rec.Value, Headers: rec.Headers})
				}
			}
			if tb == nil {
				out.Topics = append(out.Topics, produceTopicBody{Name: name, Partitions: []producePartitionBody{}})
				tb = &out.Topics[len(out.Topics)-1]
			}
			tb.Partitions = append(tb.Partitions, pb)
		}
	}

	if req.Acks == 0 {
		if len(out.Topics) > 0 {
			if err := h.send("produce", false, time.Duration(timeoutMs)*time.Millisecond, out, nil); err != nil && !isFallback(err) {
				return nil, false, err
			}
		}
		return nil, false, nil
	}

	resp := newResponse(h, kmsg.NewPtrProduceResponse())
	answered := map[tp]produceAnswerPartition{}
	if len(out.Topics) > 0 {
		var ans produceAnswer
		ok, err := h.ask("produce", time.Duration(timeoutMs)*time.Millisecond, out, &ans)
		if err != nil {
			return nil, false, err
		}
		if ok {
			resp.ThrottleMillis = ans.ThrottleTimeMs
			for _, at := range ans.Topics {
				for _, ap := range at.Partitions {
					answered[tp{at.Name, ap.Partition}] = ap
				}
			}
		}
	}

	for ti, t := range req.Topics {
		rt := kmsg.NewProduceResponseTopic()
		rt.Topic, rt.TopicID = t.Topic, t.TopicID
		for pi, p := range t.Partitions {
			rp := kmsg.NewProduceResponseTopicPartition()
			rp.Partition = p.Partition
			rp.BaseOffset = -1
			if code, ok := local[pos{ti, pi}]; ok {
				rp.ErrorCode = code
			} else if a, ok := answered[tp{names[ti], p.Partition}]; ok {
				rp.ErrorCode, rp.ErrorMessage = a.Error, a.Message
				if h.version < 8 { // no partition message before v8
					logDropped(a.hostError, "produce", "%s/%d", names[ti], p.Partition)
				}
				if a.BaseOffset != nil && a.Error == 0 {
					rp.BaseOffset = *a.BaseOffset
				}
			} else {
				rp.ErrorCode = errRequestTimedOut // timeout, no host, or the host left it out
			}
			rt.Partitions = append(rt.Partitions, rp)
		}
		resp.Topics = append(resp.Topics, rt)
	}
	return resp.AppendTo(nil), true, nil
}

// ---------- Fetch ----------

type fetchPartitionBody struct {
	Partition         int32 `json:"partition"`
	FetchOffset       int64 `json:"fetchOffset"`
	PartitionMaxBytes int32 `json:"partitionMaxBytes"`
}

type fetchTopicBody struct {
	Name       string               `json:"name"`
	Partitions []fetchPartitionBody `json:"partitions"`
}

type fetchBody struct {
	MaxWaitMs int32 `json:"maxWaitMs"`
	MinBytes  int32 `json:"minBytes"`
	MaxBytes  int32 `json:"maxBytes"`
	// IsolationLevel is 0 read_uncommitted, 1 read_committed (protocol v4).
	IsolationLevel int8             `json:"isolationLevel"`
	Topics         []fetchTopicBody `json:"topics"`
}

type fetchAnswerPartition struct {
	Partition      int32  `json:"partition"`
	Error          int16  `json:"error"`
	HighWatermark  *int64 `json:"highWatermark"`
	LogStartOffset *int64 `json:"logStartOffset"`
	// LastStableOffset is the partition's LSO (protocol v4); absent means
	// the high watermark.
	LastStableOffset *int64 `json:"lastStableOffset"`
	Records          []struct {
		Offset    int64  `json:"offset"`
		Timestamp int64  `json:"timestamp"`
		Key       []byte `json:"key"`
		Value     []byte `json:"value"`
		// Control, when set, makes this entry a transaction marker, encoded
		// as a control batch (protocol v4).
		Control *ControlMarker `json:"control"`
	} `json:"records"`
}

type fetchAnswer struct {
	Topics []struct {
		Name       string                 `json:"name"`
		Partitions []fetchAnswerPartition `json:"partitions"`
	} `json:"topics"`
}

func (r *Relay) fetch(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrFetchRequest()
	req.SetVersion(h.version)
	if err := req.ReadFrom(body); err != nil {
		return nil, false, err
	}
	byID := h.version >= 13
	maxWait := req.MaxWaitMillis
	if maxWait < 0 {
		maxWait = 0
	}

	names := make([]string, len(req.Topics))
	known := make([]bool, len(req.Topics))
	readCommitted := req.IsolationLevel == 1
	out := fetchBody{MaxWaitMs: maxWait, MinBytes: req.MinBytes, MaxBytes: req.MaxBytes, IsolationLevel: req.IsolationLevel, Topics: []fetchTopicBody{}}
	for ti, t := range req.Topics {
		names[ti], known[ti] = r.resolveTopic(t.Topic, t.TopicID, byID)
		if !known[ti] || len(t.Partitions) == 0 {
			continue
		}
		tb := fetchTopicBody{Name: names[ti], Partitions: []fetchPartitionBody{}}
		for _, p := range t.Partitions {
			tb.Partitions = append(tb.Partitions, fetchPartitionBody{Partition: p.Partition, FetchOffset: p.FetchOffset, PartitionMaxBytes: p.PartitionMaxBytes})
		}
		out.Topics = append(out.Topics, tb)
	}

	answered := map[tp]*fetchAnswerPartition{}
	if len(out.Topics) > 0 {
		var ans fetchAnswer
		timeout := time.Duration(maxWait)*time.Millisecond + 5*time.Second
		err := h.send("fetch", true, timeout, out, &ans)
		if err != nil && !isFallback(err) {
			return nil, false, err
		}
		if err == nil {
			for _, at := range ans.Topics {
				for i := range at.Partitions {
					answered[tp{at.Name, at.Partitions[i].Partition}] = &at.Partitions[i]
				}
			}
		}
	}

	resp := kmsg.NewPtrFetchResponse()
	resp.SetVersion(h.version)
	resp.SessionID = 0
	for ti, t := range req.Topics {
		rt := kmsg.NewFetchResponseTopic()
		rt.Topic, rt.TopicID = t.Topic, t.TopicID
		for _, p := range t.Partitions {
			rp := kmsg.NewFetchResponseTopicPartition()
			rp.Partition = p.Partition
			rp.HighWatermark, rp.LastStableOffset, rp.LogStartOffset = -1, -1, -1
			rp.PreferredReadReplica = -1
			rp.AbortedTransactions = nil
			rp.RecordBatches = []byte{}
			a := answered[tp{names[ti], p.Partition}]
			switch {
			case !known[ti]:
				rp.ErrorCode = errUnknownTopicID
			case a == nil:
				rp.ErrorCode = errNotLeader // timeout, no host, or the host left it out
			default:
				rp.ErrorCode = a.Error
				if a.HighWatermark != nil {
					rp.HighWatermark, rp.LastStableOffset = *a.HighWatermark, *a.HighWatermark
				}
				if a.LastStableOffset != nil && a.HighWatermark != nil {
					rp.LastStableOffset = *a.LastStableOffset
				}
				// The readable end: the LSO for read_committed, else the
				// high watermark. The host answers read_committed records
				// below the LSO only, aborted ones left out (no
				// AbortedTransactions, batches not transactional).
				end := rp.HighWatermark
				if readCommitted {
					end = rp.LastStableOffset
				}
				if a.LogStartOffset != nil {
					rp.LogStartOffset = *a.LogStartOffset
				}
				recs := make([]FetchedRecord, len(a.Records))
				for i, ar := range a.Records {
					recs[i] = FetchedRecord{Offset: ar.Offset, Timestamp: ar.Timestamp, Key: ar.Key, Value: ar.Value, Control: ar.Control}
				}
				if b := EncodeBatch(recs); b != nil {
					rp.RecordBatches = b
				} else if a.Error == 0 && a.HighWatermark != nil && end > p.FetchOffset {
					// R19: a tail gap. With nothing in the batches the
					// client would ask for the same offset forever; one
					// empty batch up to the readable end moves it on (for
					// read_committed the LSO: an open transaction's
					// records are not skipped, aborted ones are).
					// A non-empty answer is never extended: it may have
					// been cut short by partitionMaxBytes.
					rp.RecordBatches = EncodeGapBatch(p.FetchOffset, end)
				}
			}
			rt.Partitions = append(rt.Partitions, rp)
		}
		resp.Topics = append(resp.Topics, rt)
	}
	return resp.AppendTo(nil), true, nil
}

// ---------- ListOffsets ----------

type listPartitionBody struct {
	Partition int32 `json:"partition"`
	Timestamp int64 `json:"timestamp"`
}

type listTopicBody struct {
	Name       string              `json:"name"`
	Partitions []listPartitionBody `json:"partitions"`
}

type listAnswer struct {
	Topics []struct {
		Name       string `json:"name"`
		Partitions []struct {
			Partition int32  `json:"partition"`
			Error     int16  `json:"error"`
			Offset    *int64 `json:"offset"`
			Timestamp *int64 `json:"timestamp"`
		} `json:"partitions"`
	} `json:"topics"`
}

func (r *Relay) listOffsets(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrListOffsetsRequest()
	req.SetVersion(h.version)
	if err := req.ReadFrom(body); err != nil {
		return nil, false, err
	}
	// IsolationLevel (v2+, protocol v4): read_committed answers latest (-1)
	// with the LSO.
	out := struct {
		IsolationLevel int8            `json:"isolationLevel"`
		Topics         []listTopicBody `json:"topics"`
	}{IsolationLevel: req.IsolationLevel, Topics: []listTopicBody{}}
	for _, t := range req.Topics {
		tb := listTopicBody{Name: t.Topic, Partitions: []listPartitionBody{}}
		for _, p := range t.Partitions {
			tb.Partitions = append(tb.Partitions, listPartitionBody{Partition: p.Partition, Timestamp: p.Timestamp})
		}
		out.Topics = append(out.Topics, tb)
	}

	type got struct {
		code    int16
		off, ts int64
	}
	answered := map[tp]got{}
	var ans listAnswer
	err := h.send("listOffsets", true, defaultTimeout, out, &ans)
	if err != nil && !isFallback(err) {
		return nil, false, err
	}
	if err == nil {
		for _, at := range ans.Topics {
			for _, ap := range at.Partitions {
				g := got{code: ap.Error, off: -1, ts: -1}
				if ap.Offset != nil {
					g.off = *ap.Offset
				}
				if ap.Timestamp != nil {
					g.ts = *ap.Timestamp
				}
				answered[tp{at.Name, ap.Partition}] = g
			}
		}
	}

	resp := kmsg.NewPtrListOffsetsResponse()
	resp.SetVersion(h.version)
	for _, t := range req.Topics {
		rt := kmsg.NewListOffsetsResponseTopic()
		rt.Topic = t.Topic
		for _, p := range t.Partitions {
			rp := kmsg.NewListOffsetsResponseTopicPartition()
			rp.Partition = p.Partition
			if g, ok := answered[tp{t.Topic, p.Partition}]; ok {
				rp.ErrorCode, rp.Offset, rp.Timestamp = g.code, g.off, g.ts
			} else {
				rp.ErrorCode = errNotLeader // timeout, no host, or the host left it out
			}
			rt.Partitions = append(rt.Partitions, rp)
		}
		resp.Topics = append(resp.Topics, rt)
	}
	return resp.AppendTo(nil), true, nil
}
