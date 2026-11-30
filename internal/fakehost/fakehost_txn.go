package fakehost

import (
	"encoding/json"
	"regexp"
	"slices"
	"sort"
	"time"
)

// Transactions (docs/protocol-v4.md, protocol v4), as small as the e2e tests
// need: one transaction coordinator per transactional id, placed like a group
// coordinator; a transactional produce is accepted only to a partition the
// transaction added (KIP-890 part 1); an open transaction holds its
// partitions' last stable offset at its first record there; an abort marks
// the transaction's records aborted, a commit applies its staged offsets.
// read_committed fetches answer the records below the LSO that are not
// aborted, with no aborted-transactions list, as the browser host does.

const (
	errInvalidProducerIDMapping = 49
	errUnstableOffsetCommit     = 88
	errProducerFenced           = 90
	errTxnIDNotFound            = 105
	errInvalidRegex             = 128
)

// txn is one transactional id's coordinator state.
type txn struct {
	pid     int64
	epoch   int16
	ongoing bool
	// state is Kafka's name for the coordinator state when no transaction
	// is open (Empty, CompleteCommit, CompleteAbort).
	state     string
	timeoutMs int32
	startMs   int64                                  // -1 before the first transaction since InitProducerId
	parts     map[string]map[int32]bool              // topic -> partition, added this transaction
	offsets   map[string]map[string]map[int32]commit // group -> topic -> partition, staged
}

// lso is a partition's last stable offset: the first offset of its oldest
// open transaction, else the high watermark; mu must be held.
func (p *partition) lso() int64 {
	l := p.hw
	for _, first := range p.open {
		l = min(l, first)
	}
	return l
}

// checkTxn finds a transactional id's state and checks the producer id and
// epoch; mu must be held.
func (h *Host) checkTxn(id string, pid int64, epoch int16) (*txn, int) {
	t := h.txns[id]
	switch {
	case t == nil || t.pid != pid:
		return nil, errInvalidProducerIDMapping
	case epoch < t.epoch:
		return nil, errProducerFenced
	case epoch != t.epoch:
		return nil, errInvalidEpoch
	}
	return t, errNone
}

// initTxnProducer answers initProducerId for a transactional id: a new id
// gets a producer id at epoch 0, a known one the next epoch, and its open
// transaction is aborted (the old epoch is fenced); mu must be held.
func (h *Host) initTxnProducer(id string, timeoutMs int32) map[string]any {
	t := h.txns[id]
	if t == nil {
		t = &txn{pid: h.nextPID}
		h.nextPID++
		h.txns[id] = t
	} else {
		if t.ongoing {
			h.endTxnLocked(t, false)
		}
		t.epoch++
	}
	t.state, t.timeoutMs, t.startMs = "Empty", timeoutMs, -1
	h.producers[t.pid] = t.epoch
	return map[string]any{"error": errNone, "producerId": t.pid, "producerEpoch": t.epoch}
}

// endTxnLocked commits or aborts t's open transaction; mu must be held.
func (h *Host) endTxnLocked(t *txn, committed bool) {
	for name, parts := range t.parts {
		tp := h.topics[name]
		if tp == nil {
			continue
		}
		for p := range parts {
			if int(p) >= len(tp.parts) {
				continue
			}
			part := tp.parts[p]
			if first, ok := part.open[t.pid]; ok && !committed {
				for i := range part.records {
					if part.records[i].Offset >= first && part.records[i].txnPID == t.pid {
						part.records[i].aborted = true
					}
				}
			}
			delete(part.open, t.pid)
		}
	}
	if committed {
		for groupID, topics := range t.offsets {
			g := h.groupFor(groupID)
			for name, parts := range topics {
				if g.offsets[name] == nil {
					g.offsets[name] = map[int32]commit{}
				}
				for p, c := range parts {
					g.offsets[name][p] = c
				}
			}
		}
	}
	t.ongoing, t.parts, t.offsets = false, nil, nil
	t.state = "CompleteAbort"
	if committed {
		t.state = "CompleteCommit"
	}
	h.wake()
}

// begin opens t's transaction (the first partition or group added); mu must
// be held.
func (t *txn) begin() {
	if !t.ongoing {
		t.ongoing, t.startMs = true, time.Now().UnixMilli()
	}
}

// produceTxnCheck checks a transactional batch against its transaction and
// opens the transaction on the partition; mu must be held.
func (h *Host) produceTxnCheck(txnID *string, name string, p int32, pid int64, epoch int16, part *partition) int {
	if txnID == nil {
		return errInvalidTxnState
	}
	t, code := h.checkTxn(*txnID, pid, epoch)
	if code != errNone {
		return code
	}
	if !t.ongoing || !t.parts[name][p] { // KIP-890 part 1
		return errInvalidTxnState
	}
	if part.open == nil {
		part.open = map[int64]int64{}
	}
	if _, ok := part.open[pid]; !ok {
		part.open[pid] = part.hw
	}
	return errNone
}

type txnReq struct {
	TransactionalID string `json:"transactionalId"`
	ProducerID      int64  `json:"producerId"`
	ProducerEpoch   int16  `json:"producerEpoch"`
}

type txnPartOut struct {
	Partition int32 `json:"partition"`
	Error     int   `json:"error"`
}

type txnTopicOut struct {
	Name       string       `json:"name"`
	Partitions []txnPartOut `json:"partitions"`
}

func (h *Host) addPartitionsToTxn(raw json.RawMessage) (any, error) {
	var req struct {
		txnReq
		Topics []struct {
			Name       string  `json:"name"`
			Partitions []int32 `json:"partitions"`
		} `json:"topics"`
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	t, code := h.checkTxn(req.TransactionalID, req.ProducerID, req.ProducerEpoch)
	out := []txnTopicOut{}
	for _, rt := range req.Topics {
		to := txnTopicOut{Name: rt.Name, Partitions: []txnPartOut{}}
		for _, p := range rt.Partitions {
			c := code
			if c == errNone {
				if tp := h.topics[rt.Name]; tp == nil || p < 0 || int(p) >= len(tp.parts) {
					c = errUnknownTopic
				}
			}
			if c == errNone {
				t.begin()
				if t.parts == nil {
					t.parts = map[string]map[int32]bool{}
				}
				if t.parts[rt.Name] == nil {
					t.parts[rt.Name] = map[int32]bool{}
				}
				t.parts[rt.Name][p] = true
			}
			to.Partitions = append(to.Partitions, txnPartOut{Partition: p, Error: c})
		}
		out = append(out, to)
	}
	return map[string]any{"topics": out}, nil
}

func (h *Host) addOffsetsToTxn(raw json.RawMessage) (any, error) {
	var req struct {
		txnReq
		GroupID string `json:"groupId"`
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	t, code := h.checkTxn(req.TransactionalID, req.ProducerID, req.ProducerEpoch)
	if code == errNone {
		t.begin()
		if t.offsets == nil {
			t.offsets = map[string]map[string]map[int32]commit{}
		}
		if t.offsets[req.GroupID] == nil {
			t.offsets[req.GroupID] = map[string]map[int32]commit{}
		}
	}
	return map[string]any{"error": code}, nil
}

func (h *Host) endTxn(raw json.RawMessage) (any, error) {
	var req struct {
		txnReq
		Committed bool `json:"committed"`
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	t, code := h.checkTxn(req.TransactionalID, req.ProducerID, req.ProducerEpoch)
	if code == errNone {
		if !t.ongoing {
			code = errInvalidTxnState
		} else {
			h.endTxnLocked(t, req.Committed)
		}
	}
	return map[string]any{"error": code}, nil
}

func (h *Host) txnOffsetCommit(nodeID int, raw json.RawMessage) (any, error) {
	var req struct {
		txnReq
		GroupID string `json:"groupId"`
		Topics  []struct {
			Name       string `json:"name"`
			Partitions []struct {
				Partition int32   `json:"partition"`
				Offset    int64   `json:"offset"`
				Metadata  *string `json:"metadata"`
			} `json:"partitions"`
		} `json:"topics"`
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	t, code := h.checkTxn(req.TransactionalID, req.ProducerID, req.ProducerEpoch)
	switch {
	case h.coordinator(req.GroupID) != nodeID:
		code = errNotCoordinator
	case code == errNone && t.offsets[req.GroupID] == nil: // no AddOffsetsToTxn
		code = errInvalidTxnState
	}
	out := []txnTopicOut{}
	for _, rt := range req.Topics {
		to := txnTopicOut{Name: rt.Name, Partitions: []txnPartOut{}}
		for _, p := range rt.Partitions {
			if code == errNone {
				staged := t.offsets[req.GroupID]
				if staged[rt.Name] == nil {
					staged[rt.Name] = map[int32]commit{}
				}
				staged[rt.Name][p.Partition] = commit{offset: p.Offset, metadata: p.Metadata}
			}
			to.Partitions = append(to.Partitions, txnPartOut{Partition: p.Partition, Error: code})
		}
		out = append(out, to)
	}
	return map[string]any{"topics": out}, nil
}

// pendingOffset reports whether an open transaction stages an offset for a
// group's partition; mu must be held.
func (h *Host) pendingOffset(groupID, name string, p int32) bool {
	for _, t := range h.txns {
		if _, ok := t.offsets[groupID][name][p]; ok && t.ongoing {
			return true
		}
	}
	return false
}

// TxnState reports a transactional id's producer id, epoch and whether a
// transaction is open (ok false for an unknown id).
func (h *Host) TxnState(id string) (pid int64, epoch int16, ongoing, ok bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	t := h.txns[id]
	if t == nil {
		return 0, 0, false, false
	}
	return t.pid, t.epoch, t.ongoing, true
}

// LastStable is a partition's last stable offset.
func (h *Host) LastStable(name string, p int32) int64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.topics[name].parts[p].lso()
}

// ---------- describeTransactions, listTransactions ----------

// stateName is Kafka's name for t's coordinator state; mu must be held.
func (t *txn) stateName() string {
	if t.ongoing {
		return "Ongoing"
	}
	return t.state
}

func (h *Host) describeTransactions(nodeID int, raw json.RawMessage) (any, error) {
	var req struct {
		TransactionalIDs []string `json:"transactionalIds"`
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	type topicOut struct {
		Name       string  `json:"name"`
		Partitions []int32 `json:"partitions"`
	}
	out := []map[string]any{}
	for _, id := range req.TransactionalIDs {
		s := map[string]any{"transactionalId": id, "error": errNone, "transactionState": "", "transactionTimeoutMs": 0,
			"transactionStartTimeMs": 0, "producerId": 0, "producerEpoch": 0, "topics": []topicOut{}}
		t := h.txns[id]
		switch {
		case h.coordinator(id) != nodeID:
			s["error"] = errNotCoordinator
		case t == nil:
			s["error"] = errTxnIDNotFound
		default:
			topics := []topicOut{}
			for name, parts := range t.parts {
				to := topicOut{Name: name}
				for p := range parts {
					to.Partitions = append(to.Partitions, p)
				}
				slices.Sort(to.Partitions)
				topics = append(topics, to)
			}
			sort.Slice(topics, func(i, j int) bool { return topics[i].Name < topics[j].Name })
			s["transactionState"], s["transactionTimeoutMs"], s["transactionStartTimeMs"] = t.stateName(), t.timeoutMs, t.startMs
			s["producerId"], s["producerEpoch"], s["topics"] = t.pid, t.epoch, topics
		}
		out = append(out, s)
	}
	return map[string]any{"transactionStates": out}, nil
}

// listTransactions lists the transactional ids nodeID coordinates, filtered
// as Kafka's TransactionStateManager does.
func (h *Host) listTransactions(nodeID int, raw json.RawMessage) (any, error) {
	var req struct {
		StateFilters      []string `json:"stateFilters"`
		ProducerIDFilters []int64  `json:"producerIdFilters"`
		DurationFilterMs  int64    `json:"durationFilterMs"`
		Pattern           *string  `json:"transactionalIdPattern"`
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	var re *regexp.Regexp
	if req.Pattern != nil && *req.Pattern != "" {
		var err error
		if re, err = regexp.Compile("^(?:" + *req.Pattern + ")$"); err != nil {
			return map[string]any{"error": errInvalidRegex, "unknownStateFilters": []string{}, "transactionStates": []any{}}, nil
		}
	}
	known := map[string]bool{"Empty": true, "Ongoing": true, "PrepareCommit": true, "PrepareAbort": true,
		"CompleteCommit": true, "CompleteAbort": true, "PrepareEpochFence": true, "Dead": true}
	unknown := []string{}
	for _, f := range req.StateFilters {
		if !known[f] {
			unknown = append(unknown, f)
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	now := time.Now().UnixMilli()
	type stateOut struct {
		TransactionalID  string `json:"transactionalId"`
		ProducerID       int64  `json:"producerId"`
		TransactionState string `json:"transactionState"`
	}
	out := []stateOut{}
	for id, t := range h.txns {
		switch {
		case h.coordinator(id) != nodeID:
		case len(req.ProducerIDFilters) > 0 && !slices.Contains(req.ProducerIDFilters, t.pid):
		case len(req.StateFilters) > 0 && !slices.Contains(req.StateFilters, t.stateName()):
		case req.DurationFilterMs >= 0 && now-t.startMs <= req.DurationFilterMs:
		case re != nil && !re.MatchString(id):
		default:
			out = append(out, stateOut{id, t.pid, t.stateName()})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].TransactionalID < out[j].TransactionalID })
	return map[string]any{"error": errNone, "unknownStateFilters": unknown, "transactionStates": out}, nil
}

// ---------- describeProducers, writeTxnMarkers ----------

// describeProducers answers a replica's active producers per partition: the
// idempotent and transactional producers with a sequence there, and each
// open transaction's first offset; 3 for an unknown partition, 6 off its
// replicas.
func (h *Host) describeProducers(nodeID int, raw json.RawMessage) (any, error) {
	var req struct {
		Topics []struct {
			Name       string  `json:"name"`
			Partitions []int32 `json:"partitions"`
		} `json:"topics"`
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	topics := []map[string]any{}
	for _, rt := range req.Topics {
		parts := []map[string]any{}
		for _, p := range rt.Partitions {
			t, ok := h.topics[rt.Name]
			if !ok || p < 0 || int(p) >= len(t.parts) {
				parts = append(parts, map[string]any{"partition": p, "error": errUnknownTopic, "activeProducers": []any{}})
				continue
			}
			part := t.parts[p]
			if !slices.Contains(part.replicas, nodeID) {
				parts = append(parts, map[string]any{"partition": p, "error": errNotLeader, "activeProducers": []any{}})
				continue
			}
			pids := map[int64]bool{}
			for k := range h.seqs {
				if k.topic == rt.Name && k.part == p {
					pids[k.pid] = true
				}
			}
			for pid := range part.open {
				pids[pid] = true
			}
			ids := make([]int64, 0, len(pids))
			for pid := range pids {
				ids = append(ids, pid)
			}
			slices.Sort(ids)
			active := []map[string]any{}
			for _, pid := range ids {
				lastSeq := int32(-1)
				if st := h.seqs[seqKey{pid, rt.Name, p}]; st != nil && len(st.batches) > 0 {
					b := st.batches[len(st.batches)-1]
					lastSeq = b.baseSeq + int32(b.count) - 1
				}
				var lastTs int64 = -1
				for _, r := range part.records {
					if r.txnPID == pid {
						lastTs = r.Timestamp
					}
				}
				start, open := part.open[pid]
				if !open {
					start = -1
				}
				active = append(active, map[string]any{
					"producerId": pid, "producerEpoch": h.producers[pid], "lastSequence": lastSeq,
					"lastTimestamp": lastTs, "coordinatorEpoch": -1, "currentTxnStartOffset": start,
				})
			}
			parts = append(parts, map[string]any{"partition": p, "error": errNone, "activeProducers": active})
		}
		topics = append(topics, map[string]any{"name": rt.Name, "partitions": parts})
	}
	return map[string]any{"topics": topics}, nil
}

// writeTxnMarkers writes an admin's markers on the partition leader: an
// abort marks the producer's open transaction there aborted, a commit
// commits it, and either leaves the partition (the LSO moves on); 3 for an
// unknown partition, 6 off its leader, 47 for an epoch below the producer's.
// The coordinator's state is not touched, as in Kafka.
func (h *Host) writeTxnMarkers(nodeID int, raw json.RawMessage) (any, error) {
	var req struct {
		Markers []struct {
			ProducerID    int64 `json:"producerId"`
			ProducerEpoch int16 `json:"producerEpoch"`
			Committed     bool  `json:"committed"`
			Topics        []struct {
				Name       string  `json:"name"`
				Partitions []int32 `json:"partitions"`
			} `json:"topics"`
		} `json:"markers"`
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	markers := []map[string]any{}
	for _, m := range req.Markers {
		topics := []map[string]any{}
		for _, rt := range m.Topics {
			parts := []map[string]any{}
			for _, p := range rt.Partitions {
				part, code := h.lookup(rt.Name, p, nodeID)
				if code == errNone && m.ProducerEpoch < h.producers[m.ProducerID] {
					code = errInvalidEpoch
				}
				if code == errNone {
					if first, ok := part.open[m.ProducerID]; ok {
						if !m.Committed {
							for i := range part.records {
								if part.records[i].Offset >= first && part.records[i].txnPID == m.ProducerID {
									part.records[i].aborted = true
								}
							}
						}
						delete(part.open, m.ProducerID)
					}
				}
				parts = append(parts, map[string]any{"partition": p, "error": code})
			}
			topics = append(topics, map[string]any{"name": rt.Name, "partitions": parts})
		}
		markers = append(markers, map[string]any{"producerId": m.ProducerID, "topics": topics})
	}
	h.wake()
	return map[string]any{"markers": markers}, nil
}
