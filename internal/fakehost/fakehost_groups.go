package fakehost

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"slices"
	"sort"
	"strconv"
)

// Group, producer-id and admin handlers (docs/protocol-v4.md). Groups are
// kept as small as the e2e tests need: one member at a time, rebalanced at
// once (a join makes the joiner the only member and the leader of a new
// generation), assignments echoed from the leader's sync, offsets stored per
// group, topic and partition.

const (
	errCoordinatorUnavailable = 15
	errNotCoordinator         = 16
	errIllegalGeneration      = 22
	errInconsistentProtocol   = 23
	errUnknownMember          = 25
	errTopicExists            = 36
	errInvalidPartitions      = 37
	errInvalidReplication     = 38
	errMemberIDRequired       = 79
)

type member struct {
	metadata   []byte
	assignment []byte
}

type commit struct {
	offset   int64
	metadata *string
}

type group struct {
	generation int32
	protocol   string
	leader     string
	members    map[string]*member
	offsets    map[string]map[int32]commit // topic -> partition -> commit
	// KIP-848 (fakehost_consumer_group.go): a consumer group's generation is
	// its member's epoch.
	consumer   bool
	subscribed []string
}

// groupFor returns a group, creating it empty; mu must be held.
func (h *Host) groupFor(id string) *group {
	g := h.groups[id]
	if g == nil {
		g = &group{members: map[string]*member{}, offsets: map[string]map[int32]commit{}}
		h.groups[id] = g
	}
	return g
}

// coordinator is the alive broker at fnv1a32(groupID) % aliveCount of the
// alive brokers sorted by nodeId, or -1 with none alive; mu must be held.
func (h *Host) coordinator(groupID string) int {
	alive := h.aliveSorted()
	if len(alive) == 0 {
		return -1
	}
	f := fnv.New32a()
	f.Write([]byte(groupID))
	return alive[f.Sum32()%uint32(len(alive))]
}

// rack is a broker's rack: rack-a for node 1, rack-b for 2, rack-c for 3.
func rack(nodeID int) string { return "rack-" + string(rune('a'+nodeID-1)) }

// ---------- initProducerId ----------

func (h *Host) initProducerID(raw json.RawMessage) (any, error) {
	var req struct {
		TransactionalID      *string `json:"transactionalId"`
		TransactionTimeoutMs int32   `json:"transactionTimeoutMs"`
		ProducerID           int64   `json:"producerId"`
		ProducerEpoch        int16   `json:"producerEpoch"`
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	fail := func(code int) map[string]any {
		return map[string]any{"error": code, "producerId": -1, "producerEpoch": -1}
	}
	if req.TransactionalID != nil {
		if h.gateway { // the Iggy gateway: a transactional id is 35
			return fail(errUnsupportedVersion), nil
		}
		return h.initTxnProducer(*req.TransactionalID, req.TransactionTimeoutMs), nil
	}
	if req.ProducerID >= 0 { // epoch bump of an existing id
		cur, ok := h.producers[req.ProducerID]
		if !ok || cur != req.ProducerEpoch {
			return fail(errInvalidEpoch), nil
		}
		h.producers[req.ProducerID] = cur + 1
		return map[string]any{"error": errNone, "producerId": req.ProducerID, "producerEpoch": cur + 1}, nil
	}
	id := h.nextPID
	h.nextPID++
	h.producers[id] = 0
	return map[string]any{"error": errNone, "producerId": id, "producerEpoch": 0}, nil
}

// ---------- findCoordinator ----------

func (h *Host) findCoordinator(raw json.RawMessage) (any, error) {
	var req struct {
		KeyType int8     `json:"keyType"`
		Keys    []string `json:"keys"`
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	type coordOut struct {
		Key    string `json:"key"`
		Error  int    `json:"error"`
		NodeID int    `json:"nodeId"`
		Host   string `json:"host"`
		Port   int    `json:"port"`
	}
	out := []coordOut{}
	for _, k := range req.Keys {
		if h.gateway && req.KeyType == 1 { // the Iggy gateway: no transaction coordinator
			out = append(out, coordOut{Key: k, Error: errTxnIDAuthFailed, NodeID: -1, Port: -1})
			continue
		}
		node := h.coordinator(k)
		if req.KeyType > 1 || node < 0 { // groups (0) and transactions (1) alike
			out = append(out, coordOut{Key: k, Error: errCoordinatorUnavailable, NodeID: -1, Port: -1})
			continue
		}
		out = append(out, coordOut{Key: k, NodeID: node, Host: "127.0.0.1", Port: h.basePort + node - 1})
	}
	return map[string]any{"coordinators": out}, nil
}

// ---------- joinGroup ----------

func (h *Host) joinGroup(connID string, nodeID int, raw json.RawMessage) (any, error) {
	var req struct {
		GroupID         string  `json:"groupId"`
		MemberID        string  `json:"memberId"`
		GroupInstanceID *string `json:"groupInstanceId"`
		Protocols       []struct {
			Name     string `json:"name"`
			Metadata []byte `json:"metadata"`
		} `json:"protocols"`
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	type memberOut struct {
		MemberID        string  `json:"memberId"`
		GroupInstanceID *string `json:"groupInstanceId"`
		Metadata        []byte  `json:"metadata"`
	}
	type joinOut struct {
		Error        int         `json:"error"`
		GenerationID int32       `json:"generationId"`
		ProtocolName *string     `json:"protocolName"`
		Leader       string      `json:"leader"`
		MemberID     string      `json:"memberId"`
		Members      []memberOut `json:"members"`
	}
	fail := func(code int, memberID string) joinOut {
		return joinOut{Error: code, GenerationID: -1, MemberID: memberID, Members: []memberOut{}}
	}
	switch {
	case h.coordinator(req.GroupID) != nodeID:
		return fail(errNotCoordinator, req.MemberID), nil
	case req.MemberID == "": // as a v4+ broker: hand out an id, the client joins again
		h.nextMember++
		return fail(errMemberIDRequired, "m-"+connID+"-"+strconv.Itoa(h.nextMember)), nil
	case len(req.Protocols) == 0:
		return fail(errInconsistentProtocol, req.MemberID), nil
	}
	// Single-member model: the joiner is the only member and the leader.
	g := h.groupFor(req.GroupID)
	g.consumer = false
	g.generation++
	g.protocol = req.Protocols[0].Name
	g.leader = req.MemberID
	g.members = map[string]*member{req.MemberID: {metadata: req.Protocols[0].Metadata}}
	proto := g.protocol
	return joinOut{
		GenerationID: g.generation, ProtocolName: &proto, Leader: g.leader, MemberID: req.MemberID,
		Members: []memberOut{{MemberID: req.MemberID, GroupInstanceID: req.GroupInstanceID, Metadata: req.Protocols[0].Metadata}},
	}, nil
}

// checkMember answers 16 off the coordinator, 25 for an unknown member and
// 22 for a stale generation (113 STALE_MEMBER_EPOCH in a consumer group);
// mu must be held.
func (h *Host) checkMember(nodeID int, groupID, memberID string, generation int32) (*group, int) {
	if h.coordinator(groupID) != nodeID {
		return nil, errNotCoordinator
	}
	g := h.groups[groupID]
	if g == nil || g.members[memberID] == nil {
		return nil, errUnknownMember
	}
	if generation != g.generation {
		if g.consumer {
			return nil, errStaleMemberEpoch
		}
		return nil, errIllegalGeneration
	}
	return g, errNone
}

// ---------- syncGroup ----------

func (h *Host) syncGroup(nodeID int, raw json.RawMessage) (any, error) {
	var req struct {
		GroupID      string `json:"groupId"`
		GenerationID int32  `json:"generationId"`
		MemberID     string `json:"memberId"`
		Assignments  []struct {
			MemberID   string `json:"memberId"`
			Assignment []byte `json:"assignment"`
		} `json:"assignments"`
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	g, code := h.checkMember(nodeID, req.GroupID, req.MemberID, req.GenerationID)
	if code != errNone {
		return map[string]any{"error": code, "protocolName": nil, "assignment": []byte{}}, nil
	}
	if req.MemberID == g.leader {
		for _, a := range req.Assignments {
			if m := g.members[a.MemberID]; m != nil {
				m.assignment = a.Assignment
			}
		}
	}
	assignment := g.members[req.MemberID].assignment
	if assignment == nil {
		assignment = []byte{}
	}
	return map[string]any{"error": errNone, "protocolName": g.protocol, "assignment": assignment}, nil
}

// ---------- heartbeat ----------

func (h *Host) heartbeat(nodeID int, raw json.RawMessage) (any, error) {
	var req struct {
		GroupID      string `json:"groupId"`
		GenerationID int32  `json:"generationId"`
		MemberID     string `json:"memberId"`
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	_, code := h.checkMember(nodeID, req.GroupID, req.MemberID, req.GenerationID)
	return map[string]any{"error": code}, nil
}

// ---------- leaveGroup ----------

func (h *Host) leaveGroup(raw json.RawMessage) (any, error) {
	var req struct {
		GroupID string `json:"groupId"`
		Members []struct {
			MemberID string `json:"memberId"`
		} `json:"members"`
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	type memberOut struct {
		MemberID string `json:"memberId"`
		Error    int    `json:"error"`
	}
	out := []memberOut{}
	g := h.groups[req.GroupID]
	for _, m := range req.Members {
		code := errUnknownMember
		if g != nil && g.members[m.MemberID] != nil {
			delete(g.members, m.MemberID)
			code = errNone
		}
		out = append(out, memberOut{MemberID: m.MemberID, Error: code})
	}
	return map[string]any{"error": errNone, "members": out}, nil
}

// ---------- offsetCommit ----------

func (h *Host) offsetCommit(nodeID int, raw json.RawMessage) (any, error) {
	var req struct {
		GroupID      string `json:"groupId"`
		GenerationID int32  `json:"generationId"`
		MemberID     string `json:"memberId"`
		Topics       []struct {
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
	var g *group
	code := errNone
	switch {
	case h.coordinator(req.GroupID) != nodeID:
		code = errNotCoordinator
	case req.GenerationID == -1 && req.MemberID == "": // simple commit
		g = h.groupFor(req.GroupID)
		if len(g.members) > 0 {
			code = errUnknownMember
		}
	default:
		g, code = h.checkMember(nodeID, req.GroupID, req.MemberID, req.GenerationID)
	}
	type partOut struct {
		Partition int32 `json:"partition"`
		Error     int   `json:"error"`
	}
	type topicOut struct {
		Name       string    `json:"name"`
		Partitions []partOut `json:"partitions"`
	}
	out := []topicOut{}
	for _, t := range req.Topics {
		to := topicOut{Name: t.Name, Partitions: []partOut{}}
		for _, p := range t.Partitions {
			if code == errNone {
				if g.offsets[t.Name] == nil {
					g.offsets[t.Name] = map[int32]commit{}
				}
				g.offsets[t.Name][p.Partition] = commit{offset: p.Offset, metadata: p.Metadata}
			}
			to.Partitions = append(to.Partitions, partOut{Partition: p.Partition, Error: code})
		}
		out = append(out, to)
	}
	return map[string]any{"topics": out}, nil
}

// ---------- offsetFetch ----------

func (h *Host) offsetFetch(raw json.RawMessage) (any, error) {
	var req struct {
		RequireStable bool `json:"requireStable"`
		Groups        []struct {
			GroupID     string  `json:"groupId"`
			MemberID    *string `json:"memberId"`    // v9+
			MemberEpoch *int32  `json:"memberEpoch"` // v9+
			Topics      *[]struct {
				Name       string  `json:"name"`
				Partitions []int32 `json:"partitions"`
			} `json:"topics"` // null = every committed partition
		} `json:"groups"`
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	type partOut struct {
		Partition int32   `json:"partition"`
		Offset    int64   `json:"offset"`
		Metadata  *string `json:"metadata"`
		Error     int     `json:"error"`
	}
	type topicOut struct {
		Name       string    `json:"name"`
		Partitions []partOut `json:"partitions"`
	}
	type groupOut struct {
		GroupID string     `json:"groupId"`
		Error   int        `json:"error"`
		Topics  []topicOut `json:"topics"`
	}
	out := []groupOut{}
	for _, rg := range req.Groups {
		offsets := map[string]map[int32]commit{}
		if g := h.groups[rg.GroupID]; g != nil {
			offsets = g.offsets
		}
		answer := func(name string, p int32) partOut {
			if req.RequireStable && h.pendingOffset(rg.GroupID, name, p) {
				return partOut{Partition: p, Offset: -1, Error: errUnstableOffsetCommit}
			}
			if c, ok := offsets[name][p]; ok {
				return partOut{Partition: p, Offset: c.offset, Metadata: c.metadata}
			}
			return partOut{Partition: p, Offset: -1}
		}
		gro := groupOut{GroupID: rg.GroupID, Topics: []topicOut{}}
		// A consumer group member's fetch names it and its epoch (v9+).
		if g := h.groups[rg.GroupID]; g != nil && g.consumer && rg.MemberID != nil {
			switch {
			case g.members[*rg.MemberID] == nil:
				gro.Error = errUnknownMember
			case rg.MemberEpoch == nil || *rg.MemberEpoch != g.generation:
				gro.Error = errStaleMemberEpoch
			}
			if gro.Error != errNone {
				out = append(out, gro)
				continue
			}
		}
		if rg.Topics == nil {
			names := make([]string, 0, len(offsets))
			for n := range offsets {
				names = append(names, n)
			}
			sort.Strings(names)
			for _, n := range names {
				to := topicOut{Name: n, Partitions: []partOut{}}
				parts := make([]int32, 0, len(offsets[n]))
				for p := range offsets[n] {
					parts = append(parts, p)
				}
				sort.Slice(parts, func(i, j int) bool { return parts[i] < parts[j] })
				for _, p := range parts {
					to.Partitions = append(to.Partitions, answer(n, p))
				}
				gro.Topics = append(gro.Topics, to)
			}
		} else {
			for _, t := range *rg.Topics {
				to := topicOut{Name: t.Name, Partitions: []partOut{}}
				for _, p := range t.Partitions {
					to.Partitions = append(to.Partitions, answer(t.Name, p))
				}
				gro.Topics = append(gro.Topics, to)
			}
		}
		out = append(out, gro)
	}
	return map[string]any{"groups": out}, nil
}

// ---------- createTopics ----------

// topicDefaults are the topic configs the fake host models, with Kafka's
// defaults; createTopics may set them, other names are ignored.
var topicDefaults = []struct{ name, value string }{
	{"cleanup.policy", "delete"},
	{"retention.ms", "604800000"},
	{"min.insync.replicas", "1"},
}

func (h *Host) createTopics(raw json.RawMessage) (any, error) {
	var req struct {
		ValidateOnly bool `json:"validateOnly"`
		Topics       []struct {
			Name              string `json:"name"`
			NumPartitions     int    `json:"numPartitions"`
			ReplicationFactor int    `json:"replicationFactor"`
			Configs           []struct {
				Name  string  `json:"name"`
				Value *string `json:"value"`
			} `json:"configs"`
		} `json:"topics"`
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	type topicOut struct {
		Name              string  `json:"name"`
		Error             int     `json:"error"`
		Message           *string `json:"message"`
		TopicID           string  `json:"topicId"`
		NumPartitions     int     `json:"numPartitions"`
		ReplicationFactor int     `json:"replicationFactor"`
	}
	out := []topicOut{}
	alive := len(h.aliveSorted())
	for _, t := range req.Topics {
		parts, rf := t.NumPartitions, t.ReplicationFactor
		if parts == -1 {
			parts = 1
		}
		if rf == -1 {
			rf = h.defaultRF()
		}
		to := topicOut{Name: t.Name}
		fail := func(code int, msg string) {
			to.Error, to.Message = code, &msg
		}
		switch {
		case h.topics[t.Name] != nil:
			fail(errTopicExists, fmt.Sprintf("Topic '%s' already exists.", t.Name))
		case parts < 1:
			fail(errInvalidPartitions, "Number of partitions must be at least 1.")
		case rf < 1 || rf > alive:
			fail(errInvalidReplication, fmt.Sprintf("Replication factor: %d larger than available brokers: %d.", rf, alive))
		}
		if to.Error == errNone {
			to.TopicID, to.NumPartitions, to.ReplicationFactor = TopicID(t.Name), parts, rf
			if !req.ValidateOnly {
				configs := map[string]string{}
				for _, c := range t.Configs {
					for _, d := range topicDefaults {
						if c.Name == d.name && c.Value != nil {
							configs[c.Name] = *c.Value
						}
					}
				}
				h.createTopic(t.Name, parts, rf, configs)
			}
		}
		out = append(out, to)
	}
	return map[string]any{"topics": out}, nil
}

// ---------- describeConfigs ----------

type configOut struct {
	Name        string  `json:"name"`
	Value       *string `json:"value"`
	ReadOnly    bool    `json:"readOnly"`
	IsDefault   bool    `json:"isDefault"`
	IsSensitive bool    `json:"isSensitive"`
}

func (h *Host) describeConfigs(raw json.RawMessage) (any, error) {
	var req struct {
		Resources []struct {
			Type        int8     `json:"type"`
			Name        string   `json:"name"`
			ConfigNames []string `json:"configNames"` // null = all
		} `json:"resources"`
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	type resourceOut struct {
		Type    int8        `json:"type"`
		Name    string      `json:"name"`
		Error   int         `json:"error"`
		Message *string     `json:"message,omitempty"`
		Configs []configOut `json:"configs"`
	}
	out := []resourceOut{}
	for _, r := range req.Resources {
		ro := resourceOut{Type: r.Type, Name: r.Name, Configs: []configOut{}}
		var all []configOut
		switch r.Type {
		case 2: // topic
			t := h.topics[r.Name]
			if t == nil {
				ro.Error = errUnknownTopic
				break
			}
			for _, d := range topicDefaults {
				v, set := t.configs[d.name]
				if !set {
					v = d.value
				}
				all = append(all, configOut{Name: d.name, Value: &v, IsDefault: !set})
			}
		case 4: // broker
			id, err := strconv.Atoi(r.Name)
			if err != nil || id < 1 || id > 3 {
				ro.Error = errUnknownTopic
				msg := "Unknown broker " + r.Name
				ro.Message = &msg
				break
			}
			rk, drf, minISR := rack(id), strconv.Itoa(h.defaultRF()), "1"
			all = []configOut{
				{Name: "broker.rack", Value: &rk, ReadOnly: true},
				{Name: "default.replication.factor", Value: &drf, ReadOnly: true},
				{Name: "min.insync.replicas", Value: &minISR, ReadOnly: true, IsDefault: true},
			}
		default:
			ro.Error = errUnknownTopic
		}
		for _, c := range all {
			if r.ConfigNames == nil || slices.Contains(r.ConfigNames, c.Name) {
				ro.Configs = append(ro.Configs, c)
			}
		}
		out = append(out, ro)
	}
	return map[string]any{"resources": out}, nil
}

// ---------- describeCluster ----------

func (h *Host) describeCluster() (any, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	type brokerOut struct {
		NodeID int    `json:"nodeId"`
		Host   string `json:"host"`
		Port   int    `json:"port"`
		Rack   string `json:"rack"`
	}
	brokers := []brokerOut{}
	controller := -1
	for _, id := range h.aliveSorted() {
		brokers = append(brokers, brokerOut{NodeID: id, Host: "127.0.0.1", Port: h.basePort + id - 1, Rack: rack(id)})
		if controller < 0 {
			controller = id
		}
	}
	return map[string]any{"error": errNone, "clusterId": "monedula-sim", "controllerId": controller, "brokers": brokers}, nil
}
