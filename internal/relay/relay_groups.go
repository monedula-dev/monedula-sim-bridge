package relay

import (
	"time"

	"github.com/twmb/franz-go/pkg/kmsg"
)

// Group, offset and producer-id APIs (docs/protocol-v4.md). On a host
// timeout or no host every error code these responses carry is 15
// COORDINATOR_NOT_AVAILABLE, which clients retry after looking up the
// coordinator again.

// namedTopic is the contract's {"name":..,"partitions":[..]} shape.
type namedTopic[P any] struct {
	Name       string `json:"name"`
	Partitions []P    `json:"partitions"`
}

func msDuration(ms int32) time.Duration {
	if ms < 0 {
		ms = 0
	}
	return time.Duration(ms) * time.Millisecond
}

// ---------- InitProducerId ----------

type initProducerIDBody struct {
	TransactionalID      *string `json:"transactionalId"`
	TransactionTimeoutMs int32   `json:"transactionTimeoutMs"`
	ProducerID           int64   `json:"producerId"`
	ProducerEpoch        int16   `json:"producerEpoch"`
}

type initProducerIDAnswer struct {
	hostError
	ProducerID    int64 `json:"producerId"`
	ProducerEpoch int16 `json:"producerEpoch"`
}

func (r *Relay) initProducerID(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrInitProducerIDRequest()
	if err := h.read(req, body); err != nil {
		return nil, false, err
	}
	out := initProducerIDBody{TransactionalID: req.TransactionalID, TransactionTimeoutMs: req.TransactionTimeoutMillis, ProducerID: -1, ProducerEpoch: -1}
	if h.version >= 3 {
		out.ProducerID, out.ProducerEpoch = req.ProducerID, req.ProducerEpoch
	}
	var ans initProducerIDAnswer
	ok, err := h.ask("initProducerId", defaultTimeout, out, &ans)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		ans = initProducerIDAnswer{hostError: hostError{Error: errCoordinatorNotAvailable}, ProducerID: -1, ProducerEpoch: -1}
	}
	tid := "(no transactional id)"
	if req.TransactionalID != nil {
		tid = *req.TransactionalID
	}
	logDropped(ans.hostError, "initProducerId", "%s", tid)
	resp := newResponse(h, kmsg.NewPtrInitProducerIDResponse())
	resp.ErrorCode, resp.ProducerID, resp.ProducerEpoch = ans.Error, ans.ProducerID, ans.ProducerEpoch
	return reply(resp)
}

// ---------- FindCoordinator ----------

type coordinatorAnswer struct {
	Key string `json:"key"`
	hostError
	NodeID int32  `json:"nodeId"`
	Host   string `json:"host"`
	Port   int32  `json:"port"`
}

func (r *Relay) findCoordinator(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrFindCoordinatorRequest()
	if err := h.read(req, body); err != nil {
		return nil, false, err
	}
	keys := req.CoordinatorKeys // v4+ batches keys
	if h.version < 4 {
		keys = []string{req.CoordinatorKey}
	}
	if keys == nil {
		keys = []string{}
	}
	var ans struct {
		Coordinators []coordinatorAnswer `json:"coordinators"`
	}
	ok, err := h.ask("findCoordinator", defaultTimeout, map[string]any{"keyType": req.CoordinatorType, "keys": keys}, &ans)
	if err != nil {
		return nil, false, err
	}
	got := map[string]coordinatorAnswer{}
	if ok {
		for _, c := range ans.Coordinators {
			got[c.Key] = c
		}
	}
	// A key the host left out gets the fallback, like a missing answer.
	find := func(k string) coordinatorAnswer {
		if c, ok := got[k]; ok {
			return c
		}
		return coordinatorAnswer{Key: k, hostError: hostError{Error: errCoordinatorNotAvailable}, NodeID: -1, Port: -1}
	}

	resp := newResponse(h, kmsg.NewPtrFindCoordinatorResponse())
	if h.version < 4 {
		c := find(req.CoordinatorKey)
		if h.version == 0 { // the message field is v1+
			logDropped(c.hostError, "findCoordinator", "%s", c.Key)
		}
		resp.ErrorCode, resp.ErrorMessage, resp.NodeID, resp.Host, resp.Port = c.Error, c.Message, c.NodeID, c.Host, c.Port
		return reply(resp)
	}
	for _, k := range keys {
		c := find(k)
		rc := kmsg.NewFindCoordinatorResponseCoordinator()
		rc.Key, rc.ErrorCode, rc.ErrorMessage, rc.NodeID, rc.Host, rc.Port = k, c.Error, c.Message, c.NodeID, c.Host, c.Port
		resp.Coordinators = append(resp.Coordinators, rc)
	}
	return reply(resp)
}

// ---------- JoinGroup ----------

type joinProtocol struct {
	Name     string `json:"name"`
	Metadata []byte `json:"metadata"`
}

type joinBody struct {
	GroupID            string         `json:"groupId"`
	SessionTimeoutMs   int32          `json:"sessionTimeoutMs"`
	RebalanceTimeoutMs int32          `json:"rebalanceTimeoutMs"`
	MemberID           string         `json:"memberId"`
	GroupInstanceID    *string        `json:"groupInstanceId"`
	ProtocolType       string         `json:"protocolType"`
	Protocols          []joinProtocol `json:"protocols"`
}

type joinAnswer struct {
	hostError
	GenerationID int32   `json:"generationId"`
	ProtocolName *string `json:"protocolName"`
	Leader       string  `json:"leader"`
	MemberID     string  `json:"memberId"`
	// SkipAssignment (v9+): a static leader that rejoined a stable group
	// gets the members but must not assign again (Kafka's
	// updateStaticMemberThenRebalanceOrCompleteJoin).
	SkipAssignment bool `json:"skipAssignment,omitempty"`
	Members        []struct {
		MemberID        string  `json:"memberId"`
		GroupInstanceID *string `json:"groupInstanceId"`
		Metadata        []byte  `json:"metadata"`
	} `json:"members"`
}

func (r *Relay) joinGroup(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrJoinGroupRequest()
	if err := h.read(req, body); err != nil {
		return nil, false, err
	}
	rebalance := req.RebalanceTimeoutMillis
	if h.version == 0 { // v0 has no rebalance timeout; Kafka uses the session timeout
		rebalance = req.SessionTimeoutMillis
	}
	r.mu.Lock()
	r.sessions[h.conn.ConnID] = msDuration(req.SessionTimeoutMillis)
	r.mu.Unlock()

	out := joinBody{GroupID: req.Group, SessionTimeoutMs: req.SessionTimeoutMillis, RebalanceTimeoutMs: rebalance,
		MemberID: req.MemberID, GroupInstanceID: req.InstanceID, ProtocolType: req.ProtocolType, Protocols: []joinProtocol{}}
	for _, p := range req.Protocols {
		out.Protocols = append(out.Protocols, joinProtocol{Name: p.Name, Metadata: p.Metadata})
	}
	// Review Focus 1: the host parks a join for up to the rebalance timeout.
	ans, err := r.askJoin(h, rebalance, out)
	if err != nil {
		return nil, false, err
	}
	// M1-R15: below v4 a broker assigns the id and goes on; an old client
	// may not know 79. Join once more with the host's id.
	if h.version < 4 && req.MemberID == "" && ans.Error == errMemberIDRequired && ans.MemberID != "" {
		out.MemberID = ans.MemberID
		if ans, err = r.askJoin(h, rebalance, out); err != nil {
			return nil, false, err
		}
	}
	logDropped(ans.hostError, "joinGroup", "%s", req.Group)

	resp := newResponse(h, kmsg.NewPtrJoinGroupResponse())
	resp.ErrorCode, resp.Generation, resp.Protocol, resp.LeaderID, resp.MemberID = ans.Error, ans.GenerationID, ans.ProtocolName, ans.Leader, ans.MemberID
	resp.SkipAssignment = ans.SkipAssignment && h.version >= 9
	if ans.Error == 0 {
		resp.ProtocolType = kmsg.StringPtr(req.ProtocolType) // v7+; the group's type is the members' type
	}
	for _, m := range ans.Members {
		rm := kmsg.NewJoinGroupResponseMember()
		rm.MemberID, rm.InstanceID, rm.ProtocolMetadata = m.MemberID, m.GroupInstanceID, m.Metadata
		resp.Members = append(resp.Members, rm)
	}
	return reply(resp)
}

// askJoin sends one join; the fallback is 15 with the member id sent.
func (r *Relay) askJoin(h *hostCall, rebalance int32, out joinBody) (joinAnswer, error) {
	var ans joinAnswer
	ok, err := h.ask("joinGroup", msDuration(rebalance)+5*time.Second, out, &ans)
	if err != nil {
		return joinAnswer{}, err
	}
	if !ok {
		ans = joinAnswer{hostError: hostError{Error: errCoordinatorNotAvailable}, GenerationID: -1, MemberID: out.MemberID}
	}
	return ans, nil
}

// ---------- SyncGroup ----------

type syncAssignment struct {
	MemberID   string `json:"memberId"`
	Assignment []byte `json:"assignment"`
}

type syncBody struct {
	GroupID      string `json:"groupId"`
	GenerationID int32  `json:"generationId"`
	MemberID     string `json:"memberId"`
	// GroupInstanceID (v3+): a static member's group.instance.id, which the
	// coordinator checks against the member id (FENCED_INSTANCE_ID).
	GroupInstanceID *string          `json:"groupInstanceId,omitempty"`
	Assignments     []syncAssignment `json:"assignments"`
}

type syncAnswer struct {
	hostError
	ProtocolName *string `json:"protocolName"`
	Assignment   []byte  `json:"assignment"`
}

// syncTimeout is the session timeout of the connection's last join plus 5 s,
// else the default.
func (r *Relay) syncTimeout(connID string) time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	if s, ok := r.sessions[connID]; ok {
		return s + 5*time.Second
	}
	return defaultTimeout
}

func (r *Relay) syncGroup(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrSyncGroupRequest()
	if err := h.read(req, body); err != nil {
		return nil, false, err
	}
	out := syncBody{GroupID: req.Group, GenerationID: req.Generation, MemberID: req.MemberID, GroupInstanceID: req.InstanceID, Assignments: []syncAssignment{}}
	for _, a := range req.GroupAssignment {
		out.Assignments = append(out.Assignments, syncAssignment{MemberID: a.MemberID, Assignment: a.MemberAssignment})
	}
	var ans syncAnswer
	ok, err := h.ask("syncGroup", r.syncTimeout(h.conn.ConnID), out, &ans)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		ans = syncAnswer{hostError: hostError{Error: errCoordinatorNotAvailable}}
	}
	logDropped(ans.hostError, "syncGroup", "%s", req.Group)
	resp := newResponse(h, kmsg.NewPtrSyncGroupResponse())
	resp.ErrorCode, resp.MemberAssignment = ans.Error, ans.Assignment
	if ans.Error == 0 { // v5+: the host does not answer the type; echo the client's
		resp.ProtocolType, resp.Protocol = req.ProtocolType, ans.ProtocolName
		if resp.Protocol == nil {
			resp.Protocol = req.Protocol
		}
	}
	return reply(resp)
}

// ---------- Heartbeat ----------

type memberBody struct {
	GroupID      string `json:"groupId"`
	GenerationID int32  `json:"generationId"`
	MemberID     string `json:"memberId"`
	// GroupInstanceID (v3+), as for syncGroup.
	GroupInstanceID *string `json:"groupInstanceId,omitempty"`
}

func (r *Relay) heartbeat(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrHeartbeatRequest()
	if err := h.read(req, body); err != nil {
		return nil, false, err
	}
	var ans hostError
	ok, err := h.ask("heartbeat", defaultTimeout, memberBody{req.Group, req.Generation, req.MemberID, req.InstanceID}, &ans)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		ans = hostError{Error: errCoordinatorNotAvailable}
	}
	logDropped(ans, "heartbeat", "%s", req.Group)
	resp := newResponse(h, kmsg.NewPtrHeartbeatResponse())
	resp.ErrorCode = ans.Error
	return reply(resp)
}

// ---------- LeaveGroup ----------

type leaveMember struct {
	MemberID string `json:"memberId"`
	// GroupInstanceID (v3+): a static member leaves by it; with an empty
	// member id an admin removes the instance (Kafka's LeaveGroup API).
	GroupInstanceID *string `json:"groupInstanceId,omitempty"`
}

type leaveAnswer struct {
	hostError
	Members []struct {
		MemberID        string  `json:"memberId"`
		GroupInstanceID *string `json:"groupInstanceId"`
		hostError
	} `json:"members"`
}

func (r *Relay) leaveGroup(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrLeaveGroupRequest()
	if err := h.read(req, body); err != nil {
		return nil, false, err
	}
	members := []leaveMember{}
	if h.version < 3 {
		members = append(members, leaveMember{MemberID: req.MemberID})
	}
	for _, m := range req.Members { // v3+
		members = append(members, leaveMember{MemberID: m.MemberID, GroupInstanceID: m.InstanceID})
	}
	var ans leaveAnswer
	ok, err := h.ask("leaveGroup", defaultTimeout, map[string]any{"groupId": req.Group, "members": members}, &ans)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		ans = leaveAnswer{hostError: hostError{Error: errCoordinatorNotAvailable}}
	}
	logDropped(ans.hostError, "leaveGroup", "%s", req.Group)
	for _, m := range ans.Members {
		logDropped(m.hostError, "leaveGroup", "%s member %s", req.Group, m.MemberID)
	}
	// The host answers the members in the request's order; one it left out
	// gets the fallback code. Several may share a member id (an admin's
	// leave by instance ids sends none), so the instance id the host echoes
	// matches too (an answer without one matches by member id alone).
	sameInstance := func(answered, asked *string) bool {
		return answered == nil || (asked != nil && *answered == *asked)
	}
	memberErrAt := func(i int, id string, instance *string) int16 {
		if i < len(ans.Members) && ans.Members[i].MemberID == id && sameInstance(ans.Members[i].GroupInstanceID, instance) {
			return ans.Members[i].Error
		}
		for _, m := range ans.Members {
			if m.MemberID == id && sameInstance(m.GroupInstanceID, instance) {
				return m.Error
			}
		}
		return errCoordinatorNotAvailable
	}
	memberErr := func(id string) int16 { return memberErrAt(0, id, nil) }

	resp := newResponse(h, kmsg.NewPtrLeaveGroupResponse())
	resp.ErrorCode = ans.Error
	if h.version < 3 {
		// One member and only the top-level code: the member's error is it.
		if resp.ErrorCode == 0 {
			resp.ErrorCode = memberErr(req.MemberID)
		}
		return reply(resp)
	}
	for i, m := range req.Members {
		rm := kmsg.NewLeaveGroupResponseMember()
		rm.MemberID, rm.InstanceID, rm.ErrorCode = m.MemberID, m.InstanceID, memberErrAt(i, m.MemberID, m.InstanceID)
		resp.Members = append(resp.Members, rm)
	}
	return reply(resp)
}

// ---------- OffsetCommit ----------

type commitPartitionBody struct {
	Partition int32   `json:"partition"`
	Offset    int64   `json:"offset"`
	Metadata  *string `json:"metadata"`
}

type commitBody struct {
	GroupID      string `json:"groupId"`
	GenerationID int32  `json:"generationId"`
	MemberID     string `json:"memberId"`
	// GroupInstanceID (v7+), as for syncGroup.
	GroupInstanceID *string                           `json:"groupInstanceId,omitempty"`
	Topics          []namedTopic[commitPartitionBody] `json:"topics"`
}

type partitionError struct {
	Partition int32 `json:"partition"`
	hostError
}

func (r *Relay) offsetCommit(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrOffsetCommitRequest()
	if err := h.read(req, body); err != nil {
		return nil, false, err
	}
	byID := h.version >= 10 // M1-R4
	names := make([]string, len(req.Topics))
	known := make([]bool, len(req.Topics))
	out := commitBody{GroupID: req.Group, GenerationID: req.Generation, MemberID: req.MemberID, GroupInstanceID: req.InstanceID, Topics: []namedTopic[commitPartitionBody]{}}
	for ti, t := range req.Topics {
		names[ti], known[ti] = r.resolveTopic(t.Topic, t.TopicID, byID)
		if !known[ti] {
			continue
		}
		nt := namedTopic[commitPartitionBody]{Name: names[ti], Partitions: []commitPartitionBody{}}
		for _, p := range t.Partitions {
			nt.Partitions = append(nt.Partitions, commitPartitionBody{Partition: p.Partition, Offset: p.Offset, Metadata: p.Metadata})
		}
		out.Topics = append(out.Topics, nt)
	}
	var ans struct {
		Topics []namedTopic[partitionError] `json:"topics"`
	}
	ok, err := h.ask("offsetCommit", defaultTimeout, out, &ans)
	if err != nil {
		return nil, false, err
	}
	answered := map[tp]int16{}
	if ok {
		for _, at := range ans.Topics {
			for _, ap := range at.Partitions {
				answered[tp{at.Name, ap.Partition}] = ap.Error
				logDropped(ap.hostError, "offsetCommit", "%s %s/%d", req.Group, at.Name, ap.Partition)
			}
		}
	}

	resp := newResponse(h, kmsg.NewPtrOffsetCommitResponse())
	for ti, t := range req.Topics {
		rt := kmsg.NewOffsetCommitResponseTopic()
		rt.Topic, rt.TopicID = t.Topic, t.TopicID
		for _, p := range t.Partitions {
			rp := kmsg.NewOffsetCommitResponseTopicPartition()
			rp.Partition = p.Partition
			code, found := answered[tp{names[ti], p.Partition}]
			switch {
			case !known[ti]:
				rp.ErrorCode = errUnknownTopicID
			case found:
				rp.ErrorCode = code
			default:
				rp.ErrorCode = errCoordinatorNotAvailable // timeout, no host, or the host left it out
			}
			rt.Partitions = append(rt.Partitions, rp)
		}
		resp.Topics = append(resp.Topics, rt)
	}
	return reply(resp)
}

// ---------- OffsetFetch ----------

type offsetFetchGroupBody struct {
	GroupID string              `json:"groupId"`
	Topics  []namedTopic[int32] `json:"topics"` // null = all committed partitions
	// v9+ (KIP-848): the member asking and its epoch, null and -1 from an
	// admin client; absent below v9.
	MemberID    *string `json:"memberId,omitempty"`
	MemberEpoch *int32  `json:"memberEpoch,omitempty"`
}

type offsetAnswerPartition struct {
	Partition int32   `json:"partition"`
	Offset    int64   `json:"offset"`
	Metadata  *string `json:"metadata"`
	hostError
}

type offsetAnswerGroup struct {
	GroupID string `json:"groupId"`
	hostError
	Topics []namedTopic[offsetAnswerPartition] `json:"topics"`
}

// offsetTopicReq is one requested topic of one group, its name resolved.
type offsetTopicReq struct {
	name       string
	id         [16]byte
	known      bool
	partitions []int32
}

// offsetTopicResult is one topic of a group's response.
type offsetTopicResult struct {
	name  string
	id    [16]byte
	parts []offsetAnswerPartition
}

func (r *Relay) offsetFetch(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrOffsetFetchRequest()
	if err := h.read(req, body); err != nil {
		return nil, false, err
	}
	// Normalize the single-group (v1-v7) and batched (v8+) forms.
	type groupReq struct {
		id     string
		topics []offsetTopicReq // nil = all
		// v9+ member fields (KIP-848), forwarded as they came.
		memberID    *string
		memberEpoch int32
	}
	var groups []groupReq
	if h.version < 8 {
		g := groupReq{id: req.Group}
		if req.Topics != nil {
			g.topics = []offsetTopicReq{}
		}
		for _, t := range req.Topics {
			g.topics = append(g.topics, offsetTopicReq{name: t.Topic, known: true, partitions: t.Partitions})
		}
		groups = append(groups, g)
	}
	for _, rg := range req.Groups {
		g := groupReq{id: rg.Group, memberID: rg.MemberID, memberEpoch: rg.MemberEpoch}
		if rg.Topics != nil {
			g.topics = []offsetTopicReq{}
		}
		for _, t := range rg.Topics {
			name, known := r.resolveTopic(t.Topic, t.TopicID, h.version >= 10) // M1-R4
			g.topics = append(g.topics, offsetTopicReq{name: name, id: t.TopicID, known: known, partitions: t.Partitions})
		}
		groups = append(groups, g)
	}

	// RequireStable (v7+, protocol v4): a partition with offsets pending in
	// an open transaction answers 88 UNSTABLE_OFFSET_COMMIT.
	out := struct {
		RequireStable bool                   `json:"requireStable"`
		Groups        []offsetFetchGroupBody `json:"groups"`
	}{RequireStable: req.RequireStable, Groups: []offsetFetchGroupBody{}}
	for _, g := range groups {
		gb := offsetFetchGroupBody{GroupID: g.id}
		if h.version >= 9 {
			epoch := g.memberEpoch
			gb.MemberID, gb.MemberEpoch = g.memberID, &epoch
		}
		if g.topics != nil {
			gb.Topics = []namedTopic[int32]{}
		}
		for _, t := range g.topics {
			if t.known {
				gb.Topics = append(gb.Topics, namedTopic[int32]{Name: t.name, Partitions: nonNil(t.partitions)})
			}
		}
		out.Groups = append(out.Groups, gb)
	}
	var ans struct {
		Groups []offsetAnswerGroup `json:"groups"`
	}
	ok, err := h.ask("offsetFetch", defaultTimeout, out, &ans)
	if err != nil {
		return nil, false, err
	}
	answered := map[string]*offsetAnswerGroup{}
	if ok {
		for i := range ans.Groups {
			g := &ans.Groups[i]
			answered[g.GroupID] = g
			logDropped(g.hostError, "offsetFetch", "%s", g.GroupID)
			for _, at := range g.Topics {
				for _, ap := range at.Partitions {
					logDropped(ap.hostError, "offsetFetch", "%s %s/%d", g.GroupID, at.Name, ap.Partition)
				}
			}
		}
	}

	// result builds one group's error and topics.
	result := func(g groupReq) (int16, []offsetTopicResult) {
		a := answered[g.id]
		if a == nil { // timeout, no host, or the host left the group out
			a = &offsetAnswerGroup{GroupID: g.id, hostError: hostError{Error: errCoordinatorNotAvailable}}
		}
		// From v2 a group error is the group's code alone, with no topics, as
		// Kafka answers it (OffsetFetchResponse.groupError).
		if a.Error != 0 && h.version >= 2 {
			return a.Error, nil
		}
		var topics []offsetTopicResult
		if g.topics == nil {
			// All topics: the host's list; ids from the map, and a topic
			// with no known id cannot be named in v10 and is left out.
			for _, at := range a.Topics {
				id, hasID := r.idOf(at.Name)
				if h.version >= 10 && !hasID {
					continue
				}
				topics = append(topics, offsetTopicResult{name: at.Name, id: id, parts: at.Partitions})
			}
			return a.Error, topics
		}
		got := map[tp]offsetAnswerPartition{}
		for _, at := range a.Topics {
			for _, ap := range at.Partitions {
				got[tp{at.Name, ap.Partition}] = ap
			}
		}
		for _, t := range g.topics {
			res := offsetTopicResult{name: t.name, id: t.id}
			for _, p := range t.partitions {
				ap, found := got[tp{t.name, p}]
				switch {
				case !t.known:
					ap = offsetAnswerPartition{Partition: p, Offset: -1, hostError: hostError{Error: errUnknownTopicID}}
				case !found:
					// Not committed, or a group error, which v0-v1 can
					// only report per partition, as Kafka does.
					ap = offsetAnswerPartition{Partition: p, Offset: -1, hostError: hostError{Error: a.Error}}
				}
				res.parts = append(res.parts, ap)
			}
			topics = append(topics, res)
		}
		return a.Error, topics
	}

	resp := newResponse(h, kmsg.NewPtrOffsetFetchResponse())
	if h.version < 8 {
		code, topics := result(groups[0])
		resp.ErrorCode = code // v2+
		for _, t := range topics {
			rt := kmsg.NewOffsetFetchResponseTopic()
			rt.Topic = t.name
			for _, ap := range t.parts {
				rp := kmsg.NewOffsetFetchResponseTopicPartition()
				rp.Partition, rp.Offset, rp.LeaderEpoch, rp.Metadata, rp.ErrorCode = ap.Partition, ap.Offset, -1, ap.Metadata, ap.Error
				rt.Partitions = append(rt.Partitions, rp)
			}
			resp.Topics = append(resp.Topics, rt)
		}
		return reply(resp)
	}
	for _, g := range groups {
		code, topics := result(g)
		rg := kmsg.NewOffsetFetchResponseGroup()
		rg.Group, rg.ErrorCode = g.id, code
		for _, t := range topics {
			rt := kmsg.NewOffsetFetchResponseGroupTopic()
			rt.Topic, rt.TopicID = t.name, t.id
			for _, ap := range t.parts {
				rp := kmsg.NewOffsetFetchResponseGroupTopicPartition()
				rp.Partition, rp.Offset, rp.LeaderEpoch, rp.Metadata, rp.ErrorCode = ap.Partition, ap.Offset, -1, ap.Metadata, ap.Error
				rt.Partitions = append(rt.Partitions, rp)
			}
			rg.Topics = append(rg.Topics, rt)
		}
		resp.Groups = append(resp.Groups, rg)
	}
	return reply(resp)
}
