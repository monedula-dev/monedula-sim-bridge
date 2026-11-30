package fakehost

import (
	"encoding/json"
	"sort"
	"strconv"
)

// KIP-848 consumer groups (docs/protocol-v4.md consumerGroupHeartbeat), as
// small as the e2e tests need: like the classic groups here, one member at a
// time. A join (epoch 0) makes the joiner the only member at the next group
// epoch with every partition of its subscribed topics; a heartbeat at the
// member's epoch keeps it; epoch -1 or -2 leaves. The group shares the
// classic group's id, offsets and generation field (the member epoch), so
// offsetCommit checks a consumer member's epoch and answers 113 for a stale
// one. With SetConsumerProtocol(false) every heartbeat answers 35, as a
// setup without KIP-848 does.

const (
	errUnsupportedVersion = 35
	errInvalidRequest     = 42
	errFencedMemberEpoch  = 110
	errStaleMemberEpoch   = 113
)

// heartbeatIntervalMs is what the fake host asks clients to heartbeat at:
// short, so tests reconcile fast.
const heartbeatIntervalMs = 250

// SetConsumerProtocol turns the consumer group protocol on (the default) or
// off; off, every consumerGroupHeartbeat answers 35 UNSUPPORTED_VERSION.
func (h *Host) SetConsumerProtocol(on bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.no848 = !on
}

type cgTopicPartitions struct {
	TopicID    string  `json:"topicId"`
	Partitions []int32 `json:"partitions"`
}

func (h *Host) consumerGroupHeartbeat(connID string, nodeID int, raw json.RawMessage) (any, error) {
	var req struct {
		GroupID              string              `json:"groupId"`
		MemberID             string              `json:"memberId"`
		MemberEpoch          int32               `json:"memberEpoch"`
		SubscribedTopicNames []string            `json:"subscribedTopicNames"`
		SubscribedTopicRegex *string             `json:"subscribedTopicRegex"`
		TopicPartitions      []cgTopicPartitions `json:"topicPartitions"`
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	fail := func(code int, msg string) map[string]any {
		out := map[string]any{"error": code, "memberId": nil, "memberEpoch": 0, "heartbeatIntervalMs": 0, "assignment": nil}
		if msg != "" {
			out["message"] = msg
		}
		return out
	}
	if h.no848 {
		return fail(errUnsupportedVersion, "The fake host does not support the consumer group protocol."), nil
	}
	if h.coordinator(req.GroupID) != nodeID {
		return fail(errNotCoordinator, ""), nil
	}
	if req.SubscribedTopicRegex != nil {
		return fail(errInvalidRequest, "SubscribedTopicRegex is not supported."), nil
	}
	g := h.groupFor(req.GroupID)
	memberID := req.MemberID
	switch {
	case req.MemberEpoch < 0: // leave
		if g.members[memberID] == nil {
			return fail(errUnknownMember, ""), nil
		}
		delete(g.members, memberID)
		return map[string]any{"error": errNone, "memberId": memberID, "memberEpoch": req.MemberEpoch, "heartbeatIntervalMs": 0, "assignment": nil}, nil
	case req.MemberEpoch == 0: // join: the joiner is the only member
		if memberID == "" {
			h.nextMember++
			memberID = "m-" + connID + "-" + strconv.Itoa(h.nextMember)
		}
		g.consumer = true
		g.generation++
		g.subscribed = req.SubscribedTopicNames
		g.members = map[string]*member{memberID: {}}
	default:
		if g.members[memberID] == nil {
			return fail(errUnknownMember, ""), nil
		}
		if req.MemberEpoch != g.generation {
			return fail(errFencedMemberEpoch, ""), nil
		}
		if req.TopicPartitions == nil { // nothing changed: no assignment
			return map[string]any{"error": errNone, "memberId": memberID, "memberEpoch": g.generation, "heartbeatIntervalMs": heartbeatIntervalMs, "assignment": nil}, nil
		}
	}
	names := append([]string(nil), g.subscribed...)
	sort.Strings(names)
	assigned := []cgTopicPartitions{}
	for _, n := range names {
		t := h.topics[n]
		if t == nil {
			continue
		}
		tp := cgTopicPartitions{TopicID: t.id, Partitions: []int32{}}
		for i := range t.parts {
			tp.Partitions = append(tp.Partitions, int32(i))
		}
		assigned = append(assigned, tp)
	}
	return map[string]any{
		"error": errNone, "memberId": memberID, "memberEpoch": g.generation, "heartbeatIntervalMs": heartbeatIntervalMs,
		"assignment": map[string]any{"topicPartitions": assigned},
	}, nil
}
