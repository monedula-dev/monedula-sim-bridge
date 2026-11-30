package relay

import (
	"fmt"
	"log"

	"github.com/twmb/franz-go/pkg/kmsg"
)

// KIP-848 consumer groups (docs/protocol-v4.md): ConsumerGroupHeartbeat,
// relayed as consumerGroupHeartbeat. The host answers on arrival (it never
// parks a heartbeat), so the default timeout applies. On a host timeout or
// no host the answer is 15 COORDINATOR_NOT_AVAILABLE with no member fields,
// which a client retries after looking the coordinator up again, keeping its
// member id and epoch.
//
// Topics travel as their ids in canonical UUID form both ways: a heartbeat
// names owned partitions by topic id only, and the host maps ids to names
// (every topic id is stable per name, topicId.ts).

type cgTopicPartitions struct {
	TopicID    string  `json:"topicId"`
	Partitions []int32 `json:"partitions"`
}

type cgHeartbeatBody struct {
	GroupID              string              `json:"groupId"`
	MemberID             string              `json:"memberId"`
	MemberEpoch          int32               `json:"memberEpoch"`
	InstanceID           *string             `json:"instanceId"`
	RackID               *string             `json:"rackId"`
	RebalanceTimeoutMs   int32               `json:"rebalanceTimeoutMs"`
	SubscribedTopicNames []string            `json:"subscribedTopicNames"` // null = unchanged
	SubscribedTopicRegex *string             `json:"subscribedTopicRegex"` // v1+; null = unchanged
	ServerAssignor       *string             `json:"serverAssignor"`       // null = unchanged
	TopicPartitions      []cgTopicPartitions `json:"topicPartitions"`      // null = unchanged
}

type cgHeartbeatAnswer struct {
	hostError
	MemberID            *string `json:"memberId"`
	MemberEpoch         int32   `json:"memberEpoch"`
	HeartbeatIntervalMs int32   `json:"heartbeatIntervalMs"`
	Assignment          *struct {
		TopicPartitions []cgTopicPartitions `json:"topicPartitions"`
	} `json:"assignment"` // null = unchanged
}

// uuidString is the canonical 8-4-4-4-12 form of a topic id.
func uuidString(id [16]byte) string {
	return fmt.Sprintf("%x-%x-%x-%x-%x", id[0:4], id[4:6], id[6:8], id[8:10], id[10:16])
}

func (r *Relay) consumerGroupHeartbeat(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrConsumerGroupHeartbeatRequest()
	if err := h.read(req, body); err != nil {
		return nil, false, err
	}
	out := cgHeartbeatBody{
		GroupID: req.Group, MemberID: req.MemberID, MemberEpoch: req.MemberEpoch,
		InstanceID: req.InstanceID, RackID: req.RackID, RebalanceTimeoutMs: req.RebalanceTimeoutMillis,
		SubscribedTopicNames: req.SubscribedTopicNames, SubscribedTopicRegex: req.SubscribedTopicRegex,
		ServerAssignor: req.ServerAssignor,
	}
	if req.Topics != nil {
		out.TopicPartitions = []cgTopicPartitions{}
		for _, t := range req.Topics {
			out.TopicPartitions = append(out.TopicPartitions, cgTopicPartitions{TopicID: uuidString(t.TopicID), Partitions: nonNilInt32(t.Partitions)})
		}
	}
	var ans cgHeartbeatAnswer
	ok, err := h.ask("consumerGroupHeartbeat", defaultTimeout, out, &ans)
	if err != nil {
		return nil, false, err
	}
	var assigned []kmsg.ConsumerGroupHeartbeatResponseAssignmentTopic
	if ok && ans.Assignment != nil {
		assigned = []kmsg.ConsumerGroupHeartbeatResponseAssignmentTopic{}
		for _, t := range ans.Assignment.TopicPartitions {
			id, valid := parseUUID(t.TopicID)
			if !valid {
				// An assignment the client cannot read is no answer.
				log.Printf("relay: consumerGroupHeartbeat %s: host answered topic id %q", req.Group, t.TopicID)
				ok = false
				break
			}
			at := kmsg.NewConsumerGroupHeartbeatResponseAssignmentTopic()
			at.TopicID, at.Partitions = id, nonNilInt32(t.Partitions)
			assigned = append(assigned, at)
		}
	}
	if !ok {
		ans, assigned = cgHeartbeatAnswer{hostError: hostError{Error: errCoordinatorNotAvailable}}, nil
	}
	resp := newResponse(h, kmsg.NewPtrConsumerGroupHeartbeatResponse())
	resp.ErrorCode, resp.ErrorMessage = ans.Error, ans.Message
	resp.MemberID, resp.MemberEpoch, resp.HeartbeatIntervalMillis = ans.MemberID, ans.MemberEpoch, ans.HeartbeatIntervalMs
	if assigned != nil {
		a := kmsg.NewConsumerGroupHeartbeatResponseAssignment()
		a.Topics = assigned
		resp.Assignment = &a
	}
	return reply(resp)
}
