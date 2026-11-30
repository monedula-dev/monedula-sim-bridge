package relay

import (
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Cluster views for admin UIs (docs/protocol-v4.md): ConsumerGroupDescribe
// (KIP-848 groups), DescribeLogDirs (disk usage) and DescribeQuorum (the KRaft
// controller quorum; admin UIs detect KRaft by it). On a host timeout or no
// host: ConsumerGroupDescribe groups get 15 COORDINATOR_NOT_AVAILABLE, the
// other two 7 REQUEST_TIMED_OUT.

// ---------- ConsumerGroupDescribe ----------

type cgAssignment struct {
	TopicID    string  `json:"topicId"`
	TopicName  string  `json:"topicName"`
	Partitions []int32 `json:"partitions"`
}

type cgMember struct {
	MemberID             string   `json:"memberId"`
	InstanceID           *string  `json:"instanceId"`
	RackID               *string  `json:"rackId"`
	MemberEpoch          int32    `json:"memberEpoch"`
	ClientID             string   `json:"clientId"`
	ClientHost           string   `json:"clientHost"`
	SubscribedTopicNames []string `json:"subscribedTopicNames"`
	// SubscribedTopicRegex is the member's server-side regex; absent: none.
	SubscribedTopicRegex *string        `json:"subscribedTopicRegex"`
	Assignment           []cgAssignment `json:"assignment"`
	TargetAssignment     []cgAssignment `json:"targetAssignment"`
	// MemberType is 0 for a classic-protocol member of a consumer group
	// (online migration), 1 for a consumer-protocol one; absent means 1.
	MemberType *int8 `json:"memberType"`
}

type cgGroup struct {
	hostError
	GroupID         string     `json:"groupId"`
	GroupState      string     `json:"groupState"`
	GroupEpoch      int32      `json:"groupEpoch"`
	AssignmentEpoch int32      `json:"assignmentEpoch"`
	AssignorName    string     `json:"assignorName"`
	Members         []cgMember `json:"members"`
}

func (r *Relay) cgAssignment(list []cgAssignment) kmsg.Assignment {
	a := kmsg.NewAssignment()
	for _, t := range list {
		tp := kmsg.NewAssignmentTopicPartition()
		tp.Topic, tp.Partitions = t.TopicName, nonNilInt32(t.Partitions)
		if id, ok := parseUUID(t.TopicID); ok {
			tp.TopicID = id
			r.learn(t.TopicName, id)
		}
		a.TopicPartitions = append(a.TopicPartitions, tp)
	}
	return a
}

func nonNilInt32(v []int32) []int32 {
	if v == nil {
		return []int32{}
	}
	return v
}

func (r *Relay) consumerGroupDescribe(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrConsumerGroupDescribeRequest()
	if err := h.read(req, body); err != nil {
		return nil, false, err
	}
	var ans struct {
		Groups []cgGroup `json:"groups"`
	}
	ok, err := h.ask("consumerGroupDescribe", defaultTimeout, describeGroupsBody{nonNilStrings(req.Groups)}, &ans)
	if err != nil {
		return nil, false, err
	}
	answered := map[string]cgGroup{}
	if ok {
		for _, g := range ans.Groups {
			answered[g.GroupID] = g
		}
	}
	resp := newResponse(h, kmsg.NewPtrConsumerGroupDescribeResponse())
	for _, id := range req.Groups {
		rg := kmsg.NewConsumerGroupDescribeResponseGroup()
		rg.Group = id
		g, found := answered[id]
		if !found {
			rg.ErrorCode = errCoordinatorNotAvailable
			resp.Groups = append(resp.Groups, rg)
			continue
		}
		rg.ErrorCode, rg.ErrorMessage = g.Error, g.Message
		rg.State, rg.Epoch, rg.AssignmentEpoch, rg.AssignorName = g.GroupState, g.GroupEpoch, g.AssignmentEpoch, g.AssignorName
		for _, m := range g.Members {
			rm := kmsg.NewConsumerGroupDescribeResponseGroupMember()
			rm.MemberID, rm.InstanceID, rm.RackID, rm.MemberEpoch = m.MemberID, m.InstanceID, m.RackID, m.MemberEpoch
			rm.ClientID, rm.ClientHost, rm.SubscribedTopics = m.ClientID, m.ClientHost, nonNilStrings(m.SubscribedTopicNames)
			rm.SubscribedTopicRegex = m.SubscribedTopicRegex
			rm.Assignment, rm.TargetAssignment = r.cgAssignment(m.Assignment), r.cgAssignment(m.TargetAssignment)
			rm.MemberType = 1 // consumer protocol (KIP-1099); v1+ only
			if m.MemberType != nil {
				rm.MemberType = *m.MemberType
			}
			rg.Members = append(rg.Members, rm)
		}
		resp.Groups = append(resp.Groups, rg)
	}
	return reply(resp)
}

// ---------- DescribeLogDirs ----------

type logDirsBody struct {
	Topics []logDirsTopic `json:"topics"`
}

type logDirsTopic struct {
	Topic      string  `json:"topic"`
	Partitions []int32 `json:"partitions"`
}

type logDirsAnswer struct {
	hostError
	Results []struct {
		hostError
		LogDir string `json:"logDir"`
		Topics []struct {
			Name       string `json:"name"`
			Partitions []struct {
				Partition int32 `json:"partition"`
				Size      int64 `json:"size"`
				OffsetLag int64 `json:"offsetLag"`
			} `json:"partitions"`
		} `json:"topics"`
	} `json:"results"`
}

func (r *Relay) describeLogDirs(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrDescribeLogDirsRequest()
	if err := h.read(req, body); err != nil {
		return nil, false, err
	}
	// A null topic list (all partitions) stays null in the JSON.
	var out struct {
		Topics []logDirsTopic `json:"topics"`
	}
	if req.Topics != nil {
		out.Topics = []logDirsTopic{}
		for _, t := range req.Topics {
			out.Topics = append(out.Topics, logDirsTopic{t.Topic, nonNilInt32(t.Partitions)})
		}
	}
	var ans logDirsAnswer
	ok, err := h.ask("describeLogDirs", defaultTimeout, out, &ans)
	if err != nil {
		return nil, false, err
	}
	resp := newResponse(h, kmsg.NewPtrDescribeLogDirsResponse())
	if !ok {
		resp.ErrorCode = errRequestTimedOut
		return reply(resp)
	}
	resp.ErrorCode = ans.Error
	for _, d := range ans.Results {
		rd := kmsg.NewDescribeLogDirsResponseDir()
		rd.ErrorCode, rd.Dir = d.Error, d.LogDir
		for _, t := range d.Topics {
			rt := kmsg.NewDescribeLogDirsResponseDirTopic()
			rt.Topic = t.Name
			for _, p := range t.Partitions {
				rp := kmsg.NewDescribeLogDirsResponseDirTopicPartition()
				rp.Partition, rp.Size, rp.OffsetLag = p.Partition, p.Size, p.OffsetLag
				rt.Partitions = append(rt.Partitions, rp)
			}
			rd.Topics = append(rd.Topics, rt)
		}
		resp.Dirs = append(resp.Dirs, rd)
	}
	return reply(resp)
}

// ---------- DescribeQuorum ----------

type quorumBody struct {
	Topics []quorumTopic `json:"topics"`
}

type quorumTopic struct {
	TopicName  string  `json:"topicName"`
	Partitions []int32 `json:"partitions"`
}

type quorumReplica struct {
	ReplicaID    int32 `json:"replicaId"`
	LogEndOffset int64 `json:"logEndOffset"`
}

type quorumAnswer struct {
	hostError
	Topics []struct {
		TopicName  string `json:"topicName"`
		Partitions []struct {
			hostError
			Partition     int32           `json:"partition"`
			LeaderID      int32           `json:"leaderId"`
			LeaderEpoch   int32           `json:"leaderEpoch"`
			HighWatermark int64           `json:"highWatermark"`
			CurrentVoters []quorumReplica `json:"currentVoters"`
			Observers     []quorumReplica `json:"observers"`
		} `json:"partitions"`
	} `json:"topics"`
}

// replicaStates maps the host's replicas; directory ids and fetch timestamps
// are not modeled (zero id, -1 timestamps).
func replicaStates(list []quorumReplica) []kmsg.DescribeQuorumResponseTopicPartitionReplicaState {
	out := []kmsg.DescribeQuorumResponseTopicPartitionReplicaState{}
	for _, q := range list {
		rs := kmsg.NewDescribeQuorumResponseTopicPartitionReplicaState()
		rs.ReplicaID, rs.LogEndOffset = q.ReplicaID, q.LogEndOffset
		out = append(out, rs)
	}
	return out
}

func (r *Relay) describeQuorum(h *hostCall, body []byte) ([]byte, bool, error) {
	req := kmsg.NewPtrDescribeQuorumRequest()
	if err := h.read(req, body); err != nil {
		return nil, false, err
	}
	out := quorumBody{Topics: []quorumTopic{}}
	for _, t := range req.Topics {
		qt := quorumTopic{TopicName: t.Topic, Partitions: []int32{}}
		for _, p := range t.Partitions {
			qt.Partitions = append(qt.Partitions, p.Partition)
		}
		out.Topics = append(out.Topics, qt)
	}
	var ans quorumAnswer
	ok, err := h.ask("describeQuorum", defaultTimeout, out, &ans)
	if err != nil {
		return nil, false, err
	}
	resp := newResponse(h, kmsg.NewPtrDescribeQuorumResponse())
	if !ok {
		resp.ErrorCode = errRequestTimedOut
		return reply(resp)
	}
	resp.ErrorCode, resp.ErrorMessage = ans.Error, ans.Message
	if h.version < 2 {
		logDropped(ans.hostError, "describeQuorum", "node %d", h.conn.NodeID)
	}
	nodes := map[int32]bool{}
	for _, t := range ans.Topics {
		rt := kmsg.NewDescribeQuorumResponseTopic()
		rt.Topic = t.TopicName
		for _, p := range t.Partitions {
			rp := kmsg.NewDescribeQuorumResponseTopicPartition()
			rp.Partition, rp.ErrorCode, rp.ErrorMessage = p.Partition, p.Error, p.Message
			rp.LeaderID, rp.LeaderEpoch, rp.HighWatermark = p.LeaderID, p.LeaderEpoch, p.HighWatermark
			rp.CurrentVoters, rp.Observers = replicaStates(p.CurrentVoters), replicaStates(p.Observers)
			for _, v := range p.CurrentVoters {
				nodes[v.ReplicaID] = true
			}
			rt.Partitions = append(rt.Partitions, rp)
		}
		resp.Topics = append(resp.Topics, rt)
	}
	// v2 lists the voters' endpoints; the simulated controllers have none the
	// bridge listens on, so each voter is listed with no listeners.
	for _, t := range resp.Topics {
		for _, p := range t.Partitions {
			for _, v := range p.CurrentVoters {
				if nodes[v.ReplicaID] {
					n := kmsg.NewDescribeQuorumResponseNode()
					n.NodeID = v.ReplicaID
					resp.Nodes = append(resp.Nodes, n)
					delete(nodes, v.ReplicaID)
				}
			}
		}
	}
	return reply(resp)
}
