package relay

import (
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kmsg"
)

// ---------- ConsumerGroupHeartbeat (protocol v4, KIP-848) ----------

func TestUUIDStringRoundTrips(t *testing.T) {
	if got := uuidString(ordersID); got != ordersUUID {
		t.Fatalf("uuidString = %s", got)
	}
	if id, ok := parseUUID(uuidString(paymID)); !ok || id != paymID {
		t.Fatalf("round trip %x %v", id, ok)
	}
}

func TestConsumerGroupHeartbeatJoin(t *testing.T) {
	for _, v := range []int16{0, 1} {
		f := (&fakeHost{}).answer(`{"error":0,"memberId":"m1","memberEpoch":3,"heartbeatIntervalMs":5000,
			"assignment":{"topicPartitions":[{"topicId":"` + ordersUUID + `","partitions":[0,2]}]}}`)
		r := New(f)
		req := kmsg.NewPtrConsumerGroupHeartbeatRequest()
		req.Group, req.MemberID, req.MemberEpoch = "g1", "m1", 0
		req.RebalanceTimeoutMillis = 300000
		req.SubscribedTopicNames = []string{"orders"}
		req.Topics = []kmsg.ConsumerGroupHeartbeatRequestTopic{}
		b, _ := do(t, r, req, v)
		c := f.only(t)
		if c.msg.API != "consumerGroupHeartbeat" || c.timeout != 30*time.Second || c.msg.APIVersion != int(v) {
			t.Fatalf("v%d request %+v timeout %v", v, c.msg, c.timeout)
		}
		jsonEq(t, c.msg.Body, `{"groupId":"g1","memberId":"m1","memberEpoch":0,"instanceId":null,"rackId":null,
			"rebalanceTimeoutMs":300000,"subscribedTopicNames":["orders"],"subscribedTopicRegex":null,
			"serverAssignor":null,"topicPartitions":[]}`)
		resp := kmsg.NewPtrConsumerGroupHeartbeatResponse()
		decode(t, resp, v, b)
		if resp.ErrorCode != 0 || resp.MemberID == nil || *resp.MemberID != "m1" || resp.MemberEpoch != 3 || resp.HeartbeatIntervalMillis != 5000 {
			t.Fatalf("v%d resp %+v", v, resp)
		}
		a := resp.Assignment
		if a == nil || len(a.Topics) != 1 || a.Topics[0].TopicID != ordersID || len(a.Topics[0].Partitions) != 2 || a.Topics[0].Partitions[1] != 2 {
			t.Fatalf("v%d assignment %+v", v, a)
		}
	}
}

// A steady heartbeat: null fields stay null (unchanged), owned partitions go
// by topic id, and a null assignment stays null.
func TestConsumerGroupHeartbeatSteady(t *testing.T) {
	f := (&fakeHost{}).answer(`{"error":0,"memberId":"m1","memberEpoch":4,"heartbeatIntervalMs":5000,"assignment":null}`)
	r := New(f)
	req := kmsg.NewPtrConsumerGroupHeartbeatRequest()
	req.Group, req.MemberID, req.MemberEpoch = "g1", "m1", 4
	req.InstanceID, req.RackID, req.ServerAssignor = strp("i1"), strp("rack-a"), strp("range")
	owned := kmsg.NewConsumerGroupHeartbeatRequestTopic()
	owned.TopicID, owned.Partitions = ordersID, []int32{1}
	req.Topics = []kmsg.ConsumerGroupHeartbeatRequestTopic{owned}
	b, _ := do(t, r, req, 1)
	jsonEq(t, f.only(t).msg.Body, `{"groupId":"g1","memberId":"m1","memberEpoch":4,"instanceId":"i1","rackId":"rack-a",
		"rebalanceTimeoutMs":-1,"subscribedTopicNames":null,"subscribedTopicRegex":null,"serverAssignor":"range",
		"topicPartitions":[{"topicId":"`+ordersUUID+`","partitions":[1]}]}`)
	resp := kmsg.NewPtrConsumerGroupHeartbeatResponse()
	decode(t, resp, 1, b)
	if resp.ErrorCode != 0 || resp.MemberEpoch != 4 || resp.Assignment != nil {
		t.Fatalf("resp %+v", resp)
	}
}

func TestConsumerGroupHeartbeatErrorMessage(t *testing.T) {
	f := (&fakeHost{}).answer(`{"error":35,"message":"AutoMQ has no KIP-848","memberId":null,"memberEpoch":0,"heartbeatIntervalMs":0,"assignment":null}`)
	r := New(f)
	req := kmsg.NewPtrConsumerGroupHeartbeatRequest()
	req.Group, req.MemberID = "g1", "m1"
	b, _ := do(t, r, req, 1)
	resp := kmsg.NewPtrConsumerGroupHeartbeatResponse()
	decode(t, resp, 1, b)
	if resp.ErrorCode != 35 || resp.ErrorMessage == nil || *resp.ErrorMessage != "AutoMQ has no KIP-848" || resp.MemberID != nil {
		t.Fatalf("resp %+v", resp)
	}
}

func TestConsumerGroupHeartbeatFallback(t *testing.T) {
	for _, err := range fallbackErrs {
		r := New((&fakeHost{}).fail(err))
		req := kmsg.NewPtrConsumerGroupHeartbeatRequest()
		req.Group, req.MemberID, req.MemberEpoch = "g1", "m1", 5
		b, _ := do(t, r, req, 1)
		resp := kmsg.NewPtrConsumerGroupHeartbeatResponse()
		decode(t, resp, 1, b)
		if resp.ErrorCode != 15 || resp.MemberID != nil || resp.Assignment != nil {
			t.Fatalf("%v: %+v", err, resp)
		}
	}
}

// An assignment naming a topic id the client cannot read is no answer: 15,
// so the client keeps what it owns and asks again.
func TestConsumerGroupHeartbeatBadTopicIDFallsBack(t *testing.T) {
	f := (&fakeHost{}).answer(`{"error":0,"memberId":"m1","memberEpoch":3,"heartbeatIntervalMs":5000,
		"assignment":{"topicPartitions":[{"topicId":"orders","partitions":[0]}]}}`)
	r := New(f)
	req := kmsg.NewPtrConsumerGroupHeartbeatRequest()
	req.Group, req.MemberID, req.MemberEpoch = "g1", "m1", 3
	b, _ := do(t, r, req, 1)
	resp := kmsg.NewPtrConsumerGroupHeartbeatResponse()
	decode(t, resp, 1, b)
	if resp.ErrorCode != 15 || resp.Assignment != nil || resp.MemberEpoch != 0 {
		t.Fatalf("resp %+v", resp)
	}
}

// OffsetCommit v9+: the generation field is GenerationIdOrMemberEpoch, so a
// consumer member's epoch reaches the host as generationId, with its member id.
func TestOffsetCommitV9CarriesMemberEpoch(t *testing.T) {
	f := (&fakeHost{}).answer(`{"topics":[{"name":"orders","partitions":[{"partition":0,"error":113,"message":"stale"}]}]}`)
	r := New(f)
	req := commitReq(commitTopic("orders", [16]byte{}, 0))
	req.Generation, req.MemberID = 7, "m1"
	b, _ := do(t, r, req, 9)
	jsonEq(t, f.only(t).msg.Body, `{"groupId":"g1","generationId":7,"memberId":"m1","topics":[{"name":"orders","partitions":[{"partition":0,"offset":40,"metadata":null}]}]}`)
	resp := kmsg.NewPtrOffsetCommitResponse()
	decode(t, resp, 9, b)
	if resp.Topics[0].Partitions[0].ErrorCode != 113 {
		t.Fatalf("resp %+v", resp)
	}
}

// OffsetFetch v9+: each group carries the member id and epoch it came with;
// below v9 neither is sent.
func TestOffsetFetchV9MemberFields(t *testing.T) {
	f := (&fakeHost{}).answer(`{"groups":[{"groupId":"g1","error":113,"message":"stale","topics":[]}]}`)
	r := New(f)
	req := kmsg.NewPtrOffsetFetchRequest()
	g := kmsg.NewOffsetFetchRequestGroup()
	g.Group, g.MemberID, g.MemberEpoch = "g1", strp("m1"), 6
	rt := kmsg.NewOffsetFetchRequestGroupTopic()
	rt.Topic, rt.Partitions = "orders", []int32{0}
	g.Topics = []kmsg.OffsetFetchRequestGroupTopic{rt}
	req.Groups = []kmsg.OffsetFetchRequestGroup{g}
	b, _ := do(t, r, req, 9)
	jsonEq(t, f.only(t).msg.Body, `{"requireStable":false,"groups":[{"groupId":"g1","memberId":"m1","memberEpoch":6,"topics":[{"name":"orders","partitions":[0]}]}]}`)
	resp := kmsg.NewPtrOffsetFetchResponse()
	decode(t, resp, 9, b)
	if len(resp.Groups) != 1 || resp.Groups[0].ErrorCode != 113 {
		t.Fatalf("resp %+v", resp)
	}

	f = (&fakeHost{}).answer(`{"groups":[{"groupId":"g1","error":0,"topics":[]}]}`)
	r = New(f)
	do(t, r, req, 8)
	jsonEq(t, f.only(t).msg.Body, `{"requireStable":false,"groups":[{"groupId":"g1","topics":[{"name":"orders","partitions":[0]}]}]}`)
}
