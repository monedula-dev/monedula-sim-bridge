package relay

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/hostlink"
)

// ---------- ConsumerGroupDescribe ----------

func TestConsumerGroupDescribe(t *testing.T) {
	const id = "0f8b1c2a-0000-4000-8000-000000000001"
	f := (&fakeHost{}).answer(`{"groups":[` +
		`{"groupId":"g1","error":0,"groupState":"Stable","groupEpoch":1,"assignmentEpoch":1,"assignorName":"uniform",` +
		`"members":[{"memberId":"m1","instanceId":null,"rackId":"rack-a","memberEpoch":1,"clientId":"m1","clientHost":"/127.0.0.1",` +
		`"subscribedTopicNames":["orders"],"assignment":[{"topicId":"` + id + `","topicName":"orders","partitions":[0,2]}],` +
		`"targetAssignment":[{"topicId":"` + id + `","topicName":"orders","partitions":[0,2]}]},` +
		`{"memberId":"m2","instanceId":null,"rackId":null,"memberEpoch":1,"clientId":"m2","clientHost":"/127.0.0.1",` +
		`"subscribedTopicNames":[],"subscribedTopicRegex":"orders-.*","assignment":[],"targetAssignment":[],"memberType":0}]},` +
		`{"groupId":"classic","error":69,"message":"Group classic is not a consumer group.","groupState":"","groupEpoch":-1,"assignmentEpoch":-1,"assignorName":"","members":[]}]}`)
	r := New(f)
	req := kmsg.NewPtrConsumerGroupDescribeRequest()
	req.Groups = []string{"g1", "classic", "missing"}
	b, _ := do(t, r, req, 1)
	if c := f.only(t); c.msg.API != "consumerGroupDescribe" {
		t.Fatalf("%+v", c.msg)
	}
	resp := kmsg.NewPtrConsumerGroupDescribeResponse()
	decode(t, resp, 1, b)
	g := resp.Groups[0]
	if g.ErrorCode != 0 || g.State != "Stable" || g.AssignorName != "uniform" || len(g.Members) != 2 {
		t.Fatalf("%+v", g)
	}
	m := g.Members[0]
	want, _ := parseUUID(id)
	if m.RackID == nil || *m.RackID != "rack-a" || len(m.Assignment.TopicPartitions) != 1 ||
		m.Assignment.TopicPartitions[0].TopicID != want || len(m.Assignment.TopicPartitions[0].Partitions) != 2 || m.MemberType != 1 {
		t.Fatalf("%+v", m)
	}
	// A classic member of a consumer group (online migration): memberType 0.
	if g.Members[1].MemberType != 0 || g.Members[1].SubscribedTopicRegex == nil || *g.Members[1].SubscribedTopicRegex != "orders-.*" ||
		g.Members[0].SubscribedTopicRegex != nil {
		t.Fatalf("classic member: %+v", g.Members[1])
	}
	if resp.Groups[1].ErrorCode != 69 || resp.Groups[2].ErrorCode != 15 {
		t.Fatalf("%+v %+v", resp.Groups[1], resp.Groups[2])
	}
}

// ---------- DescribeLogDirs ----------

func TestDescribeLogDirs(t *testing.T) {
	f := (&fakeHost{}).answer(`{"error":0,"results":[{"error":0,"logDir":"/var/kafka-logs","topics":[{"name":"orders","partitions":[{"partition":0,"size":4096,"offsetLag":1}]}]}]}`)
	r := New(f)
	req := kmsg.NewPtrDescribeLogDirsRequest()
	req.Topics = nil // all
	b, _ := do(t, r, req, 4)
	jsonEq(t, f.only(t).msg.Body, `{"topics":null}`)
	resp := kmsg.NewPtrDescribeLogDirsResponse()
	decode(t, resp, 4, b)
	if len(resp.Dirs) != 1 || resp.Dirs[0].Dir != "/var/kafka-logs" || resp.Dirs[0].TotalBytes != -1 ||
		resp.Dirs[0].Topics[0].Partitions[0].Size != 4096 || resp.Dirs[0].Topics[0].Partitions[0].OffsetLag != 1 {
		t.Fatalf("%+v", resp)
	}
	for _, err := range fallbackErrs {
		r := New((&fakeHost{}).fail(err))
		b, _ := do(t, r, kmsg.NewPtrDescribeLogDirsRequest(), 4)
		resp := kmsg.NewPtrDescribeLogDirsResponse()
		decode(t, resp, 4, b)
		if resp.ErrorCode != 7 {
			t.Fatalf("%v: %+v", err, resp)
		}
	}
}

// ---------- DescribeQuorum ----------

func TestDescribeQuorum(t *testing.T) {
	f := (&fakeHost{}).answer(`{"error":0,"topics":[{"topicName":"__cluster_metadata","partitions":[{"partition":0,"error":0,` +
		`"leaderId":1001,"leaderEpoch":2,"highWatermark":40,` +
		`"currentVoters":[{"replicaId":1001,"logEndOffset":40},{"replicaId":1002,"logEndOffset":39}],` +
		`"observers":[{"replicaId":1,"logEndOffset":40}]}]}]}`)
	r := New(f)
	req := kmsg.NewPtrDescribeQuorumRequest()
	rt := kmsg.NewDescribeQuorumRequestTopic()
	rt.Topic = "__cluster_metadata"
	rp := kmsg.NewDescribeQuorumRequestTopicPartition()
	rt.Partitions = append(rt.Partitions, rp)
	req.Topics = append(req.Topics, rt)
	b, _ := do(t, r, req, 2)
	jsonEq(t, f.only(t).msg.Body, `{"topics":[{"topicName":"__cluster_metadata","partitions":[0]}]}`)
	resp := kmsg.NewPtrDescribeQuorumResponse()
	decode(t, resp, 2, b)
	p := resp.Topics[0].Partitions[0]
	if p.LeaderID != 1001 || p.LeaderEpoch != 2 || p.HighWatermark != 40 || len(p.CurrentVoters) != 2 || len(p.Observers) != 1 {
		t.Fatalf("%+v", p)
	}
	if p.CurrentVoters[1].LastFetchTimestamp != -1 || len(resp.Nodes) != 2 {
		t.Fatalf("%+v nodes %+v", p.CurrentVoters[1], resp.Nodes)
	}
}

// ---------- writes ----------

func TestIncrementalAlterConfigsAndLegacy(t *testing.T) {
	f := (&fakeHost{}).answer(`{"resources":[{"type":2,"name":"orders","error":0},{"type":4,"name":"1","error":42,"message":"no broker config is dynamic"}]}`)
	r := New(f)
	req := kmsg.NewPtrIncrementalAlterConfigsRequest()
	res := kmsg.NewIncrementalAlterConfigsRequestResource()
	res.ResourceType, res.ResourceName = 2, "orders"
	c := kmsg.NewIncrementalAlterConfigsRequestResourceConfig()
	c.Name, c.Op, c.Value = "retention.ms", 0, strp("1000")
	res.Configs = append(res.Configs, c)
	b2 := kmsg.NewIncrementalAlterConfigsRequestResource()
	b2.ResourceType, b2.ResourceName = 4, "1"
	req.Resources = append(req.Resources, res, b2)
	out, _ := do(t, r, req, 1)
	jsonEq(t, f.only(t).msg.Body, `{"incremental":true,"validateOnly":false,"resources":[`+
		`{"type":2,"name":"orders","configs":[{"name":"retention.ms","value":"1000","op":0}]},{"type":4,"name":"1","configs":[]}]}`)
	resp := kmsg.NewPtrIncrementalAlterConfigsResponse()
	decode(t, resp, 1, out)
	if resp.Resources[0].ErrorCode != 0 || resp.Resources[1].ErrorCode != 42 || *resp.Resources[1].ErrorMessage != "no broker config is dynamic" {
		t.Fatalf("%+v", resp)
	}

	f2 := (&fakeHost{}).answer(`{"resources":[]}`)
	r2 := New(f2)
	legacy := kmsg.NewPtrAlterConfigsRequest()
	lr := kmsg.NewAlterConfigsRequestResource()
	lr.ResourceType, lr.ResourceName = 2, "orders"
	lc := kmsg.NewAlterConfigsRequestResourceConfig()
	lc.Name, lc.Value = "cleanup.policy", strp("compact")
	lr.Configs = append(lr.Configs, lc)
	legacy.Resources = append(legacy.Resources, lr)
	lout, _ := do(t, r2, legacy, 2)
	jsonEq(t, f2.only(t).msg.Body, `{"incremental":false,"validateOnly":false,"resources":[{"type":2,"name":"orders","configs":[{"name":"cleanup.policy","value":"compact","op":0}]}]}`)
	lresp := kmsg.NewPtrAlterConfigsResponse()
	decode(t, lresp, 2, lout)
	if lresp.Resources[0].ErrorCode != 7 { // left out by the host
		t.Fatalf("%+v", lresp)
	}
}

func TestCreatePartitionsAndDeleteGroups(t *testing.T) {
	f := (&fakeHost{}).answer(`{"topics":[{"name":"orders","error":37,"message":"only up"}]}`)
	r := New(f)
	req := kmsg.NewPtrCreatePartitionsRequest()
	tp := kmsg.NewCreatePartitionsRequestTopic()
	tp.Topic, tp.Count = "orders", 1
	req.Topics = append(req.Topics, tp)
	req.TimeoutMillis = 5000
	out, _ := do(t, r, req, 3)
	jsonEq(t, f.only(t).msg.Body, `{"timeoutMs":5000,"validateOnly":false,"topics":[{"name":"orders","count":1,"assignments":null}]}`)
	resp := kmsg.NewPtrCreatePartitionsResponse()
	decode(t, resp, 3, out)
	if resp.Topics[0].ErrorCode != 37 || *resp.Topics[0].ErrorMessage != "only up" {
		t.Fatalf("%+v", resp)
	}

	g := (&fakeHost{}).answer(`{"groups":[{"groupId":"g1","error":68,"message":"The group is not empty."}]}`)
	rg := New(g)
	dreq := kmsg.NewPtrDeleteGroupsRequest()
	dreq.Groups = []string{"g1", "g2"}
	dout, _ := do(t, rg, dreq, 2)
	dresp := kmsg.NewPtrDeleteGroupsResponse()
	decode(t, dresp, 2, dout)
	if dresp.Groups[0].ErrorCode != 68 || dresp.Groups[1].ErrorCode != 15 {
		t.Fatalf("%+v", dresp)
	}
}

func TestDeleteTopicsByNameAndID(t *testing.T) {
	f := (&fakeHost{}).answer(`{"topics":[{"name":"tmp","error":0},{"name":"orders","error":44,"message":"playground topic"}]}`)
	r := New(f)
	known, _ := parseUUID("0f8b1c2a-0000-4000-8000-000000000002")
	r.learn("tmp", known)
	req := kmsg.NewPtrDeleteTopicsRequest()
	byID := kmsg.NewDeleteTopicsRequestTopic()
	byID.TopicID = known
	byName := kmsg.NewDeleteTopicsRequestTopic()
	byName.Topic = strp("orders")
	unknown := kmsg.NewDeleteTopicsRequestTopic()
	unknown.TopicID = [16]byte{9}
	req.Topics = append(req.Topics, byID, byName, unknown)
	out, _ := do(t, r, req, 6)
	jsonEq(t, f.only(t).msg.Body, `{"timeoutMs":15000,"topics":[{"name":"tmp"},{"name":"orders"}]}`)
	resp := kmsg.NewPtrDeleteTopicsResponse()
	decode(t, resp, 6, out)
	if resp.Topics[0].ErrorCode != 0 || resp.Topics[0].TopicID != known || resp.Topics[1].ErrorCode != 44 || resp.Topics[2].ErrorCode != 100 {
		t.Fatalf("%+v", resp)
	}

	f4 := (&fakeHost{}).answer(`{"topics":[{"name":"tmp","error":0}]}`)
	r4 := New(f4)
	old := kmsg.NewPtrDeleteTopicsRequest()
	old.TopicNames = []string{"tmp"}
	out4, _ := do(t, r4, old, 4)
	resp4 := kmsg.NewPtrDeleteTopicsResponse()
	decode(t, resp4, 4, out4)
	if len(resp4.Topics) != 1 || *resp4.Topics[0].Topic != "tmp" || resp4.Topics[0].ErrorCode != 0 {
		t.Fatalf("%+v", resp4)
	}
}

func offsetDeleteReq() *kmsg.OffsetDeleteRequest {
	req := kmsg.NewPtrOffsetDeleteRequest()
	req.Group = "g"
	t := kmsg.NewOffsetDeleteRequestTopic()
	t.Topic = "orders"
	for _, p := range []int32{0, 1, 2} {
		rp := kmsg.NewOffsetDeleteRequestTopicPartition()
		rp.Partition = p
		t.Partitions = append(t.Partitions, rp)
	}
	req.Topics = append(req.Topics, t)
	return req
}

// OffsetDelete (key 47, v0; served API tables only) is relayed as
// offsetDelete: per-partition codes from the host, 15 where it left one out;
// a group-level error is the whole answer; a host timeout answers 15.
func TestOffsetDelete(t *testing.T) {
	f := (&fakeHost{}).answer(`{"error":0,"topics":[{"name":"orders","partitions":[{"partition":0,"error":0},{"partition":1,"error":86}]}]}`)
	out, respond := do(t, New(f), offsetDeleteReq(), 0)
	c := f.only(t)
	if c.msg.API != "offsetDelete" || !c.msg.ExpectResponse || c.msg.NodeID != 2 || !respond {
		t.Fatalf("relayed as %+v", c.msg)
	}
	jsonEq(t, c.msg.Body, `{"group":"g","topics":[{"name":"orders","partitions":[0,1,2]}]}`)
	resp := kmsg.NewPtrOffsetDeleteResponse()
	decode(t, resp, 0, out)
	ps := resp.Topics[0].Partitions
	if resp.ErrorCode != 0 || resp.Topics[0].Topic != "orders" || len(ps) != 3 ||
		ps[0].ErrorCode != 0 || ps[1].ErrorCode != 86 || ps[2].ErrorCode != 15 {
		t.Fatalf("%+v", resp)
	}

	g := (&fakeHost{}).answer(`{"error":69,"message":"The group id does not exist.","topics":[]}`)
	out, _ = do(t, New(g), offsetDeleteReq(), 0)
	resp = kmsg.NewPtrOffsetDeleteResponse()
	decode(t, resp, 0, out)
	if resp.ErrorCode != 69 || len(resp.Topics) != 0 {
		t.Fatalf("%+v", resp)
	}

	out, _ = do(t, New((&fakeHost{}).fail(hostlink.ErrTimeout)), offsetDeleteReq(), 0)
	resp = kmsg.NewPtrOffsetDeleteResponse()
	decode(t, resp, 0, out)
	if resp.ErrorCode != 15 || len(resp.Topics) != 0 {
		t.Fatalf("timeout: %+v", resp)
	}
}
