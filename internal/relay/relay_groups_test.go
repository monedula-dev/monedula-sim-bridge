package relay

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"log"
	"strings"
	"testing"
	"time"

	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/hostlink"
	"github.com/twmb/franz-go/pkg/kmsg"
)

var fallbackErrs = []error{hostlink.ErrTimeout, hostlink.ErrNoHost}

// ---------- InitProducerId ----------

func TestInitProducerID(t *testing.T) {
	for _, v := range []int16{0, 5} {
		f := (&fakeHost{}).answer(`{"error":0,"producerId":4001,"producerEpoch":3}`)
		r := New(f)
		req := kmsg.NewPtrInitProducerIDRequest()
		req.TransactionTimeoutMillis = 60000
		req.ProducerID, req.ProducerEpoch = 4001, 2
		b, _ := do(t, r, req, v)
		c := f.only(t)
		if c.msg.API != "initProducerId" || c.timeout != 30*time.Second {
			t.Fatalf("v%d request %+v timeout %v", v, c.msg, c.timeout)
		}
		want := `{"transactionalId":null,"transactionTimeoutMs":60000,"producerId":-1,"producerEpoch":-1}`
		if v >= 3 {
			want = `{"transactionalId":null,"transactionTimeoutMs":60000,"producerId":4001,"producerEpoch":2}`
		}
		jsonEq(t, c.msg.Body, want)
		resp := kmsg.NewPtrInitProducerIDResponse()
		decode(t, resp, v, b)
		if resp.ErrorCode != 0 || resp.ProducerID != 4001 || resp.ProducerEpoch != 3 {
			t.Fatalf("v%d resp %+v", v, resp)
		}
	}
}

func TestInitProducerIDTransactional(t *testing.T) {
	f := (&fakeHost{}).answer(`{"error":48,"message":"no transactions","producerId":-1,"producerEpoch":-1}`)
	r := New(f)
	req := kmsg.NewPtrInitProducerIDRequest()
	req.TransactionalID = strp("tx")
	req.TransactionTimeoutMillis = 1000
	b, _ := do(t, r, req, 4)
	jsonEq(t, f.only(t).msg.Body, `{"transactionalId":"tx","transactionTimeoutMs":1000,"producerId":-1,"producerEpoch":-1}`)
	resp := kmsg.NewPtrInitProducerIDResponse()
	decode(t, resp, 4, b)
	if resp.ErrorCode != 48 || resp.ProducerID != -1 {
		t.Fatalf("resp %+v", resp)
	}
}

func TestInitProducerIDFallback(t *testing.T) {
	for _, err := range fallbackErrs {
		r := New((&fakeHost{}).fail(err))
		b, _ := do(t, r, kmsg.NewPtrInitProducerIDRequest(), 5)
		resp := kmsg.NewPtrInitProducerIDResponse()
		decode(t, resp, 5, b)
		if resp.ErrorCode != 15 || resp.ProducerID != -1 || resp.ProducerEpoch != -1 {
			t.Fatalf("%v: %+v", err, resp)
		}
	}
}

// ---------- FindCoordinator ----------

const recordedCoordinators = `{"coordinators":[
  {"key":"g1","error":0,"nodeId":2,"host":"127.0.0.1","port":19093},
  {"key":"g2","error":15,"message":"no broker","nodeId":-1,"host":"","port":-1}]}`

func TestFindCoordinatorSingleKey(t *testing.T) {
	for _, v := range []int16{0, 3} {
		f := (&fakeHost{}).answer(`{"coordinators":[{"key":"g2","error":15,"message":"no broker","nodeId":-1,"host":"","port":-1}]}`)
		r := New(f)
		req := kmsg.NewPtrFindCoordinatorRequest()
		req.CoordinatorKey = "g2"
		b, _ := do(t, r, req, v)
		c := f.only(t)
		if c.msg.API != "findCoordinator" || c.timeout != 30*time.Second {
			t.Fatalf("v%d %+v %v", v, c.msg, c.timeout)
		}
		jsonEq(t, c.msg.Body, `{"keyType":0,"keys":["g2"]}`)
		resp := kmsg.NewPtrFindCoordinatorResponse()
		decode(t, resp, v, b)
		if resp.ErrorCode != 15 || resp.NodeID != -1 || resp.Port != -1 {
			t.Fatalf("v%d resp %+v", v, resp)
		}
		// Review Focus 3: v0 has no error message, v1-v3 carry it at the top.
		if v == 0 && resp.ErrorMessage != nil {
			t.Fatalf("v0 has no message field, got %q", *resp.ErrorMessage)
		}
		if v == 3 && (resp.ErrorMessage == nil || *resp.ErrorMessage != "no broker") {
			t.Fatalf("v3 message %v", resp.ErrorMessage)
		}
	}
}

func TestFindCoordinatorSingleKeyOK(t *testing.T) {
	f := (&fakeHost{}).answer(recordedCoordinators)
	r := New(f)
	req := kmsg.NewPtrFindCoordinatorRequest()
	req.CoordinatorKey = "g1"
	req.CoordinatorType = 1
	b, _ := do(t, r, req, 1)
	jsonEq(t, f.only(t).msg.Body, `{"keyType":1,"keys":["g1"]}`)
	resp := kmsg.NewPtrFindCoordinatorResponse()
	decode(t, resp, 1, b)
	if resp.ErrorCode != 0 || resp.NodeID != 2 || resp.Host != "127.0.0.1" || resp.Port != 19093 || resp.ErrorMessage != nil {
		t.Fatalf("resp %+v", resp)
	}
}

func TestFindCoordinatorBatched(t *testing.T) {
	for _, v := range []int16{4, 6} {
		f := (&fakeHost{}).answer(recordedCoordinators)
		r := New(f)
		req := kmsg.NewPtrFindCoordinatorRequest()
		req.CoordinatorKeys = []string{"g1", "g2", "g3"}
		b, _ := do(t, r, req, v)
		jsonEq(t, f.only(t).msg.Body, `{"keyType":0,"keys":["g1","g2","g3"]}`)
		resp := kmsg.NewPtrFindCoordinatorResponse()
		decode(t, resp, v, b)
		c := resp.Coordinators
		if len(c) != 3 || c[0].Key != "g1" || c[0].NodeID != 2 || c[0].Host != "127.0.0.1" || c[0].Port != 19093 || c[0].ErrorCode != 0 {
			t.Fatalf("v%d coordinators %+v", v, c)
		}
		if c[1].ErrorCode != 15 || c[1].ErrorMessage == nil || *c[1].ErrorMessage != "no broker" {
			t.Fatalf("v%d g2 %+v", v, c[1])
		}
		// A key the host left out gets the fallback.
		if c[2].Key != "g3" || c[2].ErrorCode != 15 || c[2].NodeID != -1 || c[2].Port != -1 {
			t.Fatalf("v%d g3 %+v", v, c[2])
		}
	}
}

func TestFindCoordinatorFallback(t *testing.T) {
	for _, err := range fallbackErrs {
		r := New((&fakeHost{}).fail(err))
		req := kmsg.NewPtrFindCoordinatorRequest()
		req.CoordinatorKey = "g1"
		b, _ := do(t, r, req, 0)
		resp := kmsg.NewPtrFindCoordinatorResponse()
		decode(t, resp, 0, b)
		if resp.ErrorCode != 15 || resp.NodeID != -1 || resp.Host != "" || resp.Port != -1 {
			t.Fatalf("%v v0: %+v", err, resp)
		}

		r = New((&fakeHost{}).fail(err))
		req = kmsg.NewPtrFindCoordinatorRequest()
		req.CoordinatorKeys = []string{"g1", "g2"}
		b, _ = do(t, r, req, 6)
		resp = kmsg.NewPtrFindCoordinatorResponse()
		decode(t, resp, 6, b)
		if len(resp.Coordinators) != 2 {
			t.Fatalf("%v v6: %+v", err, resp)
		}
		for _, c := range resp.Coordinators {
			if c.ErrorCode != 15 || c.NodeID != -1 || c.Host != "" || c.Port != -1 {
				t.Fatalf("%v v6: %+v", err, c)
			}
		}
	}
}

// ---------- JoinGroup ----------

func joinReq(rebalanceMs int32) *kmsg.JoinGroupRequest {
	req := kmsg.NewPtrJoinGroupRequest()
	req.Group = "g1"
	req.SessionTimeoutMillis = 45000
	req.RebalanceTimeoutMillis = rebalanceMs
	req.ProtocolType = "consumer"
	p := kmsg.NewJoinGroupRequestProtocol()
	p.Name, p.Metadata = "range", []byte("meta")
	req.Protocols = []kmsg.JoinGroupRequestProtocol{p}
	return req
}

const recordedJoin = `{"error":0,"generationId":1,"protocolName":"range","leader":"m-c1-1","memberId":"m-c1-1",
  "members":[{"memberId":"m-c1-1","groupInstanceId":null,"metadata":"bWV0YQ=="},{"memberId":"m-c2-1","groupInstanceId":"i2","metadata":"eA=="}]}`

func TestJoinGroup(t *testing.T) {
	for _, v := range []int16{0, 9} {
		f := (&fakeHost{}).answer(recordedJoin)
		r := New(f)
		req := joinReq(300000)
		req.MemberID = "m-c1-1"
		req.InstanceID = strp("i1")
		b, _ := do(t, r, req, v)
		c := f.only(t)
		if c.msg.API != "joinGroup" {
			t.Fatalf("api %q", c.msg.API)
		}
		// v0 has no rebalance timeout: the session timeout stands in, as in Kafka.
		wantTimeout, rebalance, instance := 305*time.Second, "300000", `"i1"`
		if v == 0 {
			wantTimeout, rebalance, instance = 50*time.Second, "45000", "null"
		}
		if c.timeout != wantTimeout {
			t.Fatalf("v%d timeout %v", v, c.timeout)
		}
		jsonEq(t, c.msg.Body, `{"groupId":"g1","sessionTimeoutMs":45000,"rebalanceTimeoutMs":`+rebalance+`,"memberId":"m-c1-1",
			"groupInstanceId":`+instance+`,"protocolType":"consumer","protocols":[{"name":"range","metadata":"bWV0YQ=="}]}`)
		resp := kmsg.NewPtrJoinGroupResponse()
		decode(t, resp, v, b)
		if resp.ErrorCode != 0 || resp.Generation != 1 || resp.Protocol == nil || *resp.Protocol != "range" || resp.LeaderID != "m-c1-1" || resp.MemberID != "m-c1-1" {
			t.Fatalf("v%d resp %+v", v, resp)
		}
		if len(resp.Members) != 2 || resp.Members[0].MemberID != "m-c1-1" || string(resp.Members[0].ProtocolMetadata) != "meta" || string(resp.Members[1].ProtocolMetadata) != "x" {
			t.Fatalf("v%d members %+v", v, resp.Members)
		}
		if v == 9 {
			if resp.ProtocolType == nil || *resp.ProtocolType != "consumer" {
				t.Fatalf("v9 protocol type %v", resp.ProtocolType)
			}
			if resp.Members[1].InstanceID == nil || *resp.Members[1].InstanceID != "i2" || resp.Members[0].InstanceID != nil {
				t.Fatalf("v9 instance ids %+v", resp.Members)
			}
		}
	}
}

func TestJoinGroupMemberIDRequired(t *testing.T) {
	f := (&fakeHost{}).answer(`{"error":79,"message":"rejoin","generationId":-1,"protocolName":null,"leader":"","memberId":"m-c1-1","members":[]}`)
	r := New(f)
	b, _ := do(t, r, joinReq(60000), 9)
	resp := kmsg.NewPtrJoinGroupResponse()
	decode(t, resp, 9, b)
	if resp.ErrorCode != 79 || resp.MemberID != "m-c1-1" || resp.Generation != -1 || len(resp.Members) != 0 || resp.Protocol != nil || resp.ProtocolType != nil {
		t.Fatalf("resp %+v", resp)
	}
}

func TestJoinGroupFallback(t *testing.T) {
	for _, err := range fallbackErrs {
		for _, v := range []int16{0, 9} {
			r := New((&fakeHost{}).fail(err))
			req := joinReq(60000)
			req.MemberID = "m-c1-7"
			b, _ := do(t, r, req, v)
			resp := kmsg.NewPtrJoinGroupResponse()
			decode(t, resp, v, b)
			if resp.ErrorCode != 15 || resp.Generation != -1 || resp.MemberID != "m-c1-7" || len(resp.Members) != 0 {
				t.Fatalf("%v v%d: %+v", err, v, resp)
			}
		}
	}
}

// parkedHost answers after a virtual delay; a delay past the timeout the
// relay passed is a host timeout (fake clock, no real waiting).
type parkedHost struct {
	delay   time.Duration
	body    string
	timeout time.Duration
}

func (p *parkedHost) Request(_ context.Context, _ hostlink.RequestMessage, timeout time.Duration) (json.RawMessage, error) {
	p.timeout = timeout
	if p.delay > timeout {
		return nil, hostlink.ErrTimeout
	}
	return json.RawMessage(p.body), nil
}

// Review Focus 1: a join parked for 40 s with rebalanceTimeoutMs 60000 is
// answered by the host, not cut by the old 30 s default.
func TestJoinGroupParkedLongerThanDefault(t *testing.T) {
	h := &parkedHost{delay: 40 * time.Second, body: recordedJoin}
	r := New(h)
	b, _ := do(t, r, joinReq(60000), 5)
	if h.timeout != 65*time.Second {
		t.Fatalf("timeout %v, want 65s", h.timeout)
	}
	resp := kmsg.NewPtrJoinGroupResponse()
	decode(t, resp, 5, b)
	if resp.ErrorCode != 0 || resp.Generation != 1 || resp.MemberID != "m-c1-1" {
		t.Fatalf("want the host's answer, got %+v", resp)
	}

	// With a short rebalance timeout the same parked answer is cut.
	h = &parkedHost{delay: 40 * time.Second, body: recordedJoin}
	r = New(h)
	b, _ = do(t, r, joinReq(30000), 5)
	resp = kmsg.NewPtrJoinGroupResponse()
	decode(t, resp, 5, b)
	if h.timeout != 35*time.Second || resp.ErrorCode != 15 {
		t.Fatalf("timeout %v resp %+v", h.timeout, resp)
	}
}

// ---------- SyncGroup ----------

func syncReq() *kmsg.SyncGroupRequest {
	req := kmsg.NewPtrSyncGroupRequest()
	req.Group, req.Generation, req.MemberID = "g1", 1, "m-c1-1"
	return req
}

func TestSyncGroup(t *testing.T) {
	for _, v := range []int16{0, 5} {
		f := (&fakeHost{}).answer(`{"error":0,"protocolName":"range","assignment":"YXNzaWdu"}`)
		r := New(f)
		req := syncReq()
		a := kmsg.NewSyncGroupRequestGroupAssignment()
		a.MemberID, a.MemberAssignment = "m-c1-1", []byte("assign")
		req.GroupAssignment = []kmsg.SyncGroupRequestGroupAssignment{a}
		req.ProtocolType, req.Protocol = strp("consumer"), strp("range")
		b, _ := do(t, r, req, v)
		c := f.only(t)
		if c.msg.API != "syncGroup" || c.timeout != 30*time.Second {
			t.Fatalf("v%d %+v %v", v, c.msg, c.timeout)
		}
		jsonEq(t, c.msg.Body, `{"groupId":"g1","generationId":1,"memberId":"m-c1-1","assignments":[{"memberId":"m-c1-1","assignment":"YXNzaWdu"}]}`)
		resp := kmsg.NewPtrSyncGroupResponse()
		decode(t, resp, v, b)
		if resp.ErrorCode != 0 || string(resp.MemberAssignment) != "assign" {
			t.Fatalf("v%d resp %+v", v, resp)
		}
		if v == 5 && (resp.Protocol == nil || *resp.Protocol != "range" || resp.ProtocolType == nil || *resp.ProtocolType != "consumer") {
			t.Fatalf("v5 protocol %v type %v", resp.Protocol, resp.ProtocolType)
		}
	}
}

func TestSyncGroupFollowerSendsEmptyAssignments(t *testing.T) {
	f := (&fakeHost{}).answer(`{"error":27}`)
	r := New(f)
	b, _ := do(t, r, syncReq(), 3)
	jsonEq(t, f.only(t).msg.Body, `{"groupId":"g1","generationId":1,"memberId":"m-c1-1","assignments":[]}`)
	resp := kmsg.NewPtrSyncGroupResponse()
	decode(t, resp, 3, b)
	if resp.ErrorCode != 27 {
		t.Fatalf("resp %+v", resp)
	}
}

func TestSyncGroupTimeoutFromLastJoin(t *testing.T) {
	f := &fakeHost{}
	r := New(f)
	f.answer(recordedJoin)
	req := joinReq(60000)
	req.SessionTimeoutMillis = 10000
	do(t, r, req, 5)
	f.answer(`{"error":0,"protocolName":"range","assignment":""}`)
	do(t, r, syncReq(), 5)
	if got := f.calls[1].timeout; got != 15*time.Second {
		t.Fatalf("sync after join: timeout %v, want 15s", got)
	}

	// Another connection has no join: the default applies.
	f.calls = nil
	other := conn
	other.ConnID = "c9"
	sreq := syncReq()
	sreq.SetVersion(5)
	if _, _, err := r.Handle(context.Background(), other, sreq.Key(), 5, "cli", sreq.AppendTo(nil)); err != nil {
		t.Fatal(err)
	}
	if got := f.calls[0].timeout; got != 30*time.Second {
		t.Fatalf("other conn: timeout %v", got)
	}

	// Once the connection closed its join is forgotten.
	r.ConnClosed(conn.ConnID)
	f.calls = nil
	do(t, r, syncReq(), 5)
	if got := f.calls[0].timeout; got != 30*time.Second {
		t.Fatalf("after close: timeout %v", got)
	}
	r.mu.Lock()
	n := len(r.sessions)
	r.mu.Unlock()
	if n != 0 {
		t.Fatalf("sessions kept: %d", n)
	}
}

func TestSyncGroupFallback(t *testing.T) {
	for _, err := range fallbackErrs {
		for _, v := range []int16{0, 5} {
			r := New((&fakeHost{}).fail(err))
			b, _ := do(t, r, syncReq(), v)
			resp := kmsg.NewPtrSyncGroupResponse()
			decode(t, resp, v, b)
			if resp.ErrorCode != 15 || len(resp.MemberAssignment) != 0 {
				t.Fatalf("%v v%d: %+v", err, v, resp)
			}
		}
	}
}

// ---------- Heartbeat ----------

func TestHeartbeat(t *testing.T) {
	for _, v := range []int16{0, 4} {
		f := (&fakeHost{}).answer(`{"error":27,"message":"rebalancing"}`)
		r := New(f)
		req := kmsg.NewPtrHeartbeatRequest()
		req.Group, req.Generation, req.MemberID = "g1", 1, "m-c1-1"
		b, _ := do(t, r, req, v)
		c := f.only(t)
		if c.msg.API != "heartbeat" || c.timeout != 30*time.Second {
			t.Fatalf("%+v %v", c.msg, c.timeout)
		}
		jsonEq(t, c.msg.Body, `{"groupId":"g1","generationId":1,"memberId":"m-c1-1"}`)
		resp := kmsg.NewPtrHeartbeatResponse()
		decode(t, resp, v, b)
		if resp.ErrorCode != 27 {
			t.Fatalf("v%d %+v", v, resp)
		}
	}
	for _, err := range fallbackErrs {
		r := New((&fakeHost{}).fail(err))
		b, _ := do(t, r, kmsg.NewPtrHeartbeatRequest(), 4)
		resp := kmsg.NewPtrHeartbeatResponse()
		decode(t, resp, 4, b)
		if resp.ErrorCode != 15 {
			t.Fatalf("%v: %+v", err, resp)
		}
	}
}

// ---------- LeaveGroup ----------

func TestLeaveGroupSingleMember(t *testing.T) {
	f := (&fakeHost{}).answer(`{"error":0,"members":[{"memberId":"m-c1-1","error":25}]}`)
	r := New(f)
	req := kmsg.NewPtrLeaveGroupRequest()
	req.Group, req.MemberID = "g1", "m-c1-1"
	b, _ := do(t, r, req, 0)
	c := f.only(t)
	if c.msg.API != "leaveGroup" || c.timeout != 30*time.Second {
		t.Fatalf("%+v %v", c.msg, c.timeout)
	}
	jsonEq(t, c.msg.Body, `{"groupId":"g1","members":[{"memberId":"m-c1-1"}]}`)
	resp := kmsg.NewPtrLeaveGroupResponse()
	decode(t, resp, 0, b)
	// v0-v2 have only the top-level code: the member's error is it.
	if resp.ErrorCode != 25 {
		t.Fatalf("resp %+v", resp)
	}
}

func TestLeaveGroupMembers(t *testing.T) {
	f := (&fakeHost{}).answer(`{"error":0,"members":[{"memberId":"m-c1-1","error":0},{"memberId":"m-c2-1","error":25}]}`)
	r := New(f)
	req := kmsg.NewPtrLeaveGroupRequest()
	req.Group = "g1"
	for _, id := range []string{"m-c1-1", "m-c2-1"} {
		m := kmsg.NewLeaveGroupRequestMember()
		m.MemberID = id
		req.Members = append(req.Members, m)
	}
	req.Members[1].InstanceID = strp("i2")
	b, _ := do(t, r, req, 5)
	jsonEq(t, f.only(t).msg.Body, `{"groupId":"g1","members":[{"memberId":"m-c1-1"},{"memberId":"m-c2-1","groupInstanceId":"i2"}]}`)
	resp := kmsg.NewPtrLeaveGroupResponse()
	decode(t, resp, 5, b)
	m := resp.Members
	if resp.ErrorCode != 0 || len(m) != 2 || m[0].MemberID != "m-c1-1" || m[0].ErrorCode != 0 || m[1].ErrorCode != 25 || m[1].InstanceID == nil || *m[1].InstanceID != "i2" {
		t.Fatalf("resp %+v", resp)
	}
}

func TestLeaveGroupFallback(t *testing.T) {
	for _, err := range fallbackErrs {
		r := New((&fakeHost{}).fail(err))
		req := kmsg.NewPtrLeaveGroupRequest()
		m := kmsg.NewLeaveGroupRequestMember()
		m.MemberID = "m-c1-1"
		req.Members = append(req.Members, m)
		b, _ := do(t, r, req, 5)
		resp := kmsg.NewPtrLeaveGroupResponse()
		decode(t, resp, 5, b)
		if resp.ErrorCode != 15 || len(resp.Members) != 1 || resp.Members[0].ErrorCode != 15 {
			t.Fatalf("%v: %+v", err, resp)
		}
		r = New((&fakeHost{}).fail(err))
		b, _ = do(t, r, kmsg.NewPtrLeaveGroupRequest(), 0)
		resp = kmsg.NewPtrLeaveGroupResponse()
		decode(t, resp, 0, b)
		if resp.ErrorCode != 15 {
			t.Fatalf("%v v0: %+v", err, resp)
		}
	}
}

// ---------- OffsetCommit ----------

func commitReq(topics ...kmsg.OffsetCommitRequestTopic) *kmsg.OffsetCommitRequest {
	req := kmsg.NewPtrOffsetCommitRequest()
	req.Group, req.Generation, req.MemberID = "g1", 1, "m-c1-1"
	req.Topics = topics
	return req
}

func commitTopic(name string, id [16]byte, parts ...int32) kmsg.OffsetCommitRequestTopic {
	t := kmsg.NewOffsetCommitRequestTopic()
	t.Topic, t.TopicID = name, id
	for _, p := range parts {
		pp := kmsg.NewOffsetCommitRequestTopicPartition()
		pp.Partition, pp.Offset = p, 40+int64(p)
		if p == 1 {
			pp.Metadata = strp("m")
		}
		t.Partitions = append(t.Partitions, pp)
	}
	return t
}

func TestOffsetCommitV2(t *testing.T) {
	f := (&fakeHost{}).answer(`{"topics":[{"name":"orders","partitions":[{"partition":0,"error":0},{"partition":1,"error":22,"message":"stale"}]}]}`)
	r := New(f)
	b, _ := do(t, r, commitReq(commitTopic("orders", [16]byte{}, 0, 1, 2)), 2)
	c := f.only(t)
	if c.msg.API != "offsetCommit" || c.timeout != 30*time.Second {
		t.Fatalf("%+v %v", c.msg, c.timeout)
	}
	jsonEq(t, c.msg.Body, `{"groupId":"g1","generationId":1,"memberId":"m-c1-1","topics":[{"name":"orders","partitions":[
		{"partition":0,"offset":40,"metadata":null},{"partition":1,"offset":41,"metadata":"m"},{"partition":2,"offset":42,"metadata":null}]}]}`)
	resp := kmsg.NewPtrOffsetCommitResponse()
	decode(t, resp, 2, b)
	p := resp.Topics[0].Partitions
	if resp.Topics[0].Topic != "orders" || len(p) != 3 || p[0].ErrorCode != 0 || p[1].ErrorCode != 22 || p[2].ErrorCode != 15 {
		t.Fatalf("resp %+v", resp)
	}
}

func TestOffsetCommitV10TopicIDs(t *testing.T) {
	f := &fakeHost{}
	r := New(f)
	learn(t, r, f)
	f.answer(`{"topics":[{"name":"orders","partitions":[{"partition":0,"error":0}]}]}`)
	b, _ := do(t, r, commitReq(commitTopic("", ordersID, 0), commitTopic("", [16]byte{4}, 0)), 10)
	jsonEq(t, f.only(t).msg.Body, `{"groupId":"g1","generationId":1,"memberId":"m-c1-1","topics":[{"name":"orders","partitions":[{"partition":0,"offset":40,"metadata":null}]}]}`)
	resp := kmsg.NewPtrOffsetCommitResponse()
	decode(t, resp, 10, b)
	if len(resp.Topics) != 2 || resp.Topics[0].TopicID != ordersID || resp.Topics[0].Partitions[0].ErrorCode != 0 ||
		resp.Topics[1].TopicID != [16]byte{4} || resp.Topics[1].Partitions[0].ErrorCode != 100 {
		t.Fatalf("resp %+v", resp)
	}
}

func TestOffsetCommitFallback(t *testing.T) {
	for _, err := range fallbackErrs {
		r := New((&fakeHost{}).fail(err))
		b, _ := do(t, r, commitReq(commitTopic("orders", [16]byte{}, 0, 1)), 9)
		resp := kmsg.NewPtrOffsetCommitResponse()
		decode(t, resp, 9, b)
		for _, p := range resp.Topics[0].Partitions {
			if p.ErrorCode != 15 {
				t.Fatalf("%v: %+v", err, p)
			}
		}
	}
}

// ---------- OffsetFetch ----------

const recordedOffsets = `{"requireStable":false,"groups":[{"groupId":"g1","error":0,"topics":[{"name":"orders","partitions":[
  {"partition":0,"offset":42,"metadata":null,"error":0},{"partition":1,"offset":-1,"metadata":"m","error":0}]}]}]}`

func TestOffsetFetchSingleGroup(t *testing.T) {
	for _, v := range []int16{1, 7} {
		f := (&fakeHost{}).answer(recordedOffsets)
		r := New(f)
		req := kmsg.NewPtrOffsetFetchRequest()
		req.Group = "g1"
		rt := kmsg.NewOffsetFetchRequestTopic()
		rt.Topic, rt.Partitions = "orders", []int32{0, 1}
		req.Topics = []kmsg.OffsetFetchRequestTopic{rt}
		b, _ := do(t, r, req, v)
		c := f.only(t)
		if c.msg.API != "offsetFetch" || c.timeout != 30*time.Second {
			t.Fatalf("%+v %v", c.msg, c.timeout)
		}
		jsonEq(t, c.msg.Body, `{"requireStable":false,"groups":[{"groupId":"g1","topics":[{"name":"orders","partitions":[0,1]}]}]}`)
		resp := kmsg.NewPtrOffsetFetchResponse()
		decode(t, resp, v, b)
		p := resp.Topics[0].Partitions
		if resp.ErrorCode != 0 || resp.Topics[0].Topic != "orders" || len(p) != 2 || p[0].Offset != 42 || p[0].Metadata != nil || p[1].Offset != -1 || *p[1].Metadata != "m" {
			t.Fatalf("v%d resp %+v", v, resp)
		}
	}
}

func TestOffsetFetchAllTopicsGroupError(t *testing.T) {
	f := (&fakeHost{}).answer(`{"requireStable":false,"groups":[{"groupId":"g1","error":16,"topics":[]}]}`)
	r := New(f)
	req := kmsg.NewPtrOffsetFetchRequest()
	req.Group = "g1"
	b, _ := do(t, r, req, 7)
	jsonEq(t, f.only(t).msg.Body, `{"requireStable":false,"groups":[{"groupId":"g1","topics":null}]}`)
	resp := kmsg.NewPtrOffsetFetchResponse()
	decode(t, resp, 7, b)
	if resp.ErrorCode != 16 || len(resp.Topics) != 0 {
		t.Fatalf("resp %+v", resp)
	}
}

// v1 has no top-level error code: a group error reaches every requested
// partition, as in Kafka.
func TestOffsetFetchV1GroupErrorPerPartition(t *testing.T) {
	f := (&fakeHost{}).answer(`{"requireStable":false,"groups":[{"groupId":"g1","error":16,"topics":[]}]}`)
	r := New(f)
	req := kmsg.NewPtrOffsetFetchRequest()
	req.Group = "g1"
	rt := kmsg.NewOffsetFetchRequestTopic()
	rt.Topic, rt.Partitions = "orders", []int32{0, 1}
	req.Topics = []kmsg.OffsetFetchRequestTopic{rt}
	b, _ := do(t, r, req, 1)
	resp := kmsg.NewPtrOffsetFetchResponse()
	decode(t, resp, 1, b)
	p := resp.Topics[0].Partitions
	if len(p) != 2 || p[0].ErrorCode != 16 || p[1].ErrorCode != 16 || p[0].Offset != -1 {
		t.Fatalf("resp %+v", resp)
	}
}

// From v2 a group error is the group's code alone, with no topics, whatever
// the request named, as in Kafka (OffsetFetchResponse.groupError).
func TestOffsetFetchGroupErrorHasNoTopics(t *testing.T) {
	for v := int16(2); v <= 10; v++ {
		f := &fakeHost{}
		r := New(f)
		learn(t, r, f)
		f.answer(`{"requireStable":false,"groups":[{"groupId":"g1","error":16,"topics":[]}]}`)
		req := kmsg.NewPtrOffsetFetchRequest()
		if v < 8 {
			req.Group = "g1"
			rt := kmsg.NewOffsetFetchRequestTopic()
			rt.Topic, rt.Partitions = "orders", []int32{0, 1}
			req.Topics = []kmsg.OffsetFetchRequestTopic{rt}
		} else {
			g := kmsg.NewOffsetFetchRequestGroup()
			g.Group = "g1"
			known := kmsg.NewOffsetFetchRequestGroupTopic()
			known.Topic, known.TopicID, known.Partitions = "orders", ordersID, []int32{0, 1}
			g.Topics = append(g.Topics, known)
			if v >= 10 {
				unknown := kmsg.NewOffsetFetchRequestGroupTopic()
				unknown.TopicID, unknown.Partitions = [16]byte{3}, []int32{0}
				g.Topics = append(g.Topics, unknown)
			}
			req.Groups = []kmsg.OffsetFetchRequestGroup{g}
		}
		b, _ := do(t, r, req, v)
		resp := kmsg.NewPtrOffsetFetchResponse()
		decode(t, resp, v, b)
		code, topics := resp.ErrorCode, len(resp.Topics)
		if v >= 8 {
			code, topics = resp.Groups[0].ErrorCode, len(resp.Groups[0].Topics)
		}
		if code != 16 || topics != 0 {
			t.Errorf("v%d: code %d, %d topics", v, code, topics)
		}
	}
}

func TestOffsetFetchBatched(t *testing.T) {
	f := (&fakeHost{}).answer(`{"requireStable":false,"groups":[` +
		`{"groupId":"g1","error":0,"topics":[{"name":"orders","partitions":[{"partition":0,"offset":42,"metadata":null,"error":0}]}]},` +
		`{"groupId":"g2","error":16,"topics":[]}]}`)
	r := New(f)
	req := kmsg.NewPtrOffsetFetchRequest()
	g1 := kmsg.NewOffsetFetchRequestGroup()
	g1.Group = "g1"
	gt := kmsg.NewOffsetFetchRequestGroupTopic()
	gt.Topic, gt.Partitions = "orders", []int32{0}
	g1.Topics = []kmsg.OffsetFetchRequestGroupTopic{gt}
	g2 := kmsg.NewOffsetFetchRequestGroup()
	g2.Group = "g2"
	g3 := kmsg.NewOffsetFetchRequestGroup()
	g3.Group = "g3"
	req.Groups = []kmsg.OffsetFetchRequestGroup{g1, g2, g3}
	b, _ := do(t, r, req, 8)
	jsonEq(t, f.only(t).msg.Body, `{"requireStable":false,"groups":[{"groupId":"g1","topics":[{"name":"orders","partitions":[0]}]},{"groupId":"g2","topics":null},{"groupId":"g3","topics":null}]}`)
	resp := kmsg.NewPtrOffsetFetchResponse()
	decode(t, resp, 8, b)
	g := resp.Groups
	if len(g) != 3 || g[0].Group != "g1" || g[0].ErrorCode != 0 || g[0].Topics[0].Topic != "orders" || g[0].Topics[0].Partitions[0].Offset != 42 ||
		g[0].Topics[0].Partitions[0].LeaderEpoch != -1 || g[1].ErrorCode != 16 || g[2].Group != "g3" || g[2].ErrorCode != 15 {
		t.Fatalf("groups %+v", g)
	}
}

func TestOffsetFetchV10TopicIDs(t *testing.T) {
	f := &fakeHost{}
	r := New(f)
	learn(t, r, f)
	f.answer(`{"requireStable":false,"groups":[{"groupId":"g1","error":0,"topics":[{"name":"orders","partitions":[{"partition":0,"offset":42,"metadata":null,"error":0}]}]},` +
		`{"groupId":"g2","error":0,"topics":[{"name":"payments","partitions":[{"partition":0,"offset":7,"metadata":null,"error":0}]},` +
		`{"name":"nameless","partitions":[{"partition":0,"offset":1,"metadata":null,"error":0}]}]}]}`)
	req := kmsg.NewPtrOffsetFetchRequest()
	g1 := kmsg.NewOffsetFetchRequestGroup()
	g1.Group = "g1"
	known := kmsg.NewOffsetFetchRequestGroupTopic()
	known.TopicID, known.Partitions = ordersID, []int32{0}
	unknown := kmsg.NewOffsetFetchRequestGroupTopic()
	unknown.TopicID, unknown.Partitions = [16]byte{3}, []int32{0, 1}
	g1.Topics = []kmsg.OffsetFetchRequestGroupTopic{known, unknown}
	g2 := kmsg.NewOffsetFetchRequestGroup()
	g2.Group = "g2" // all topics
	req.Groups = []kmsg.OffsetFetchRequestGroup{g1, g2}
	b, _ := do(t, r, req, 10)
	// v9+: an admin fetch carries no member id and epoch -1.
	jsonEq(t, f.only(t).msg.Body, `{"requireStable":false,"groups":[{"groupId":"g1","memberEpoch":-1,"topics":[{"name":"orders","partitions":[0]}]},{"groupId":"g2","memberEpoch":-1,"topics":null}]}`)
	resp := kmsg.NewPtrOffsetFetchResponse()
	decode(t, resp, 10, b)
	g := resp.Groups
	if len(g) != 2 || len(g[0].Topics) != 2 || g[0].Topics[0].TopicID != ordersID || g[0].Topics[0].Partitions[0].Offset != 42 {
		t.Fatalf("g1 %+v", g)
	}
	u := g[0].Topics[1]
	if u.TopicID != [16]byte{3} || len(u.Partitions) != 2 || u.Partitions[0].ErrorCode != 100 || u.Partitions[1].ErrorCode != 100 {
		t.Fatalf("unknown id topic %+v", u)
	}
	// All-topics answer: names map to ids; a topic with no known id is left out.
	if len(g[1].Topics) != 1 || g[1].Topics[0].TopicID != paymID || g[1].Topics[0].Partitions[0].Offset != 7 {
		t.Fatalf("g2 %+v", g[1])
	}
}

func TestOffsetFetchFallback(t *testing.T) {
	for _, err := range fallbackErrs {
		r := New((&fakeHost{}).fail(err))
		req := kmsg.NewPtrOffsetFetchRequest()
		req.Group = "g1"
		rt := kmsg.NewOffsetFetchRequestTopic()
		rt.Topic, rt.Partitions = "orders", []int32{0}
		req.Topics = []kmsg.OffsetFetchRequestTopic{rt}
		b, _ := do(t, r, req, 7)
		resp := kmsg.NewPtrOffsetFetchResponse()
		decode(t, resp, 7, b)
		if resp.ErrorCode != 15 || len(resp.Topics) != 0 {
			t.Fatalf("%v v7: %+v", err, resp)
		}

		r = New((&fakeHost{}).fail(err))
		req = kmsg.NewPtrOffsetFetchRequest()
		g := kmsg.NewOffsetFetchRequestGroup()
		g.Group = "g1"
		gt := kmsg.NewOffsetFetchRequestGroupTopic()
		gt.Topic, gt.Partitions = "orders", []int32{0}
		g.Topics = []kmsg.OffsetFetchRequestGroupTopic{gt}
		req.Groups = []kmsg.OffsetFetchRequestGroup{g}
		b, _ = do(t, r, req, 9)
		resp = kmsg.NewPtrOffsetFetchResponse()
		decode(t, resp, 9, b)
		rg := resp.Groups
		if len(rg) != 1 || rg[0].ErrorCode != 15 || len(rg[0].Topics) != 0 {
			t.Fatalf("%v v9: %+v", err, resp)
		}
	}
}

// M1-R15: below v4 a broker assigns the member id and goes on; it never
// answers 79. The relay re-sends the join once with the host's id.
func TestJoinGroupOldVersionsRetryMemberIDRequired(t *testing.T) {
	const required = `{"error":79,"message":"rejoin","generationId":-1,"protocolName":null,"leader":"","memberId":"m-c1-1","members":[]}`
	for _, v := range []int16{0, 3} {
		f := (&fakeHost{}).answer(required).answer(recordedJoin)
		r := New(f)
		b, _ := do(t, r, joinReq(60000), v)
		if len(f.calls) != 2 {
			t.Fatalf("v%d: %d host calls", v, len(f.calls))
		}
		wantTimeout, rebalance := 65*time.Second, "60000"
		if v == 0 {
			wantTimeout, rebalance = 50*time.Second, "45000"
		}
		for i, c := range f.calls {
			if c.timeout != wantTimeout {
				t.Fatalf("v%d call %d timeout %v", v, i, c.timeout)
			}
		}
		jsonEq(t, f.calls[1].msg.Body, `{"groupId":"g1","sessionTimeoutMs":45000,"rebalanceTimeoutMs":`+rebalance+`,"memberId":"m-c1-1",
			"groupInstanceId":null,"protocolType":"consumer","protocols":[{"name":"range","metadata":"bWV0YQ=="}]}`)
		resp := kmsg.NewPtrJoinGroupResponse()
		decode(t, resp, v, b)
		if resp.ErrorCode != 0 || resp.MemberID != "m-c1-1" || resp.Generation != 1 || len(resp.Members) != 2 {
			t.Fatalf("v%d resp %+v", v, resp)
		}

		// A second 79 is passed through: one retry, no loop.
		f = (&fakeHost{}).answer(required).answer(required).answer(recordedJoin)
		r = New(f)
		b, _ = do(t, r, joinReq(60000), v)
		if len(f.calls) != 2 {
			t.Fatalf("v%d twice: %d host calls", v, len(f.calls))
		}
		resp = kmsg.NewPtrJoinGroupResponse()
		decode(t, resp, v, b)
		if resp.ErrorCode != 79 || resp.MemberID != "m-c1-1" {
			t.Fatalf("v%d twice resp %+v", v, resp)
		}
	}

	// v4+ knows 79 and rejoins itself.
	f := (&fakeHost{}).answer(required).answer(recordedJoin)
	r := New(f)
	b, _ := do(t, r, joinReq(60000), 4)
	f.only(t)
	resp := kmsg.NewPtrJoinGroupResponse()
	decode(t, resp, 4, b)
	if resp.ErrorCode != 79 || resp.MemberID != "m-c1-1" {
		t.Fatalf("v4 resp %+v", resp)
	}
}

// captureLog sends the standard logger to a buffer for the test.
func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	prev := log.Writer()
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(prev) })
	return &buf
}

// A host message the response has no field for is logged once, with the API
// and group; an answer without a message logs nothing.
func TestDroppedHostMessageLogged(t *testing.T) {
	buf := captureLog(t)
	f := (&fakeHost{}).answer(`{"error":23,"message":"This group belongs to the simulator; use another group id","generationId":-1,"protocolName":null,"leader":"","memberId":"","members":[]}`)
	r := New(f)
	do(t, r, joinReq(60000), 9)
	got := buf.String()
	if strings.Count(got, "This group belongs to the simulator") != 1 || !strings.Contains(got, "joinGroup") || !strings.Contains(got, "g1") {
		t.Fatalf("log %q", got)
	}

	buf.Reset()
	f = (&fakeHost{}).answer(`{"error":0}`).answer(`{"error":27,"message":""}`)
	r = New(f)
	hb := kmsg.NewPtrHeartbeatRequest()
	hb.Group, hb.Generation, hb.MemberID = "g1", 1, "m-c1-1"
	do(t, r, hb, 4)
	do(t, r, hb, 4)
	if buf.Len() != 0 {
		t.Fatalf("heartbeat logged %q", buf.String())
	}
}

// ---------- ListGroups / DescribeGroups (protocol v3) ----------

func TestListGroups(t *testing.T) {
	for _, v := range []int16{0, 3, 4, 5} {
		f := (&fakeHost{}).answer(`{"error":0,"groups":[{"groupId":"g1","protocolType":"consumer","groupState":"Stable","groupType":"classic"}]}`)
		r := New(f)
		req := kmsg.NewPtrListGroupsRequest()
		if v >= 4 {
			req.StatesFilter = []string{"Stable"}
		}
		if v >= 5 {
			req.TypesFilter = []string{"classic"}
		}
		b, _ := do(t, r, req, v)
		c := f.only(t)
		if c.msg.API != "listGroups" || c.timeout != 30*time.Second {
			t.Fatalf("%+v %v", c.msg, c.timeout)
		}
		switch {
		case v >= 5:
			jsonEq(t, c.msg.Body, `{"statesFilter":["Stable"],"typesFilter":["classic"]}`)
		case v == 4:
			jsonEq(t, c.msg.Body, `{"statesFilter":["Stable"],"typesFilter":[]}`)
		default:
			jsonEq(t, c.msg.Body, `{"statesFilter":[],"typesFilter":[]}`)
		}
		resp := kmsg.NewPtrListGroupsResponse()
		decode(t, resp, v, b)
		if resp.ErrorCode != 0 || len(resp.Groups) != 1 || resp.Groups[0].Group != "g1" || resp.Groups[0].ProtocolType != "consumer" {
			t.Fatalf("v%d %+v", v, resp)
		}
		if v >= 5 && (resp.Groups[0].GroupState != "Stable" || resp.Groups[0].GroupType != "classic") {
			t.Fatalf("v%d %+v", v, resp.Groups[0])
		}
	}
	for _, err := range fallbackErrs {
		r := New((&fakeHost{}).fail(err))
		b, _ := do(t, r, kmsg.NewPtrListGroupsRequest(), 5)
		resp := kmsg.NewPtrListGroupsResponse()
		decode(t, resp, 5, b)
		if resp.ErrorCode != 15 || len(resp.Groups) != 0 {
			t.Fatalf("%v: %+v", err, resp)
		}
	}
}

func TestDescribeGroups(t *testing.T) {
	meta, assign := []byte{0, 0, 0, 0, 0, 0, 255, 255, 255, 255}, []byte{0, 0, 0, 0, 0, 1}
	body := `{"requireStable":false,"groups":[` +
		`{"groupId":"g1","error":0,"groupState":"Stable","protocolType":"consumer","protocolData":"range",` +
		`"members":[{"memberId":"m-c1-1","groupInstanceId":null,"clientId":"app","clientHost":"/127.0.0.1",` +
		`"memberMetadata":"` + base64.StdEncoding.EncodeToString(meta) + `","memberAssignment":"` + base64.StdEncoding.EncodeToString(assign) + `"}]},` +
		`{"groupId":"sim","error":69,"message":"Group sim is not a classic group.","groupState":"Dead","protocolType":"","protocolData":"","members":[]},` +
		`{"groupId":"mid","error":0,"groupState":"PreparingRebalance","protocolType":"consumer","protocolData":"",` +
		`"members":[{"memberId":"m-c2-1","groupInstanceId":null,"clientId":"app","clientHost":"/127.0.0.1","memberMetadata":"","memberAssignment":""}]}]}`
	for _, v := range []int16{0, 5, 6} {
		f := (&fakeHost{}).answer(body)
		r := New(f)
		req := kmsg.NewPtrDescribeGroupsRequest()
		req.Groups = []string{"g1", "sim", "mid", "missing"}
		b, _ := do(t, r, req, v)
		c := f.only(t)
		if c.msg.API != "describeGroups" {
			t.Fatalf("%+v", c.msg)
		}
		jsonEq(t, c.msg.Body, `{"groups":["g1","sim","mid","missing"]}`)
		resp := kmsg.NewPtrDescribeGroupsResponse()
		decode(t, resp, v, b)
		if len(resp.Groups) != 4 {
			t.Fatalf("v%d %+v", v, resp)
		}
		g := resp.Groups[0]
		if g.ErrorCode != 0 || g.State != "Stable" || g.Protocol != "range" || len(g.Members) != 1 {
			t.Fatalf("v%d %+v", v, g)
		}
		m := g.Members[0]
		if m.MemberID != "m-c1-1" || m.ClientID != "app" || m.ClientHost != "/127.0.0.1" ||
			!bytes.Equal(m.ProtocolMetadata, meta) || !bytes.Equal(m.MemberAssignment, assign) {
			t.Fatalf("v%d %+v", v, m)
		}
		if s := resp.Groups[1]; s.ErrorCode != 69 || s.State != "Dead" {
			t.Fatalf("v%d %+v", v, s)
		} else if v >= 6 && (s.ErrorMessage == nil || *s.ErrorMessage != "Group sim is not a classic group.") {
			t.Fatalf("v%d message %v", v, s.ErrorMessage)
		}
		if mid := resp.Groups[2]; mid.State != "PreparingRebalance" || len(mid.Members) != 1 || len(mid.Members[0].MemberAssignment) != 0 {
			t.Fatalf("v%d %+v", v, mid)
		}
		if miss := resp.Groups[3]; miss.Group != "missing" || miss.ErrorCode != 15 {
			t.Fatalf("v%d left out: %+v", v, miss)
		}
	}
	for _, err := range fallbackErrs {
		r := New((&fakeHost{}).fail(err))
		req := kmsg.NewPtrDescribeGroupsRequest()
		req.Groups = []string{"g1"}
		b, _ := do(t, r, req, 6)
		resp := kmsg.NewPtrDescribeGroupsResponse()
		decode(t, resp, 6, b)
		if len(resp.Groups) != 1 || resp.Groups[0].ErrorCode != 15 {
			t.Fatalf("%v: %+v", err, resp)
		}
	}
}

// ---------- static members (group.instance.id) ----------

// SyncGroup v3+, Heartbeat v3+ and OffsetCommit v7+ carry the static
// member's instance id, which the coordinator checks against the member id
// (FENCED_INSTANCE_ID); older versions have none and send none.
func TestGroupInstanceIDForwarded(t *testing.T) {
	cases := []struct {
		name    string
		req     func() kmsg.Request
		with    int16
		without int16
		answer  string
		want    func(instance string) string
	}{
		{"syncGroup", func() kmsg.Request {
			req := syncReq()
			req.InstanceID = strp("i1")
			return req
		}, 3, 2, `{"error":82}`, func(instance string) string {
			return `{"groupId":"g1","generationId":1,"memberId":"m-c1-1"` + instance + `,"assignments":[]}`
		}},
		{"heartbeat", func() kmsg.Request {
			req := kmsg.NewPtrHeartbeatRequest()
			req.Group, req.Generation, req.MemberID, req.InstanceID = "g1", 1, "m-c1-1", strp("i1")
			return req
		}, 3, 2, `{"error":82}`, func(instance string) string {
			return `{"groupId":"g1","generationId":1,"memberId":"m-c1-1"` + instance + `}`
		}},
		{"offsetCommit", func() kmsg.Request {
			req := kmsg.NewPtrOffsetCommitRequest()
			req.Group, req.Generation, req.MemberID, req.InstanceID = "g1", 1, "m-c1-1", strp("i1")
			return req
		}, 7, 6, `{"topics":[]}`, func(instance string) string {
			return `{"groupId":"g1","generationId":1,"memberId":"m-c1-1"` + instance + `,"topics":[]}`
		}},
	}
	for _, c := range cases {
		for _, v := range []int16{c.without, c.with} {
			f := (&fakeHost{}).answer(c.answer)
			r := New(f)
			do(t, r, c.req(), v)
			call := f.only(t)
			if call.msg.API != c.name {
				t.Fatalf("%s v%d: api %q", c.name, v, call.msg.API)
			}
			instance := ""
			if v == c.with {
				instance = `,"groupInstanceId":"i1"`
			}
			jsonEq(t, call.msg.Body, c.want(instance))
		}
	}
}

func TestSyncGroupFencedInstanceID(t *testing.T) {
	f := (&fakeHost{}).answer(`{"error":82}`)
	r := New(f)
	req := syncReq()
	req.InstanceID = strp("i1")
	b, _ := do(t, r, req, 5)
	resp := kmsg.NewPtrSyncGroupResponse()
	decode(t, resp, 5, b)
	if resp.ErrorCode != 82 || resp.Protocol != nil || resp.ProtocolType != nil {
		t.Fatalf("resp %+v", resp)
	}
}

// A static member leaves by its instance id; an admin removes instances by
// instance id alone (empty member ids), so the answers are matched by
// position and instance id, not by member id.
func TestLeaveGroupByInstanceID(t *testing.T) {
	f := (&fakeHost{}).answer(`{"error":0,"members":[
	  {"memberId":"","groupInstanceId":"i1","error":0},
	  {"memberId":"","groupInstanceId":"i2","error":25},
	  {"memberId":"m-c1-1","groupInstanceId":"i3","error":82}]}`)
	r := New(f)
	req := kmsg.NewPtrLeaveGroupRequest()
	req.Group = "g1"
	for _, m := range []struct {
		id       string
		instance *string
	}{{"", strp("i1")}, {"", strp("i2")}, {"m-c1-1", strp("i3")}, {"m-c9-1", nil}} {
		lm := kmsg.NewLeaveGroupRequestMember()
		lm.MemberID, lm.InstanceID = m.id, m.instance
		req.Members = append(req.Members, lm)
	}
	b, _ := do(t, r, req, 5)
	jsonEq(t, f.only(t).msg.Body, `{"groupId":"g1","members":[{"memberId":"","groupInstanceId":"i1"},{"memberId":"","groupInstanceId":"i2"},
		{"memberId":"m-c1-1","groupInstanceId":"i3"},{"memberId":"m-c9-1"}]}`)
	resp := kmsg.NewPtrLeaveGroupResponse()
	decode(t, resp, 5, b)
	got := []int16{}
	for _, m := range resp.Members {
		got = append(got, m.ErrorCode)
	}
	// The last member the host left out: the fallback.
	if len(got) != 4 || got[0] != 0 || got[1] != 25 || got[2] != 82 || got[3] != 15 {
		t.Fatalf("member errors %v", got)
	}
	if resp.Members[1].InstanceID == nil || *resp.Members[1].InstanceID != "i2" {
		t.Fatalf("instance ids %+v", resp.Members)
	}
}

// A static leader that rejoined a stable group skips the assignment (v9+).
func TestJoinGroupSkipAssignment(t *testing.T) {
	for _, v := range []int16{8, 9} {
		f := (&fakeHost{}).answer(`{"error":0,"generationId":3,"protocolName":"range","leader":"m-c1-2","memberId":"m-c1-2","skipAssignment":true,
		  "members":[{"memberId":"m-c1-2","groupInstanceId":"i1","metadata":"bWV0YQ=="}]}`)
		r := New(f)
		req := joinReq(60000)
		req.InstanceID = strp("i1")
		b, _ := do(t, r, req, v)
		resp := kmsg.NewPtrJoinGroupResponse()
		decode(t, resp, v, b)
		if resp.ErrorCode != 0 || resp.MemberID != "m-c1-2" || resp.SkipAssignment != (v >= 9) {
			t.Fatalf("v%d resp %+v", v, resp)
		}
	}
}
