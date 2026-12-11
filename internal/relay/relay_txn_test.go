package relay

import (
	"testing"
	"time"

	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/hostlink"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// txnBatch is an idempotent batch with the transactional attribute bit on.
func txnBatch(pid int64, epoch int16, seq int32, recs ...kmsg.Record) []byte {
	b := idemBatch(pid, epoch, seq, recs...)
	b[attrsOff+1] |= txnBit
	reCRC(b)
	return b
}

// Protocol v4: a transactional batch rides as "txn":true on its partition;
// a plain idempotent one carries no txn field.
func TestProduceForwardsTransactionalBit(t *testing.T) {
	f := (&fakeHost{}).answer(`{"throttleTimeMs":0,"topics":[{"name":"orders","partitions":[
		{"partition":0,"error":0,"baseOffset":3},{"partition":1,"error":48,"message":"not in the transaction"}]}]}`)
	r := New(f)
	req := produceReq(-1, 1000, produceTopic("orders", [16]byte{},
		producePart(0, txnBatch(4001, 1, 0, kmsg.Record{Value: []byte("x")})),
		producePart(1, idemBatch(4001, 1, 0, kmsg.Record{Value: []byte("y")})),
	))
	req.TransactionID = strp("tx-1")
	b, _ := do(t, r, req, 9)
	jsonEq(t, f.only(t).msg.Body, `{"acks":-1,"timeoutMs":1000,"transactionalId":"tx-1","topics":[{"name":"orders","partitions":[
		{"partition":0,"producerId":4001,"producerEpoch":1,"baseSequence":0,"txn":true,"records":[{"key":null,"value":"eA==","headers":0}]},
		{"partition":1,"producerId":4001,"producerEpoch":1,"baseSequence":0,"records":[{"key":null,"value":"eQ==","headers":0}]}]}]}`)
	resp := kmsg.NewPtrProduceResponse()
	decode(t, resp, 9, b)
	p := resp.Topics[0].Partitions
	if p[0].ErrorCode != 0 || p[0].BaseOffset != 3 || p[1].ErrorCode != 48 {
		t.Fatalf("resp %+v", p)
	}
}

// read_committed: the isolation level goes to the host, the host's LSO comes
// back as LastStableOffset, and a tail gap skips to the LSO, not past an
// open transaction to the high watermark. read_uncommitted skips to the HW.
func TestFetchReadCommittedLSO(t *testing.T) {
	const ans = `{"topics":[{"name":"orders","partitions":[
	  {"partition":0,"error":0,"highWatermark":9,"lastStableOffset":6,"logStartOffset":0,"records":[]},
	  {"partition":1,"error":0,"highWatermark":4,"logStartOffset":0,"records":[]}]}]}`
	for _, iso := range []int8{0, 1} {
		f := (&fakeHost{}).answer(ans)
		r := New(f)
		req := fetchReq(0, fetchTopic("orders", [16]byte{}, fetchPart(0, 2), fetchPart(1, 1)))
		req.IsolationLevel = iso
		b, _ := do(t, r, req, 12)
		want := `{"maxWaitMs":0,"minBytes":1,"maxBytes":52428800,"isolationLevel":` + string(rune('0'+iso)) + `,"topics":[{"name":"orders","partitions":[
			{"partition":0,"fetchOffset":2,"partitionMaxBytes":1048576},{"partition":1,"fetchOffset":1,"partitionMaxBytes":1048576}]}]}`
		jsonEq(t, f.only(t).msg.Body, want)
		resp := kmsg.NewPtrFetchResponse()
		decode(t, resp, 12, b)
		p := resp.Topics[0].Partitions
		if p[0].HighWatermark != 9 || p[0].LastStableOffset != 6 || p[0].AbortedTransactions != nil {
			t.Fatalf("iso %d p0 %+v", iso, p[0])
		}
		if p[1].LastStableOffset != 4 { // absent: the high watermark
			t.Fatalf("iso %d p1 LSO %d", iso, p[1].LastStableOffset)
		}
		end := int64(9)
		if iso == 1 {
			end = 6
		}
		gap := splitBatches(t, p[0].RecordBatches)
		if len(gap) != 1 || gap[0].FirstOffset != 2 || int64(gap[0].LastOffsetDelta) != end-1-2 || gap[0].NumRecords != 0 {
			t.Fatalf("iso %d gap %+v", iso, gap)
		}
	}
}

// ListOffsets v2+ forwards the isolation level; v1 has none and sends 0.
func TestListOffsetsIsolationLevel(t *testing.T) {
	for _, v := range []int16{1, 2, 11} {
		f := (&fakeHost{}).answer(`{"topics":[{"name":"orders","partitions":[{"partition":0,"error":0,"offset":6,"timestamp":-1}]}]}`)
		r := New(f)
		req := listReq(listTopic("orders", listPart(0, -1)))
		req.IsolationLevel = 1
		do(t, r, req, v)
		want := "1"
		if v < 2 {
			want = "0"
		}
		jsonEq(t, f.only(t).msg.Body, `{"isolationLevel":`+want+`,"topics":[{"name":"orders","partitions":[{"partition":0,"timestamp":-1}]}]}`)
	}
}

// OffsetFetch v7+ forwards RequireStable; a pending transactional offset is
// the host's partition error 88, passed on.
func TestOffsetFetchRequireStable(t *testing.T) {
	for _, v := range []int16{6, 7, 8} {
		f := (&fakeHost{}).answer(`{"groups":[{"groupId":"g1","error":0,"topics":[{"name":"orders","partitions":[
			{"partition":0,"offset":-1,"metadata":null,"error":88}]}]}]}`)
		r := New(f)
		req := kmsg.NewPtrOffsetFetchRequest()
		req.RequireStable = true
		if v < 8 {
			req.Group = "g1"
			rt := kmsg.NewOffsetFetchRequestTopic()
			rt.Topic, rt.Partitions = "orders", []int32{0}
			req.Topics = append(req.Topics, rt)
		} else {
			rg := kmsg.NewOffsetFetchRequestGroup()
			rg.Group = "g1"
			rt := kmsg.NewOffsetFetchRequestGroupTopic()
			rt.Topic, rt.Partitions = "orders", []int32{0}
			rg.Topics = append(rg.Topics, rt)
			req.Groups = append(req.Groups, rg)
		}
		b, _ := do(t, r, req, v)
		want := "true"
		if v < 7 {
			want = "false"
		}
		jsonEq(t, f.only(t).msg.Body, `{"requireStable":`+want+`,"groups":[{"groupId":"g1","topics":[{"name":"orders","partitions":[0]}]}]}`)
		resp := kmsg.NewPtrOffsetFetchResponse()
		decode(t, resp, v, b)
		code := int16(-1)
		if v < 8 {
			code = resp.Topics[0].Partitions[0].ErrorCode
		} else {
			code = resp.Groups[0].Topics[0].Partitions[0].ErrorCode
		}
		if code != 88 {
			t.Fatalf("v%d partition error %d", v, code)
		}
	}
}

func TestAddPartitionsToTxn(t *testing.T) {
	for _, v := range []int16{0, 3} {
		f := (&fakeHost{}).answer(`{"topics":[{"name":"orders","partitions":[{"partition":0,"error":0},{"partition":1,"error":90,"message":"fenced"}]}]}`)
		r := New(f)
		req := kmsg.NewPtrAddPartitionsToTxnRequest()
		req.TransactionalID, req.ProducerID, req.ProducerEpoch = "tx-1", 4001, 2
		rt := kmsg.NewAddPartitionsToTxnRequestTopic()
		rt.Topic, rt.Partitions = "orders", []int32{0, 1, 2}
		req.Topics = append(req.Topics, rt)
		b, _ := do(t, r, req, v)
		c := f.only(t)
		if c.msg.API != "addPartitionsToTxn" || c.timeout != 30*time.Second {
			t.Fatalf("v%d request %+v", v, c.msg)
		}
		jsonEq(t, c.msg.Body, `{"transactionalId":"tx-1","producerId":4001,"producerEpoch":2,"topics":[{"name":"orders","partitions":[0,1,2]}]}`)
		resp := kmsg.NewPtrAddPartitionsToTxnResponse()
		decode(t, resp, v, b)
		p := resp.Topics[0].Partitions
		// Partition 2, left out by the host, gets the fallback 15.
		if resp.Topics[0].Topic != "orders" || len(p) != 3 || p[0].ErrorCode != 0 || p[1].ErrorCode != 90 || p[2].ErrorCode != 15 {
			t.Fatalf("v%d resp %+v", v, resp)
		}
	}
}

func TestAddOffsetsToTxnAndEndTxn(t *testing.T) {
	f := (&fakeHost{}).answer(`{"error":0}`).answer(`{"error":48,"message":"no open transaction"}`)
	r := New(f)
	add := kmsg.NewPtrAddOffsetsToTxnRequest()
	add.TransactionalID, add.ProducerID, add.ProducerEpoch, add.Group = "tx-1", 4001, 2, "g1"
	b, _ := do(t, r, add, 4)
	jsonEq(t, f.calls[0].msg.Body, `{"transactionalId":"tx-1","producerId":4001,"producerEpoch":2,"groupId":"g1"}`)
	addResp := kmsg.NewPtrAddOffsetsToTxnResponse()
	decode(t, addResp, 4, b)
	if f.calls[0].msg.API != "addOffsetsToTxn" || addResp.ErrorCode != 0 {
		t.Fatalf("addOffsetsToTxn %+v", addResp)
	}

	end := kmsg.NewPtrEndTxnRequest()
	end.TransactionalID, end.ProducerID, end.ProducerEpoch, end.Commit = "tx-1", 4001, 2, true
	b, _ = do(t, r, end, 4)
	jsonEq(t, f.calls[1].msg.Body, `{"transactionalId":"tx-1","producerId":4001,"producerEpoch":2,"committed":true}`)
	endResp := kmsg.NewPtrEndTxnResponse()
	decode(t, endResp, 4, b)
	if f.calls[1].msg.API != "endTxn" || endResp.ErrorCode != 48 {
		t.Fatalf("endTxn %+v", endResp)
	}
}

// Transaction version 2: EndTxn v5 answers the producer id and epoch the
// end bumped to, from the host; an error answers -1, as Kafka does.
func TestEndTxnV5ProducerFields(t *testing.T) {
	f := (&fakeHost{}).answer(`{"error":0,"producerId":4001,"producerEpoch":3}`).answer(`{"error":90}`)
	r := New(f)
	end := kmsg.NewPtrEndTxnRequest()
	end.TransactionalID, end.ProducerID, end.ProducerEpoch, end.Commit = "tx-1", 4001, 2, true
	b, _ := do(t, r, end, 5)
	resp := kmsg.NewPtrEndTxnResponse()
	decode(t, resp, 5, b)
	if resp.ErrorCode != 0 || resp.ProducerID != 4001 || resp.ProducerEpoch != 3 {
		t.Fatalf("endTxn v5 %+v", resp)
	}
	b, _ = do(t, r, end, 5)
	resp = kmsg.NewPtrEndTxnResponse()
	decode(t, resp, 5, b)
	if resp.ErrorCode != 90 || resp.ProducerID != -1 || resp.ProducerEpoch != -1 {
		t.Fatalf("endTxn v5 fenced %+v", resp)
	}
}

func TestTxnOffsetCommit(t *testing.T) {
	for _, v := range []int16{0, 2, 3, 4, 5} {
		f := (&fakeHost{}).answer(`{"topics":[{"name":"orders","partitions":[{"partition":0,"error":0}]}]}`)
		r := New(f)
		req := kmsg.NewPtrTxnOffsetCommitRequest()
		req.TransactionalID, req.Group, req.ProducerID, req.ProducerEpoch = "tx-1", "g1", 4001, 2
		req.Generation, req.MemberID, req.InstanceID = 5, "m-c1-1", strp("i1")
		rt := kmsg.NewTxnOffsetCommitRequestTopic()
		rt.Topic = "orders"
		for _, p := range []int32{0, 1} {
			rp := kmsg.NewTxnOffsetCommitRequestTopicPartition()
			rp.Partition, rp.Offset = p, 42+int64(p)
			rt.Partitions = append(rt.Partitions, rp)
		}
		req.Topics = append(req.Topics, rt)
		b, _ := do(t, r, req, v)
		member := `"generationId":-1,"memberId":"","groupInstanceId":null`
		if v >= 3 {
			member = `"generationId":5,"memberId":"m-c1-1","groupInstanceId":"i1"`
		}
		jsonEq(t, f.only(t).msg.Body, `{"transactionalId":"tx-1","producerId":4001,"producerEpoch":2,"groupId":"g1",`+member+`,
			"topics":[{"name":"orders","partitions":[{"partition":0,"offset":42,"metadata":null},{"partition":1,"offset":43,"metadata":null}]}]}`)
		resp := kmsg.NewPtrTxnOffsetCommitResponse()
		decode(t, resp, v, b)
		p := resp.Topics[0].Partitions
		if len(p) != 2 || p[0].ErrorCode != 0 || p[1].ErrorCode != 15 {
			t.Fatalf("v%d resp %+v", v, resp)
		}
	}
}

// No host answer: every transaction API answers 15 COORDINATOR_NOT_AVAILABLE.
func TestTxnFallback(t *testing.T) {
	for _, err := range []error{hostlink.ErrTimeout, hostlink.ErrNoHost} {
		r := New((&fakeHost{}).fail(err).fail(err).fail(err).fail(err))
		ap := kmsg.NewPtrAddPartitionsToTxnRequest()
		rt := kmsg.NewAddPartitionsToTxnRequestTopic()
		rt.Topic, rt.Partitions = "orders", []int32{0}
		ap.Topics = append(ap.Topics, rt)
		b, _ := do(t, r, ap, 3)
		apResp := kmsg.NewPtrAddPartitionsToTxnResponse()
		decode(t, apResp, 3, b)
		b, _ = do(t, r, kmsg.NewPtrAddOffsetsToTxnRequest(), 3)
		aoResp := kmsg.NewPtrAddOffsetsToTxnResponse()
		decode(t, aoResp, 3, b)
		b, _ = do(t, r, kmsg.NewPtrEndTxnRequest(), 3)
		etResp := kmsg.NewPtrEndTxnResponse()
		decode(t, etResp, 3, b)
		tc := kmsg.NewPtrTxnOffsetCommitRequest()
		tct := kmsg.NewTxnOffsetCommitRequestTopic()
		tct.Topic = "orders"
		tct.Partitions = append(tct.Partitions, kmsg.NewTxnOffsetCommitRequestTopicPartition())
		tc.Topics = append(tc.Topics, tct)
		b, _ = do(t, r, tc, 3)
		tcResp := kmsg.NewPtrTxnOffsetCommitResponse()
		decode(t, tcResp, 3, b)
		if apResp.Topics[0].Partitions[0].ErrorCode != 15 || aoResp.ErrorCode != 15 || etResp.ErrorCode != 15 || tcResp.Topics[0].Partitions[0].ErrorCode != 15 {
			t.Fatalf("%v: %+v %+v %+v %+v", err, apResp, aoResp, etResp, tcResp)
		}
	}
}

// FindCoordinator key type 1 (transaction) is relayed like a group lookup.
func TestFindCoordinatorTransactionKey(t *testing.T) {
	f := (&fakeHost{}).answer(`{"coordinators":[{"key":"tx-1","error":0,"nodeId":3,"host":"127.0.0.1","port":19094}]}`)
	r := New(f)
	req := kmsg.NewPtrFindCoordinatorRequest()
	req.CoordinatorType = 1
	req.CoordinatorKeys = []string{"tx-1"}
	b, _ := do(t, r, req, 4)
	jsonEq(t, f.only(t).msg.Body, `{"keyType":1,"keys":["tx-1"]}`)
	resp := kmsg.NewPtrFindCoordinatorResponse()
	decode(t, resp, 4, b)
	if len(resp.Coordinators) != 1 || resp.Coordinators[0].NodeID != 3 || resp.Coordinators[0].Port != 19094 {
		t.Fatalf("resp %+v", resp)
	}
}
