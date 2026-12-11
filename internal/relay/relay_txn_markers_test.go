package relay

import (
	"strings"
	"testing"
	"time"

	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/hostlink"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// DescribeProducers: the partitions go to the host; its producers map to the
// response in the request's order, with the host's message, and a partition
// the host left out gets 7.
func TestDescribeProducers(t *testing.T) {
	f := (&fakeHost{}).answer(`{"topics":[{"name":"orders","partitions":[
		{"partition":1,"error":6,"message":"not a replica","activeProducers":[]},
		{"partition":0,"error":0,"activeProducers":[
			{"producerId":4001,"producerEpoch":2,"lastSequence":9,"lastTimestamp":1795500001200,"coordinatorEpoch":-1,"currentTxnStartOffset":17},
			{"producerId":4002,"producerEpoch":0,"lastSequence":3,"lastTimestamp":1795500002400,"coordinatorEpoch":0,"currentTxnStartOffset":-1}]}]}]}`)
	r := New(f)
	req := kmsg.NewPtrDescribeProducersRequest()
	rt := kmsg.NewDescribeProducersRequestTopic()
	rt.Topic, rt.Partitions = "orders", []int32{0, 1, 2}
	req.Topics = append(req.Topics, rt)
	b, _ := do(t, r, req, 0)
	c := f.only(t)
	if c.msg.API != "describeProducers" || c.timeout != 30*time.Second {
		t.Fatalf("request %+v", c.msg)
	}
	jsonEq(t, c.msg.Body, `{"topics":[{"name":"orders","partitions":[0,1,2]}]}`)
	resp := kmsg.NewPtrDescribeProducersResponse()
	decode(t, resp, 0, b)
	if len(resp.Topics) != 1 || resp.Topics[0].Topic != "orders" || len(resp.Topics[0].Partitions) != 3 {
		t.Fatalf("resp %+v", resp)
	}
	p := resp.Topics[0].Partitions
	if p[0].Partition != 0 || p[0].ErrorCode != 0 || len(p[0].ActiveProducers) != 2 {
		t.Fatalf("partition 0 %+v", p[0])
	}
	a := p[0].ActiveProducers[0]
	if a.ProducerID != 4001 || a.ProducerEpoch != 2 || a.LastSequence != 9 || a.LastTimestamp != 1795500001200 ||
		a.CoordinatorEpoch != -1 || a.CurrentTxnStartOffset != 17 {
		t.Fatalf("producer %+v", a)
	}
	if p[0].ActiveProducers[1].CurrentTxnStartOffset != -1 || p[0].ActiveProducers[1].CoordinatorEpoch != 0 {
		t.Fatalf("producer %+v", p[0].ActiveProducers[1])
	}
	if p[1].Partition != 1 || p[1].ErrorCode != 6 || p[1].ErrorMessage == nil || *p[1].ErrorMessage != "not a replica" {
		t.Fatalf("partition 1 %+v", p[1])
	}
	if p[2].Partition != 2 || p[2].ErrorCode != 7 {
		t.Fatalf("partition 2 %+v", p[2])
	}
}

// WriteTxnMarkers: the markers go to the host with the transaction version
// from v2 (0 before); the answer maps to the request's markers and
// partitions, and a host message (no field for it) is logged.
func TestWriteTxnMarkers(t *testing.T) {
	for _, v := range []int16{1, 2} {
		buf := captureLog(t)
		f := (&fakeHost{}).answer(`{"markers":[
			{"producerId":4001,"topics":[{"name":"orders","partitions":[{"partition":0,"error":0},{"partition":1,"error":47,"message":"Epoch of producer 4001 is 0, which is smaller than the last seen epoch 1"}]}]},
			{"producerId":4002,"topics":[{"name":"orders","partitions":[{"partition":0,"error":6}]}]}]}`)
		r := New(f)
		req := kmsg.NewPtrWriteTxnMarkersRequest()
		m := kmsg.NewWriteTxnMarkersRequestMarker()
		m.ProducerID, m.ProducerEpoch, m.Committed, m.CoordinatorEpoch, m.TransactionVersion = 4001, 0, false, 3, 1
		mt := kmsg.NewWriteTxnMarkersRequestMarkerTopic()
		mt.Topic, mt.Partitions = "orders", []int32{0, 1}
		m.Topics = append(m.Topics, mt)
		m2 := kmsg.NewWriteTxnMarkersRequestMarker()
		m2.ProducerID, m2.ProducerEpoch, m2.Committed = 4002, 5, true
		mt2 := kmsg.NewWriteTxnMarkersRequestMarkerTopic()
		mt2.Topic, mt2.Partitions = "orders", []int32{0, 3}
		m2.Topics = append(m2.Topics, mt2)
		req.Markers = append(req.Markers, m, m2)
		b, _ := do(t, r, req, v)
		c := f.only(t)
		if c.msg.API != "writeTxnMarkers" || c.timeout != 30*time.Second {
			t.Fatalf("v%d request %+v", v, c.msg)
		}
		tv := map[int16]string{1: "0", 2: "1"}[v]
		jsonEq(t, c.msg.Body, `{"markers":[
			{"producerId":4001,"producerEpoch":0,"committed":false,"coordinatorEpoch":3,"transactionVersion":`+tv+`,"topics":[{"name":"orders","partitions":[0,1]}]},
			{"producerId":4002,"producerEpoch":5,"committed":true,"coordinatorEpoch":0,"transactionVersion":0,"topics":[{"name":"orders","partitions":[0,3]}]}]}`)
		resp := kmsg.NewPtrWriteTxnMarkersResponse()
		decode(t, resp, v, b)
		if len(resp.Markers) != 2 || resp.Markers[0].ProducerID != 4001 || resp.Markers[1].ProducerID != 4002 {
			t.Fatalf("v%d markers %+v", v, resp.Markers)
		}
		p := resp.Markers[0].Topics[0].Partitions
		if resp.Markers[0].Topics[0].Topic != "orders" || len(p) != 2 || p[0].ErrorCode != 0 || p[1].Partition != 1 || p[1].ErrorCode != 47 {
			t.Fatalf("v%d marker 0 %+v", v, resp.Markers[0])
		}
		p = resp.Markers[1].Topics[0].Partitions
		if len(p) != 2 || p[0].ErrorCode != 6 || p[1].Partition != 3 || p[1].ErrorCode != 7 {
			t.Fatalf("v%d marker 1 %+v", v, resp.Markers[1])
		}
		if got := buf.String(); !strings.Contains(got, "writeTxnMarkers producer 4001 orders-1: error 47") {
			t.Fatalf("v%d log %q", v, got)
		}
	}
}

// No host or a timeout: 7 for every partition of both APIs.
func TestTxnMarkersFallback(t *testing.T) {
	for _, err := range []error{hostlink.ErrTimeout, hostlink.ErrNoHost} {
		r := New((&fakeHost{}).fail(err).fail(err))
		dp := kmsg.NewPtrDescribeProducersRequest()
		rt := kmsg.NewDescribeProducersRequestTopic()
		rt.Topic, rt.Partitions = "orders", []int32{0}
		dp.Topics = append(dp.Topics, rt)
		b, _ := do(t, r, dp, 0)
		d := kmsg.NewPtrDescribeProducersResponse()
		decode(t, d, 0, b)
		if len(d.Topics) != 1 || len(d.Topics[0].Partitions) != 1 || d.Topics[0].Partitions[0].ErrorCode != 7 {
			t.Fatalf("%v describe %+v", err, d)
		}
		wm := kmsg.NewPtrWriteTxnMarkersRequest()
		m := kmsg.NewWriteTxnMarkersRequestMarker()
		m.ProducerID = 4001
		mt := kmsg.NewWriteTxnMarkersRequestMarkerTopic()
		mt.Topic, mt.Partitions = "orders", []int32{0}
		m.Topics = append(m.Topics, mt)
		wm.Markers = append(wm.Markers, m)
		b, _ = do(t, r, wm, 1)
		w := kmsg.NewPtrWriteTxnMarkersResponse()
		decode(t, w, 1, b)
		if len(w.Markers) != 1 || w.Markers[0].ProducerID != 4001 || w.Markers[0].Topics[0].Partitions[0].ErrorCode != 7 {
			t.Fatalf("%v markers %+v", err, w)
		}
	}
}
