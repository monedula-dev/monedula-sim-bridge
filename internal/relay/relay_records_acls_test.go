package relay

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"
)

// ---------- DeleteRecords ----------

func deleteRecordsReq(parts map[string][][2]int64, order ...string) *kmsg.DeleteRecordsRequest {
	req := kmsg.NewPtrDeleteRecordsRequest()
	req.TimeoutMillis = 30000
	for _, name := range order {
		rt := kmsg.NewDeleteRecordsRequestTopic()
		rt.Topic = name
		for _, po := range parts[name] {
			rp := kmsg.NewDeleteRecordsRequestTopicPartition()
			rp.Partition, rp.Offset = int32(po[0]), po[1]
			rt.Partitions = append(rt.Partitions, rp)
		}
		req.Topics = append(req.Topics, rt)
	}
	return req
}

func TestDeleteRecords(t *testing.T) {
	const answer = `{"topics":[{"name":"orders","partitions":[` +
		`{"partition":0,"error":0,"lowWatermark":12},` +
		`{"partition":1,"error":1,"message":"Cannot increment the log start offset to 99 of partition orders-1 since it is larger than the high watermark 40","lowWatermark":-1}]},` +
		`{"name":"compacted","partitions":[{"partition":0,"error":44,"lowWatermark":-1}]}]}`
	req := deleteRecordsReq(map[string][][2]int64{
		"orders":    {{0, -1}, {1, 99}, {2, 5}},
		"compacted": {{0, 3}},
	}, "orders", "compacted")
	for _, v := range []int16{0, 2} {
		f := (&fakeHost{}).answer(answer)
		r := New(f)
		out, respond := do(t, r, req, v)
		if !respond {
			t.Fatal("no response")
		}
		c := f.only(t)
		if c.msg.API != "deleteRecords" {
			t.Fatalf("%+v", c.msg)
		}
		jsonEq(t, c.msg.Body, `{"timeoutMs":30000,"topics":[`+
			`{"name":"orders","partitions":[{"partition":0,"offset":-1},{"partition":1,"offset":99},{"partition":2,"offset":5}]},`+
			`{"name":"compacted","partitions":[{"partition":0,"offset":3}]}]}`)
		resp := kmsg.NewPtrDeleteRecordsResponse()
		decode(t, resp, v, out)
		if len(resp.Topics) != 2 || resp.Topics[0].Topic != "orders" || len(resp.Topics[0].Partitions) != 3 {
			t.Fatalf("v%d %+v", v, resp)
		}
		p := resp.Topics[0].Partitions
		if p[0].ErrorCode != 0 || p[0].LowWatermark != 12 || p[1].ErrorCode != 1 || p[1].LowWatermark != -1 {
			t.Fatalf("v%d %+v", v, p)
		}
		// The host left orders-2 out: timed out.
		if p[2].Partition != 2 || p[2].ErrorCode != 7 || p[2].LowWatermark != -1 {
			t.Fatalf("v%d %+v", v, p[2])
		}
		if q := resp.Topics[1].Partitions[0]; q.ErrorCode != 44 || q.LowWatermark != -1 {
			t.Fatalf("v%d %+v", v, q)
		}
	}
	for _, err := range fallbackErrs {
		r := New((&fakeHost{}).fail(err))
		out, _ := do(t, r, deleteRecordsReq(map[string][][2]int64{"orders": {{0, 4}}}, "orders"), 2)
		resp := kmsg.NewPtrDeleteRecordsResponse()
		decode(t, resp, 2, out)
		if q := resp.Topics[0].Partitions[0]; q.ErrorCode != 7 || q.LowWatermark != -1 {
			t.Fatalf("%v: %+v", err, q)
		}
	}
}

func TestDeleteRecordsEmptyRequestSkipsHost(t *testing.T) {
	f := &fakeHost{}
	r := New(f)
	out, _ := do(t, r, kmsg.NewPtrDeleteRecordsRequest(), 2)
	if len(f.calls) != 0 {
		t.Fatalf("host called: %+v", f.calls)
	}
	resp := kmsg.NewPtrDeleteRecordsResponse()
	decode(t, resp, 2, out)
	if len(resp.Topics) != 0 {
		t.Fatalf("%+v", resp)
	}
}

// ---------- ACLs: no authorizer ----------

func TestACLsAnswerSecurityDisabledWithoutHost(t *testing.T) {
	for v := int16(1); v <= 3; v++ {
		f := &fakeHost{}
		r := New(f)

		out, _ := do(t, r, kmsg.NewPtrDescribeACLsRequest(), v)
		dresp := kmsg.NewPtrDescribeACLsResponse()
		decode(t, dresp, v, out)
		if dresp.ErrorCode != 54 || dresp.ErrorMessage == nil || *dresp.ErrorMessage != "No Authorizer is configured on the broker" || len(dresp.Resources) != 0 {
			t.Fatalf("v%d describe %+v", v, dresp)
		}

		creq := kmsg.NewPtrCreateACLsRequest()
		creq.Creations = append(creq.Creations, kmsg.NewCreateACLsRequestCreation(), kmsg.NewCreateACLsRequestCreation())
		out, _ = do(t, r, creq, v)
		cresp := kmsg.NewPtrCreateACLsResponse()
		decode(t, cresp, v, out)
		if len(cresp.Results) != 2 {
			t.Fatalf("v%d create %+v", v, cresp)
		}
		for _, res := range cresp.Results {
			if res.ErrorCode != 54 || res.ErrorMessage == nil || *res.ErrorMessage != "No Authorizer is configured." {
				t.Fatalf("v%d create %+v", v, res)
			}
		}

		dlreq := kmsg.NewPtrDeleteACLsRequest()
		dlreq.Filters = append(dlreq.Filters, kmsg.NewDeleteACLsRequestFilter())
		out, _ = do(t, r, dlreq, v)
		dlresp := kmsg.NewPtrDeleteACLsResponse()
		decode(t, dlresp, v, out)
		if len(dlresp.Results) != 1 || dlresp.Results[0].ErrorCode != 54 || dlresp.Results[0].ErrorMessage == nil ||
			*dlresp.Results[0].ErrorMessage != "No Authorizer is configured." || len(dlresp.Results[0].MatchingACLs) != 0 {
			t.Fatalf("v%d delete %+v", v, dlresp)
		}

		if len(f.calls) != 0 {
			t.Fatalf("v%d: ACL APIs reached the host: %+v", v, f.calls)
		}
	}
}
