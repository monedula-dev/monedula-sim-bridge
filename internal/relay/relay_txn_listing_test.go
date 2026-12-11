package relay

import (
	"strings"
	"testing"
	"time"

	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/hostlink"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// DescribeTransactions: the ids go to the host; its answer maps to the
// response in the request's order, an id the host left out gets 15, and a
// host message (no field for it) is logged.
func TestDescribeTransactions(t *testing.T) {
	buf := captureLog(t)
	f := (&fakeHost{}).answer(`{"transactionStates":[
		{"transactionalId":"tx-2","error":105,"message":"The transactionalId could not be found.",
		 "transactionState":"","transactionTimeoutMs":0,"transactionStartTimeMs":0,"producerId":0,"producerEpoch":0,"topics":[]},
		{"transactionalId":"tx-1","error":0,"transactionState":"Ongoing","transactionTimeoutMs":60000,
		 "transactionStartTimeMs":1795500001200,"producerId":4001,"producerEpoch":3,
		 "topics":[{"name":"orders","partitions":[0,2]},{"name":"__consumer_offsets","partitions":[17]}]}]}`)
	r := New(f)
	req := kmsg.NewPtrDescribeTransactionsRequest()
	req.TransactionalIDs = []string{"tx-1", "tx-2", "tx-3"}
	b, _ := do(t, r, req, 0)
	c := f.only(t)
	if c.msg.API != "describeTransactions" || c.timeout != 30*time.Second {
		t.Fatalf("request %+v", c.msg)
	}
	jsonEq(t, c.msg.Body, `{"transactionalIds":["tx-1","tx-2","tx-3"]}`)
	resp := kmsg.NewPtrDescribeTransactionsResponse()
	decode(t, resp, 0, b)
	s := resp.TransactionStates
	if len(s) != 3 || s[0].TransactionalID != "tx-1" || s[1].TransactionalID != "tx-2" || s[2].TransactionalID != "tx-3" {
		t.Fatalf("states %+v", s)
	}
	if s[0].ErrorCode != 0 || s[0].State != "Ongoing" || s[0].TimeoutMillis != 60000 || s[0].StartTimestamp != 1795500001200 ||
		s[0].ProducerID != 4001 || s[0].ProducerEpoch != 3 || len(s[0].Topics) != 2 ||
		s[0].Topics[0].Topic != "orders" || len(s[0].Topics[0].Partitions) != 2 || s[0].Topics[0].Partitions[1] != 2 ||
		s[0].Topics[1].Topic != "__consumer_offsets" || s[0].Topics[1].Partitions[0] != 17 {
		t.Fatalf("tx-1 %+v", s[0])
	}
	if s[1].ErrorCode != 105 || s[2].ErrorCode != 15 {
		t.Fatalf("errors %d %d", s[1].ErrorCode, s[2].ErrorCode)
	}
	if got := buf.String(); !strings.Contains(got, "describeTransactions tx-2: error 105") {
		t.Fatalf("log %q", got)
	}
}

// ListTransactions: the filters go to the host at the request's version (no
// duration filter before v1, no pattern before v2), the answer comes back.
func TestListTransactions(t *testing.T) {
	for _, v := range []int16{0, 1, 2} {
		f := (&fakeHost{}).answer(`{"error":0,"unknownStateFilters":["Bogus"],"transactionStates":[
			{"transactionalId":"tx-1","producerId":4001,"transactionState":"Ongoing"}]}`)
		r := New(f)
		req := kmsg.NewPtrListTransactionsRequest()
		req.StateFilters = []string{"Ongoing", "Bogus"}
		req.ProducerIDFilters = []int64{4001}
		req.DurationFilterMillis = 5000
		req.TransactionalIDPattern = strp("tx-.*")
		b, _ := do(t, r, req, v)
		c := f.only(t)
		if c.msg.API != "listTransactions" {
			t.Fatalf("v%d request %+v", v, c.msg)
		}
		want := map[int16]string{
			0: `{"stateFilters":["Ongoing","Bogus"],"producerIdFilters":[4001],"durationFilterMs":-1,"transactionalIdPattern":null}`,
			1: `{"stateFilters":["Ongoing","Bogus"],"producerIdFilters":[4001],"durationFilterMs":5000,"transactionalIdPattern":null}`,
			2: `{"stateFilters":["Ongoing","Bogus"],"producerIdFilters":[4001],"durationFilterMs":5000,"transactionalIdPattern":"tx-.*"}`,
		}[v]
		jsonEq(t, c.msg.Body, want)
		resp := kmsg.NewPtrListTransactionsResponse()
		decode(t, resp, v, b)
		if resp.ErrorCode != 0 || len(resp.UnknownStateFilters) != 1 || resp.UnknownStateFilters[0] != "Bogus" ||
			len(resp.TransactionStates) != 1 || resp.TransactionStates[0].TransactionalID != "tx-1" ||
			resp.TransactionStates[0].ProducerID != 4001 || resp.TransactionStates[0].TransactionState != "Ongoing" {
			t.Fatalf("v%d resp %+v", v, resp)
		}
	}
}

// Empty filters stay empty arrays; a host error (an invalid pattern, 128)
// reaches the client.
func TestListTransactionsNoFiltersAndError(t *testing.T) {
	f := (&fakeHost{}).answer(`{"error":128,"message":"Transaction ID pattern ` + "`(`" + ` is not a valid regular expression.","unknownStateFilters":[],"transactionStates":[]}`)
	r := New(f)
	b, _ := do(t, r, kmsg.NewPtrListTransactionsRequest(), 2)
	jsonEq(t, f.only(t).msg.Body, `{"stateFilters":[],"producerIdFilters":[],"durationFilterMs":-1,"transactionalIdPattern":null}`)
	resp := kmsg.NewPtrListTransactionsResponse()
	decode(t, resp, 2, b)
	if resp.ErrorCode != 128 || len(resp.TransactionStates) != 0 {
		t.Fatalf("resp %+v", resp)
	}
}

// No host or a timeout: 15 for every described id and for the listing.
func TestTxnListingFallback(t *testing.T) {
	for _, err := range []error{hostlink.ErrTimeout, hostlink.ErrNoHost} {
		r := New((&fakeHost{}).fail(err).fail(err))
		req := kmsg.NewPtrDescribeTransactionsRequest()
		req.TransactionalIDs = []string{"tx-1", "tx-2"}
		b, _ := do(t, r, req, 0)
		d := kmsg.NewPtrDescribeTransactionsResponse()
		decode(t, d, 0, b)
		if len(d.TransactionStates) != 2 || d.TransactionStates[0].ErrorCode != 15 || d.TransactionStates[1].ErrorCode != 15 {
			t.Fatalf("%v describe %+v", err, d)
		}
		b, _ = do(t, r, kmsg.NewPtrListTransactionsRequest(), 1)
		l := kmsg.NewPtrListTransactionsResponse()
		decode(t, l, 1, b)
		if l.ErrorCode != 15 || len(l.TransactionStates) != 0 {
			t.Fatalf("%v list %+v", err, l)
		}
	}
}
