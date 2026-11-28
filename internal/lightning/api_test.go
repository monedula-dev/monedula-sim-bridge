package lightning

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeTab is the host side: it records each statement and answers with
// answer, after release closes when one is set.
type fakeTab struct {
	mu      sync.Mutex
	seen    []HostQuery
	clients []string
	answer  string
	err     error
	release chan struct{}
}

// set changes the answer (and the error, and the release channel when non-nil).
func (f *fakeTab) set(answer string, err error, release chan struct{}) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.answer, f.err = answer, err
	if release != nil {
		f.release = release
	}
}

func (f *fakeTab) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.seen)
}

func (f *fakeTab) query(ctx context.Context, clientID string, q HostQuery) (json.RawMessage, error) {
	f.mu.Lock()
	f.seen = append(f.seen, q)
	f.clients = append(f.clients, clientID)
	rel, ans, err := f.release, f.answer, f.err
	f.mu.Unlock()
	if rel != nil {
		select {
		case <-rel:
		case <-ctx.Done():
			return nil, ErrTimeout
		}
	}
	if err != nil {
		return nil, err
	}
	return json.RawMessage(ans), nil
}

const answerRows = `{"table":"orders","columns":[{"name":"key","type":"VARCHAR","nullable":true},{"name":"ts","type":"BIGINT","nullable":true},{"name":"null","type":"BOOLEAN","nullable":false}],
"rows":[["k1",1200,true],["k2",1795000000123,false],[null,null,null]]}`

type rig struct {
	t    *testing.T
	tab  *fakeTab
	srv  *Server
	base string
	why  atomic.Value // string
}

func newRig(t *testing.T, opts Options) *rig {
	t.Helper()
	r := &rig{t: t, tab: &fakeTab{answer: answerRows}}
	opts.Query = r.tab.query
	r.why.Store("")
	opts.Unavailable = func() string { return r.why.Load().(string) }
	r.srv = NewServer(ServerOptions{API: opts})
	if err := r.srv.Open(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.srv.Close)
	r.base = "http://" + r.srv.Addr()
	return r
}

func (r *rig) do(method, path, body string, hdr map[string]string) (*http.Response, string) {
	r.t.Helper()
	url := path
	if strings.HasPrefix(path, "/") {
		url = r.base + path
	}
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		r.t.Fatal(err)
	}
	for k, v := range hdr {
		if k == "Host" {
			req.Host = v
		} else {
			req.Header.Set(k, v)
		}
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		r.t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if resp.Header.Get("Access-Control-Allow-Origin") != "" {
		r.t.Errorf("%s %s: a CORS header", method, path)
	}
	if !uuidRE.MatchString(resp.Header.Get("X-Request-Id")) {
		r.t.Errorf("%s %s: X-Request-Id %q", method, path, resp.Header.Get("X-Request-Id"))
	}
	return resp, string(b)
}

func (r *rig) post(body string) (*http.Response, string) {
	return r.do("POST", "/query/v1", body, map[string]string{"Content-Type": "application/json", "Authorization": "Basic c2ltOnNpbQ==", "User-Agent": "curl/8.5.0"})
}

var uuidRE = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

const okBody = `{"catalog_name":"env-sim","database_name":"lkc-sim","query":"SELECT key, ts FROM orders"}`

type errorsDoc struct {
	Errors []struct {
		ID     string `json:"id"`
		Status string `json:"status"`
		Code   string `json:"code"`
		Title  string `json:"title"`
		Detail string `json:"detail"`
		Source *struct {
			Pointer string `json:"pointer"`
		} `json:"source"`
	} `json:"errors"`
}

func decodeErrors(t *testing.T, body string) errorsDoc {
	t.Helper()
	var e errorsDoc
	if err := json.Unmarshal([]byte(body), &e); err != nil || len(e.Errors) != 1 {
		t.Fatalf("not one error in the errors shape: %s", body)
	}
	if !uuidRE.MatchString(e.Errors[0].ID) || e.Errors[0].Title == "" || e.Errors[0].Status == "" {
		t.Fatalf("an error without id, status or title: %s", body)
	}
	return e
}

func TestInlineResult(t *testing.T) {
	r := newRig(t, Options{})
	resp, body := r.post(okBody)
	if resp.StatusCode != 200 || resp.Header.Get("Content-Type") != "application/json" {
		t.Fatalf("%d %s: %s", resp.StatusCode, resp.Header.Get("Content-Type"), body)
	}
	want := `{"api_version":"query/v1","kind":"Statement","result":{"result_format":"JSON","schema":{"columns":[` +
		`{"name":"key","type":{"type":"VARCHAR","nullable":true,"length":2147483647}},` +
		`{"name":"ts","type":{"type":"BIGINT","nullable":true}},` +
		`{"name":"null","type":{"type":"BOOLEAN","nullable":false}}]},` +
		`"data":[["k1","1200","TRUE"],["k2","1795000000123","FALSE"],[null,null,null]]}}`
	if body != want {
		t.Fatalf("body\n got %s\nwant %s", body, want)
	}
	r.tab.mu.Lock()
	defer r.tab.mu.Unlock()
	if len(r.tab.seen) != 1 || r.tab.seen[0] != (HostQuery{Catalog: "env-sim", Database: "lkc-sim", Query: "SELECT key, ts FROM orders"}) || r.tab.clients[0] != "curl/8.5.0" {
		t.Fatalf("the tab got %+v from %v", r.tab.seen, r.tab.clients)
	}
}

func TestNoAuthorizationIsAnsweredToo(t *testing.T) {
	r := newRig(t, Options{})
	if resp, body := r.do("POST", "/query/v1", okBody, nil); resp.StatusCode != 200 {
		t.Fatalf("%d %s", resp.StatusCode, body)
	}
}

func TestMaxResultRowsTruncates(t *testing.T) {
	r := newRig(t, Options{})
	_, body := r.post(`{"catalog_name":"env-sim","database_name":"lkc-sim","query":"SELECT * FROM orders","options":{"max_result_rows":2,"result_format":"JSON"},"client_info":{"client_name":"test"}}`)
	var doc statementDoc
	if err := json.Unmarshal([]byte(body), &doc); err != nil || len(doc.Result.Data) != 2 {
		t.Fatalf("want 2 rows: %s", body)
	}
}

func TestBadRequests(t *testing.T) {
	r := newRig(t, Options{})
	cases := []struct{ body, pointer, detail string }{
		{`not json`, "", "not a JSON object"},
		{`{"database_name":"lkc-sim","query":"SELECT 1"}`, "/catalog_name", "catalog_name is required"},
		{`{"catalog_name":"env-sim","query":"SELECT 1"}`, "/database_name", "database_name is required"},
		{`{"catalog_name":"env-sim","database_name":"lkc-sim","query":"  "}`, "/query", "query is required"},
		{`{"catalog_name":"env-sim","database_name":"lkc-sim","query":"SELECT * FROM t","options":{"max_result_rows":0}}`, "/options/max_result_rows", "1 to 200"},
		{`{"catalog_name":"env-sim","database_name":"lkc-sim","query":"SELECT * FROM t","options":{"max_result_rows":201}}`, "/options/max_result_rows", "1 to 200"},
		{`{"catalog_name":"env-sim","database_name":"lkc-sim","query":"SELECT * FROM t","options":{"max_result_rows":1.5}}`, "/options/max_result_rows", "1 to 200"},
		{`{"catalog_name":"env-sim","database_name":"lkc-sim","query":"SELECT * FROM t","options":{"result_format":"ARROW_STREAM"}}`, "/options/result_format", "ARROW_STREAM is not emulated"},
		{`{"catalog_name":"env-sim","database_name":"lkc-sim","query":"SELECT * FROM t","options":{"result_format":"CSV"}}`, "/options/result_format", "JSON or ARROW_STREAM"},
	}
	for _, c := range cases {
		resp, body := r.post(c.body)
		if resp.StatusCode != 400 {
			t.Errorf("%s: %d %s", c.body, resp.StatusCode, body)
			continue
		}
		e := decodeErrors(t, body).Errors[0]
		if e.Status != "400" || e.Title != "Bad Request" || !strings.Contains(e.Detail, c.detail) {
			t.Errorf("%s: %+v", c.body, e)
		}
		if (c.pointer == "") != (e.Source == nil) || (e.Source != nil && e.Source.Pointer != c.pointer) {
			t.Errorf("%s: source %+v, want %q", c.body, e.Source, c.pointer)
		}
	}
	if n := r.tab.count(); n != 0 {
		t.Fatalf("%d bad requests reached the tab", n)
	}
}

func TestHostErrorAnswers(t *testing.T) {
	r := newRig(t, Options{})
	r.tab.set(`{"error":{"status":400,"detail":"Aggregate functions (COUNT, SUM, AVG, MIN, MAX) are not supported: COUNT.","pointer":"/query"}}`, nil, nil)
	resp, body := r.post(okBody)
	e := decodeErrors(t, body).Errors[0]
	if resp.StatusCode != 400 || e.Status != "400" || e.Source == nil || e.Source.Pointer != "/query" || !strings.HasPrefix(e.Detail, "Aggregate") {
		t.Fatalf("%d %s", resp.StatusCode, body)
	}
	r.tab.set(`{"error":{"status":404,"detail":"Lightning Table orders is Pending; only an Active table can be queried."}}`, nil, nil)
	resp, body = r.post(okBody)
	if e := decodeErrors(t, body).Errors[0]; resp.StatusCode != 404 || e.Title != "Not Found" || e.Source != nil {
		t.Fatalf("%d %s", resp.StatusCode, body)
	}
	r.tab.set(`not json`, nil, nil)
	if resp, body := r.post(okBody); resp.StatusCode != 500 {
		t.Fatalf("%d %s", resp.StatusCode, body)
	}
}

func TestUnavailableAndHostGone(t *testing.T) {
	r := newRig(t, Options{})
	why := "No simulator tab is paired with the bridge."
	r.why.Store(why)
	resp, body := r.post(okBody)
	if e := decodeErrors(t, body).Errors[0]; resp.StatusCode != 503 || e.Detail != why {
		t.Fatalf("%d %s", resp.StatusCode, body)
	}
	if r.tab.count() != 0 {
		t.Fatal("the statement was relayed with no tab")
	}
	r.why.Store("")
	r.tab.set(answerRows, ErrNoHost, nil)
	resp, body = r.post(okBody)
	if e := decodeErrors(t, body).Errors[0]; resp.StatusCode != 503 || !strings.Contains(e.Detail, "No simulator tab") {
		t.Fatalf("%d %s", resp.StatusCode, body)
	}
}

type acceptedDoc struct {
	APIVersion string `json:"api_version"`
	Kind       string `json:"kind"`
	Result     struct {
		StatementID    string `json:"statement_id"`
		EnvironmentID  string `json:"environment_id"`
		KafkaClusterID string `json:"kafka_cluster_id"`
		TopicName      string `json:"topic_name"`
	} `json:"result"`
}

type jobDoc struct {
	APIVersion string `json:"api_version"`
	Kind       string `json:"kind"`
	Result     struct {
		State      string   `json:"state"`
		ResultURLs []string `json:"result_urls"`
	} `json:"result"`
	Errors []struct {
		Status, Code, Title, Detail string
	} `json:"errors"`
}

func (r *rig) job(location string) (int, jobDoc, string) {
	r.t.Helper()
	resp, body := r.do("GET", location, "", map[string]string{"Authorization": "Basic c2ltOnNpbQ=="})
	var j jobDoc
	json.Unmarshal([]byte(body), &j)
	return resp.StatusCode, j, body
}

func TestSlowTabGoesAsync(t *testing.T) {
	r := newRig(t, Options{InlineWait: 50 * time.Millisecond})
	release := make(chan struct{})
	r.tab.set(answerRows, nil, release)
	resp, body := r.post(`{"catalog_name":"env-sim","database_name":"lkc-sim","query":"SELECT * FROM ` + "`orders`" + ` LIMIT 5"}`)
	if resp.StatusCode != 202 {
		t.Fatalf("%d %s", resp.StatusCode, body)
	}
	var acc acceptedDoc
	json.Unmarshal([]byte(body), &acc)
	if acc.APIVersion != "query/v1" || acc.Kind != "Statement" || !regexp.MustCompile(`^statement_[0-9a-f]{12}$`).MatchString(acc.Result.StatementID) ||
		acc.Result.EnvironmentID != "env-sim" || acc.Result.KafkaClusterID != "lkc-sim" || acc.Result.TopicName != "orders" {
		t.Fatalf("202 body %s", body)
	}
	loc := resp.Header.Get("Location")
	if loc != "/query/v1/jobs/env-sim/lkc-sim/orders/"+acc.Result.StatementID+"/status" {
		t.Fatalf("Location %q", loc)
	}
	code, j, raw := r.job(loc)
	if code != 200 || j.Kind != "JobStatus" || j.Result.State != "RUNNING" || j.Result.ResultURLs == nil || len(j.Result.ResultURLs) != 0 || j.Errors != nil {
		t.Fatalf("running: %d %s", code, raw)
	}
	close(release)
	var done jobDoc
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, done, _ = r.job(loc); done.Result.State != "RUNNING" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if done.Result.State != "SUCCEEDED" || len(done.Result.ResultURLs) != 1 {
		t.Fatalf("not succeeded: %+v", done)
	}
	url := done.Result.ResultURLs[0]
	if url != r.base+"/lightning-results/"+acc.Result.StatementID+".json" {
		t.Fatalf("result url %q", url)
	}
	resp, body = r.do("GET", url, "", nil)
	if resp.StatusCode != 200 || !strings.Contains(body, `"data":[["k1","1200","TRUE"]`) {
		t.Fatalf("download: %d %s", resp.StatusCode, body)
	}
	if resp, body := r.do("GET", url, "", map[string]string{"Authorization": "Basic c2ltOnNpbQ=="}); resp.StatusCode != 400 || !strings.Contains(body, "no Authorization header") {
		t.Fatalf("download with Authorization: %d %s", resp.StatusCode, body)
	}
	// The path must name the statement's own environment, cluster and topic.
	for _, bad := range []string{
		"/query/v1/jobs/env-sim/lkc-sim/payments/" + acc.Result.StatementID + "/status",
		"/query/v1/jobs/env-other/lkc-sim/orders/" + acc.Result.StatementID + "/status",
		"/query/v1/jobs/env-sim/lkc-sim/orders/statement_000000000000/status",
	} {
		code, _, raw := r.job(bad)
		if code != 404 {
			t.Fatalf("%s: %d %s", bad, code, raw)
		}
		if e := decodeErrors(t, raw).Errors[0]; e.Code != "FE_STATEMENT_NOT_FOUND" || !strings.HasPrefix(e.Detail, "No background statement '") {
			t.Fatalf("%s: %s", bad, raw)
		}
	}
	if resp, _ := r.do("GET", "/lightning-results/statement_000000000000.json", "", nil); resp.StatusCode != 404 {
		t.Fatalf("unknown result: %d", resp.StatusCode)
	}
}

func TestAsyncFailures(t *testing.T) {
	for _, c := range []struct {
		name   string
		answer string
		err    error
		detail string
	}{
		{"statement error", `{"error":{"status":400,"detail":"Unknown column nope in Lightning Table orders.","pointer":"/query"}}`, nil, "Unknown column nope"},
		{"tab gone", "", ErrNoHost, "No simulator tab"},
		{"tab silent", "", nil, "did not answer in time"},
	} {
		t.Run(c.name, func(t *testing.T) {
			opts := Options{InlineWait: 30 * time.Millisecond}
			if c.name == "tab silent" {
				opts.HostTimeout = 100 * time.Millisecond
			}
			r := newRig(t, opts)
			release := make(chan struct{})
			r.tab.set(c.answer, c.err, release)
			resp, body := r.post(okBody)
			if resp.StatusCode != 202 {
				t.Fatalf("%d %s", resp.StatusCode, body)
			}
			loc := resp.Header.Get("Location")
			if c.name != "tab silent" {
				close(release)
			}
			var j jobDoc
			var raw string
			deadline := time.Now().Add(5 * time.Second)
			for time.Now().Before(deadline) {
				if _, j, raw = r.job(loc); j.Result.State != "RUNNING" {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
			if j.Result.State != "FAILED" || len(j.Result.ResultURLs) != 0 || len(j.Errors) != 1 {
				t.Fatalf("%s", raw)
			}
			e := j.Errors[0]
			if e.Status != "200" || e.Code != "FE_STATEMENT_FAILED" || e.Title != "Statement Failed" || !strings.Contains(e.Detail, c.detail) {
				t.Fatalf("%s", raw)
			}
		})
	}
}

func TestLargeResultGoesAsync(t *testing.T) {
	r := newRig(t, Options{InlineMaxBytes: 64})
	// The statement names no table the tab answers for differently: the
	// job takes the table from the answer.
	resp, body := r.post(`{"catalog_name":"env-sim","database_name":"lkc-sim","query":"SELECT * FROM ORDERS"}`)
	if resp.StatusCode != 202 {
		t.Fatalf("%d %s", resp.StatusCode, body)
	}
	var acc acceptedDoc
	json.Unmarshal([]byte(body), &acc)
	if acc.Result.TopicName != "orders" {
		t.Fatalf("topic_name %q, want the tab's orders", acc.Result.TopicName)
	}
	_, j, raw := r.job(resp.Header.Get("Location"))
	if j.Result.State != "SUCCEEDED" {
		t.Fatalf("%s", raw)
	}
}

func TestGuardAndRoutes(t *testing.T) {
	r := newRig(t, Options{})
	resp, body := r.do("POST", "/query/v1", okBody, map[string]string{"Origin": "https://evil.example"})
	if e := decodeErrors(t, body).Errors[0]; resp.StatusCode != 403 || !strings.Contains(e.Detail, "Origin") {
		t.Fatalf("Origin: %d %s", resp.StatusCode, body)
	}
	resp, body = r.do("POST", "/query/v1", okBody, map[string]string{"Host": "evil.example:80"})
	if resp.StatusCode != 403 || !strings.Contains(body, "Host must be") {
		t.Fatalf("Host: %d %s", resp.StatusCode, body)
	}
	port := r.srv.Addr()[strings.LastIndex(r.srv.Addr(), ":"):]
	if resp, body := r.do("POST", "/query/v1", okBody, map[string]string{"Host": "localhost" + port}); resp.StatusCode != 200 {
		t.Fatalf("localhost: %d %s", resp.StatusCode, body)
	}
	if n := r.tab.count(); n != 1 {
		t.Fatalf("refused requests reached the tab: %d", n)
	}
	resp, body = r.do("GET", "/query/v1", "", nil)
	if resp.StatusCode != 405 || resp.Header.Get("Allow") != "POST" {
		t.Fatalf("GET /query/v1: %d %s", resp.StatusCode, body)
	}
	decodeErrors(t, body)
	resp, body = r.do("GET", "/v1/config", "", nil)
	if resp.StatusCode != 404 {
		t.Fatalf("unknown route: %d %s", resp.StatusCode, body)
	}
	decodeErrors(t, body)
	if resp, _ := r.do("POST", "/query/v1/jobs/a/b/c/d/status", "", nil); resp.StatusCode != 405 {
		t.Fatalf("POST job status: %d", resp.StatusCode)
	}
}

func TestJobsAreCapped(t *testing.T) {
	a := NewAPI(Options{})
	for i := 0; i < maxJobs+5; i++ {
		a.keep(&job{id: string(rune('a'+i%26)) + strings.Repeat("x", i), done: make(chan struct{})})
	}
	if len(a.jobs) != maxJobs || len(a.order) != maxJobs {
		t.Fatalf("%d jobs, %d in order", len(a.jobs), len(a.order))
	}
}

func TestTableOf(t *testing.T) {
	for sql, want := range map[string]string{
		"SELECT * FROM orders":                       "orders",
		"select key from `web-orders` where k = 'x'": "web-orders",
		`SELECT * FROM "order" LIMIT 5`:              "order",
		"DESCRIBE orders_topic":                      "orders_topic",
		"SELECT 'FROM x' AS a FROM t":                "t",
		"SHOW TABLES":                                "",
		"SELECT * FROM":                              "",
		"SELECT * FROM 'orders'":                     "",
		"SELECT * FROM `a``b`":                       "a`b",
		"SELECT `FROM` FROM orders":                  "orders",
	} {
		if got := TableOf(sql); got != want {
			t.Errorf("TableOf(%q) = %q, want %q", sql, got, want)
		}
	}
}
