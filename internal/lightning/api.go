// Package lightning serves an emulation of Confluent Lightning Tables' HTTP
// query API on 127.0.0.1 (protocol v5, additive; docs/protocol-v5.md,
// "Lightning Tables"). Each statement is relayed to the paired simulator tab
// as a lightning.query request; the tab answers from its displayed frame
// with the same query its Query tab runs, and this package wraps the answer
// in Confluent's JSON envelope.
//
// Confluent's documents, read 2026-11-28:
//   - "Query a Lightning Table with the API"
//     https://docs.confluent.io/cloud/current/lightning-tables/query/api.html
//   - "Execute SQL Statement" (POST /query/v1)
//     https://docs.confluent.io/cloud/current/ccloud/execute-query-v-1-statement/
//   - "Query Async Job Status" (GET .../status)
//     https://docs.confluent.io/cloud/current/ccloud/get-query-v-1-job-status/
//
// Routes:
//
//	POST /query/v1   {"catalog_name","database_name","query","options","client_info"}
//	  200 {"api_version":"query/v1","kind":"Statement","result":{"result_format":"JSON","schema":{"columns":[...]},"data":[[...]]}}
//	  202 {"api_version":"query/v1","kind":"Statement","result":{"statement_id","environment_id","kafka_cluster_id","topic_name"}}
//	      with Location: /query/v1/jobs/<env>/<lkc>/<topic>/<statement_id>/status
//	  400, 403 (Host/Origin), 404, 405, 500, 503: {"errors":[{"id","status","title","code"?,"detail"?,"source"?}]}
//	GET /query/v1/jobs/{environment_id}/{kafka_cluster_id}/{topic_name}/{statement_id}/status
//	  200 {"api_version":"query/v1","kind":"JobStatus","result":{"state":"RUNNING"|"SUCCEEDED"|"FAILED","result_urls":[...]},"errors":[...]}
//	  404 FE_STATEMENT_NOT_FOUND
//	GET /lightning-results/<statement_id>.json   (the stand-in for the presigned cloud storage URL)
//
// Every response carries X-Request-Id, as the API page says.
//
// Simulator choices (the docs are silent, or the real service cannot be
// reproduced on localhost):
//   - Plain HTTP on 127.0.0.1 (Confluent: https). Basic auth is accepted and
//     not checked; a request without it is answered too (Confluent: 401).
//   - A statement answers inline when the tab answers within InlineWait (10 s,
//     the reference's "10s processing barrier") and the JSON result is at
//     most InlineMaxBytes (4 MiB, its "data sets exceed 4 MiB"); otherwise
//     202. A 202 job keeps waiting for the tab up to HostTimeout (30 s, the
//     relay's default request timeout), then fails.
//   - The result URL is this listener's /lightning-results/<id>.json, not a
//     presigned cloud storage URL; like cloud storage it refuses a download
//     that carries an Authorization header (the API page: "If you include
//     one, cloud storage rejects the request").
//   - The 64 newest asynchronous statements are kept, in memory.
//   - ARROW_STREAM is not emulated: 400 at /options/result_format.
//   - options.max_result_rows: 1..200 (the reference's schema), else 400;
//     it truncates the rows the tab returned.
//   - No host paired: 503, as the Iceberg REST catalog answers.
//   - Job errors carry the documented code FE_STATEMENT_FAILED and status
//     "200", as the reference's job_failed example does.
package lightning

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Defaults (simulator choices, see the package comment).
const (
	DefaultPort           = 19184
	DefaultInlineWait     = 10 * time.Second
	DefaultHostTimeout    = 30 * time.Second
	DefaultInlineMaxBytes = 4 << 20
	maxJobs               = 64
	maxBodyBytes          = 1 << 20
	maxResultRows         = 200
	apiVersion            = "query/v1"
	// varcharLength is what an unbounded VARCHAR reports (the reference).
	varcharLength = 2147483647
)

// Errors a Requester returns besides the host's own answer.
var (
	// ErrNoHost: no tab is paired, or it went away before it answered.
	ErrNoHost = errors.New("lightning: no simulator tab paired")
	// ErrTimeout: the tab did not answer within HostTimeout.
	ErrTimeout = errors.New("lightning: the simulator tab did not answer in time")
)

// HostQuery is the lightning.query request body (protocol v5).
type HostQuery struct {
	Catalog  string `json:"catalog"`
	Database string `json:"database"`
	Query    string `json:"query"`
}

// Requester relays one statement to the host and returns its answer body.
// clientID is the HTTP client's User-Agent.
type Requester func(ctx context.Context, clientID string, q HostQuery) (json.RawMessage, error)

// Options configures the API.
type Options struct {
	Query Requester
	// Unavailable says why no statement can be answered now (no tab
	// paired, or a tab that serves no Lightning Tables), "" when one can;
	// nil means always available. A statement answers 503 with it.
	Unavailable func() string
	// InlineWait, HostTimeout and InlineMaxBytes default to the constants.
	InlineWait     time.Duration
	HostTimeout    time.Duration
	InlineMaxBytes int
}

// apiError is one entry of Confluent's errors array.
type apiError struct {
	ID     string       `json:"id"`
	Status string       `json:"status"`
	Code   string       `json:"code,omitempty"`
	Title  string       `json:"title"`
	Detail string       `json:"detail,omitempty"`
	Source *errorSource `json:"source,omitempty"`
}

type errorSource struct {
	Pointer string `json:"pointer"`
}

type dataType struct {
	Type     string `json:"type"`
	Nullable bool   `json:"nullable"`
	Length   *int   `json:"length,omitempty"`
}

type column struct {
	Name string   `json:"name"`
	Type dataType `json:"type"`
}

type statementResult struct {
	ResultFormat string `json:"result_format"`
	Schema       struct {
		Columns []column `json:"columns"`
	} `json:"schema"`
	Data [][]any `json:"data"`
}

type statementDoc struct {
	APIVersion string          `json:"api_version"`
	Kind       string          `json:"kind"`
	Result     statementResult `json:"result"`
}

// hostAnswer is the host's lightning.query answer (protocol v5).
type hostAnswer struct {
	Table   string `json:"table"`
	Columns []struct {
		Name     string `json:"name"`
		Type     string `json:"type"`
		Nullable bool   `json:"nullable"`
	} `json:"columns"`
	Rows  [][]any `json:"rows"`
	Error *struct {
		Status  int    `json:"status"`
		Detail  string `json:"detail"`
		Pointer string `json:"pointer"`
	} `json:"error"`
}

// failure is an answer that is not a result: an HTTP status and one error.
type failure struct {
	status int
	err    apiError
}

// job is one statement; it is kept (in jobs) once it went asynchronous.
type job struct {
	id, env, cluster, topic string
	done                    chan struct{}
	// Set before done closes.
	result      []byte   // the JSON document, on success
	fail        *failure // otherwise
	answerTopic string   // the table the tab answered for ("" for none)
}

// API is the HTTP handler (without the Host and Origin checks).
type API struct {
	opts Options

	mu    sync.Mutex
	jobs  map[string]*job
	order []string
}

// NewAPI returns the handler.
func NewAPI(opts Options) *API {
	if opts.InlineWait <= 0 {
		opts.InlineWait = DefaultInlineWait
	}
	if opts.HostTimeout <= 0 {
		opts.HostTimeout = DefaultHostTimeout
	}
	if opts.InlineMaxBytes <= 0 {
		opts.InlineMaxBytes = DefaultInlineMaxBytes
	}
	return &API{opts: opts, jobs: map[string]*job{}}
}

func randomHex(n int) string {
	b := make([]byte, n)
	rand.Read(b)
	return hex.EncodeToString(b)
}

// uuid4 is a random UUID (version 4), for request and error ids.
func uuid4() string {
	b := make([]byte, 16)
	rand.Read(b)
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	h := hex.EncodeToString(b)
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
}

// marshal is json.Marshal without HTML escaping (a detail that names
// "<table>" stays readable), without the trailing newline.
func marshal(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	b, err := marshal(v)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(b)))
	w.WriteHeader(status)
	w.Write(b)
}

func newFailure(status int, code, detail, pointer string) *failure {
	e := apiError{ID: uuid4(), Status: strconv.Itoa(status), Code: code, Title: http.StatusText(status), Detail: detail}
	if pointer != "" {
		e.Source = &errorSource{Pointer: pointer}
	}
	return &failure{status: status, err: e}
}

func writeFailure(w http.ResponseWriter, f *failure) {
	writeJSON(w, f.status, map[string]any{"errors": []apiError{f.err}})
}

// Refuse answers a request the Host or Origin check refused: 403 in the
// errors shape.
func Refuse(w http.ResponseWriter, r *http.Request, msg string) {
	writeFailure(w, newFailure(http.StatusForbidden, "", msg, ""))
}

// WithRequestID sets X-Request-Id on every response, the refusals included.
func WithRequestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Request-Id", uuid4())
		next.ServeHTTP(w, r)
	})
}

func (a *API) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := r.URL.EscapedPath()
	switch {
	case path == "/query/v1" || path == "/query/v1/":
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeFailure(w, newFailure(http.StatusMethodNotAllowed, "", "The query endpoint takes POST with a JSON body.", ""))
			return
		}
		a.query(w, r)
	case strings.HasPrefix(path, "/query/v1/jobs/"):
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			writeFailure(w, newFailure(http.StatusMethodNotAllowed, "", "The job status endpoint takes GET.", ""))
			return
		}
		a.status(w, r, strings.TrimPrefix(path, "/query/v1/jobs/"))
	case strings.HasPrefix(path, resultsPrefix):
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			writeFailure(w, newFailure(http.StatusMethodNotAllowed, "", "A result URL takes GET.", ""))
			return
		}
		a.download(w, r, strings.TrimPrefix(path, resultsPrefix))
	default:
		writeFailure(w, newFailure(http.StatusNotFound, "", "No route for request: "+r.Method+" "+r.URL.Path+" (the Lightning query API is POST /query/v1).", ""))
	}
}

const resultsPrefix = "/lightning-results/"

type queryRequest struct {
	CatalogName  *string `json:"catalog_name"`
	DatabaseName *string `json:"database_name"`
	Query        *string `json:"query"`
	Options      *struct {
		MaxResultRows *float64 `json:"max_result_rows"`
		ResultFormat  *string  `json:"result_format"`
	} `json:"options"`
	ClientInfo map[string]string `json:"client_info"`
}

// parse validates the body: the required fields and the options.
func parse(r *http.Request) (q queryRequest, maxRows int, f *failure) {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBodyBytes+1))
	if err != nil {
		return q, 0, newFailure(http.StatusBadRequest, "", "The request body could not be read.", "")
	}
	if len(body) > maxBodyBytes {
		return q, 0, newFailure(http.StatusBadRequest, "", "The request body is larger than the simulator's 1 MiB limit.", "")
	}
	if err := json.Unmarshal(body, &q); err != nil {
		return q, 0, newFailure(http.StatusBadRequest, "", "The request body is not a JSON object with catalog_name, database_name and query: "+err.Error(), "")
	}
	required := []struct {
		v    *string
		name string
		what string
	}{
		{q.CatalogName, "catalog_name", "your Confluent Cloud environment id (the simulator's: env-sim)"},
		{q.DatabaseName, "database_name", "your Kafka cluster id (the simulator's: lkc-sim)"},
		{q.Query, "query", "the SQL statement to run"},
	}
	for _, f := range required {
		if f.v == nil || strings.TrimSpace(*f.v) == "" {
			return q, 0, newFailure(http.StatusBadRequest, "", f.name+" is required: "+f.what+".", "/"+f.name)
		}
	}
	if q.Options != nil {
		if m := q.Options.MaxResultRows; m != nil {
			if *m != float64(int64(*m)) || *m < 1 || *m > maxResultRows {
				return q, 0, newFailure(http.StatusBadRequest, "", fmt.Sprintf("options.max_result_rows must be an integer from 1 to %d.", maxResultRows), "/options/max_result_rows")
			}
			maxRows = int(*m)
		}
		if rf := q.Options.ResultFormat; rf != nil {
			switch *rf {
			case "JSON":
			case "ARROW_STREAM":
				return q, 0, newFailure(http.StatusBadRequest, "", "ARROW_STREAM is not emulated by the simulator: ask for JSON (the default).", "/options/result_format")
			default:
				return q, 0, newFailure(http.StatusBadRequest, "", "options.result_format must be JSON or ARROW_STREAM.", "/options/result_format")
			}
		}
	}
	return q, maxRows, nil
}

func (a *API) query(w http.ResponseWriter, r *http.Request) {
	q, maxRows, f := parse(r)
	if f != nil {
		writeFailure(w, f)
		return
	}
	if a.opts.Unavailable != nil {
		if why := a.opts.Unavailable(); why != "" {
			writeFailure(w, newFailure(http.StatusServiceUnavailable, "", why, ""))
			return
		}
	}
	j := &job{id: "statement_" + randomHex(6), env: *q.CatalogName, cluster: *q.DatabaseName, topic: TableOf(*q.Query), done: make(chan struct{})}
	hq := HostQuery{Catalog: *q.CatalogName, Database: *q.DatabaseName, Query: *q.Query}
	clientID := r.UserAgent()
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), a.opts.HostTimeout)
		defer cancel()
		body, err := a.opts.Query(ctx, clientID, hq)
		a.finish(j, body, err, maxRows)
	}()
	timer := time.NewTimer(a.opts.InlineWait)
	defer timer.Stop()
	select {
	case <-j.done:
		if j.fail != nil {
			writeFailure(w, j.fail)
			return
		}
		if len(j.result) <= a.opts.InlineMaxBytes {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Content-Length", strconv.Itoa(len(j.result)))
			w.WriteHeader(http.StatusOK)
			w.Write(j.result)
			return
		}
		// Too large to answer inline: a job, named by the table the tab
		// answered for (the job is not shared yet, so this write is safe).
		if j.answerTopic != "" {
			j.topic = j.answerTopic
		}
	case <-timer.C:
	case <-r.Context().Done():
		return
	}
	a.keep(j)
	w.Header().Set("Location", "/query/v1/jobs/"+url.PathEscape(j.env)+"/"+url.PathEscape(j.cluster)+"/"+url.PathEscape(j.topic)+"/"+url.PathEscape(j.id)+"/status")
	writeJSON(w, http.StatusAccepted, map[string]any{
		"api_version": apiVersion,
		"kind":        "Statement",
		"result": map[string]string{
			"statement_id":     j.id,
			"environment_id":   j.env,
			"kafka_cluster_id": j.cluster,
			"topic_name":       j.topic,
		},
	})
}

// finish records the host's answer on j and closes done.
func (a *API) finish(j *job, body json.RawMessage, err error, maxRows int) {
	defer close(j.done)
	switch {
	case errors.Is(err, ErrNoHost):
		j.fail = newFailure(http.StatusServiceUnavailable, "", "No simulator tab is paired with the bridge.", "")
		return
	case errors.Is(err, ErrTimeout), errors.Is(err, context.DeadlineExceeded):
		j.fail = newFailure(http.StatusInternalServerError, "", "The simulator tab did not answer in time.", "")
		return
	case err != nil:
		j.fail = newFailure(http.StatusInternalServerError, "", "The statement could not reach the simulator tab: "+err.Error(), "")
		return
	}
	doc, topic, f := encode(body, maxRows)
	if f != nil {
		j.fail = f
		return
	}
	j.answerTopic = topic
	j.result = doc
}

// encode turns the host's answer into Confluent's inline JSON document.
func encode(body json.RawMessage, maxRows int) (doc []byte, topic string, f *failure) {
	var ans hostAnswer
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&ans); err != nil {
		return nil, "", newFailure(http.StatusInternalServerError, "", "The simulator tab sent an answer the bridge cannot read: "+err.Error(), "")
	}
	if ans.Error != nil {
		status := ans.Error.Status
		if status < 400 || status > 599 {
			status = http.StatusInternalServerError
		}
		return nil, "", newFailure(status, "", ans.Error.Detail, ans.Error.Pointer)
	}
	out := statementDoc{APIVersion: apiVersion, Kind: "Statement"}
	out.Result.ResultFormat = "JSON"
	out.Result.Schema.Columns = make([]column, len(ans.Columns))
	for i, c := range ans.Columns {
		dt := dataType{Type: c.Type, Nullable: c.Nullable}
		switch c.Type {
		case "CHAR", "VARCHAR", "BINARY", "VARBINARY":
			n := varcharLength
			dt.Length = &n
		}
		out.Result.Schema.Columns[i] = column{Name: c.Name, Type: dt}
	}
	rows := ans.Rows
	if maxRows > 0 && len(rows) > maxRows {
		rows = rows[:maxRows]
	}
	out.Result.Data = make([][]any, len(rows))
	for i, row := range rows {
		cells := make([]any, len(row))
		for k, v := range row {
			cells[k] = cell(v)
		}
		out.Result.Data[i] = cells
	}
	b, err := marshal(out)
	if err != nil {
		return nil, "", newFailure(http.StatusInternalServerError, "", err.Error(), "")
	}
	return b, ans.Table, nil
}

// cell is a value in the JSON result format: a string ("TRUE"/"FALSE" for a
// boolean, base-10 for a number), or null (the reference's ResultValue).
func cell(v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case string:
		return x
	case bool:
		if x {
			return "TRUE"
		}
		return "FALSE"
	case json.Number:
		return x.String()
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = cell(e)
		}
		return out
	default:
		return fmt.Sprint(x)
	}
}

// keep stores an asynchronous statement, dropping the oldest past maxJobs.
func (a *API) keep(j *job) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.jobs[j.id] = j
	a.order = append(a.order, j.id)
	for len(a.order) > maxJobs {
		delete(a.jobs, a.order[0])
		a.order = a.order[1:]
	}
}

func (a *API) job(id string) *job {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.jobs[id]
}

func notFound(id string) *failure {
	return newFailure(http.StatusNotFound, "FE_STATEMENT_NOT_FOUND", "No background statement '"+id+"' was found.", "")
}

// status answers GET /query/v1/jobs/{env}/{lkc}/{topic}/{id}/status.
func (a *API) status(w http.ResponseWriter, r *http.Request, rest string) {
	segs := strings.Split(rest, "/")
	if len(segs) != 5 || segs[4] != "status" {
		writeFailure(w, newFailure(http.StatusNotFound, "", "The job status path is /query/v1/jobs/{environment_id}/{kafka_cluster_id}/{topic_name}/{statement_id}/status.", ""))
		return
	}
	for i, s := range segs[:4] {
		u, err := url.PathUnescape(s)
		if err != nil {
			writeFailure(w, notFound(s))
			return
		}
		segs[i] = u
	}
	j := a.job(segs[3])
	if j == nil {
		writeFailure(w, notFound(segs[3]))
		return
	}
	var state string
	urls := []string{}
	var errs []apiError
	select {
	case <-j.done:
		if j.fail != nil {
			state = "FAILED"
			e := j.fail.err
			e.Status, e.Code, e.Title = "200", "FE_STATEMENT_FAILED", "Statement Failed"
			e.Source = nil
			errs = []apiError{e}
		} else {
			state = "SUCCEEDED"
			urls = append(urls, "http://"+r.Host+resultsPrefix+url.PathEscape(j.id)+".json")
		}
	default:
		state = "RUNNING"
	}
	// The path must name the statement's own environment, cluster and topic.
	if segs[0] != j.env || segs[1] != j.cluster || segs[2] != j.topic {
		writeFailure(w, notFound(segs[3]))
		return
	}
	doc := map[string]any{"api_version": apiVersion, "kind": "JobStatus", "result": map[string]any{"state": state, "result_urls": urls}}
	if errs != nil {
		doc["errors"] = errs
	}
	writeJSON(w, http.StatusOK, doc)
}

// download serves a successful statement's result, as cloud storage would.
func (a *API) download(w http.ResponseWriter, r *http.Request, name string) {
	if r.Header.Get("Authorization") != "" {
		writeFailure(w, newFailure(http.StatusBadRequest, "", "A result URL takes no Authorization header: cloud storage rejects a download that carries one (Confluent's API page), and the simulator does the same.", ""))
		return
	}
	id, ok := strings.CutSuffix(name, ".json")
	var j *job
	if ok {
		j = a.job(id)
	}
	if j != nil {
		select {
		case <-j.done:
		default:
			j = nil
		}
	}
	if j == nil || j.result == nil {
		writeFailure(w, newFailure(http.StatusNotFound, "", "No result is stored at this URL.", ""))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(j.result)))
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		w.Write(j.result)
	}
}
