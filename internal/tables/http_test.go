package tables

import (
	"encoding/json"
	"encoding/xml"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/tables/tablestest"
)

type rig struct {
	t       *testing.T
	m       *Mirror
	h       *tablestest.Host
	srv     *Server
	paired  atomic.Bool
	catBase string
	s3Base  string
}

func newHTTPRig(t *testing.T) *rig {
	t.Helper()
	m, h := standardMirror(t)
	r := &rig{t: t, m: m, h: h}
	r.paired.Store(true)
	r.srv = NewServer(ServerOptions{Mirror: m, Paired: r.paired.Load})
	if err := r.srv.Open(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.srv.Close)
	r.catBase = "http://" + r.srv.CatalogAddr()
	r.s3Base = "http://" + r.srv.S3Addr()
	return r
}

func (r *rig) do(method, url string, hdr map[string]string) (*http.Response, []byte) {
	r.t.Helper()
	req, err := http.NewRequest(method, url, nil)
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
		r.t.Errorf("%s %s: a CORS header", method, url)
	}
	return resp, b
}

func errType(t *testing.T, b []byte) (string, int) {
	t.Helper()
	var e errorBody
	if err := json.Unmarshal(b, &e); err != nil {
		t.Fatalf("not an Iceberg error: %s", b)
	}
	return e.Error.Type, e.Error.Code
}

func TestCatalogReadRoutes(t *testing.T) {
	r := newHTTPRig(t)
	resp, b := r.do("GET", r.catBase+"/v1/config?warehouse=sim", nil)
	var cfg struct {
		Defaults  map[string]string `json:"defaults"`
		Overrides map[string]string `json:"overrides"`
		Endpoints []string          `json:"endpoints"`
	}
	if resp.StatusCode != 200 || json.Unmarshal(b, &cfg) != nil || cfg.Defaults == nil || cfg.Overrides == nil || len(cfg.Endpoints) != 6 {
		t.Fatalf("config: %d %s", resp.StatusCode, b)
	}

	_, b = r.do("GET", r.catBase+"/v1/namespaces", nil)
	if string(b) != `{"namespaces":[["aiven"],["default"],["iceberg"],["lkc-sim"],["redpanda"]]}`+"\n" {
		t.Errorf("namespaces: %s", b)
	}
	resp, b = r.do("GET", r.catBase+"/v1/namespaces/lkc-sim", nil)
	if resp.StatusCode != 200 || !strings.Contains(string(b), `"namespace":["lkc-sim"]`) {
		t.Errorf("namespace: %d %s", resp.StatusCode, b)
	}
	if resp, _ = r.do("HEAD", r.catBase+"/v1/namespaces/lkc-sim", nil); resp.StatusCode != 204 {
		t.Errorf("HEAD namespace: %d", resp.StatusCode)
	}
	resp, b = r.do("GET", r.catBase+"/v1/namespaces/nope", nil)
	if typ, code := errType(t, b); resp.StatusCode != 404 || typ != "NoSuchNamespaceException" || code != 404 {
		t.Errorf("missing namespace: %d %s", resp.StatusCode, b)
	}
	_, b = r.do("GET", r.catBase+"/v1/namespaces/default/tables", nil)
	if string(b) != `{"identifiers":[{"namespace":["default"],"name":"audit"}]}`+"\n" {
		t.Errorf("tables: %s", b)
	}

	resp, b = r.do("GET", r.catBase+"/v1/namespaces/lkc-sim/tables/orders", nil)
	var lt struct {
		Location string            `json:"metadata-location"`
		Metadata json.RawMessage   `json:"metadata"`
		Config   map[string]string `json:"config"`
		Creds    []struct {
			Prefix string            `json:"prefix"`
			Config map[string]string `json:"config"`
		} `json:"storage-credentials"`
	}
	if resp.StatusCode != 200 || json.Unmarshal(b, &lt) != nil {
		t.Fatalf("loadTable: %d %s", resp.StatusCode, b)
	}
	if lt.Config["s3.endpoint"] != r.s3Base || lt.Config["s3.path-style-access"] != "true" || lt.Config["s3.access-key-id"] != "sim" ||
		lt.Config["s3.region"] != "us-east-1" || lt.Config["client.region"] != "us-east-1" {
		t.Errorf("config %v", lt.Config)
	}
	if len(lt.Creds) != 1 || lt.Creds[0].Prefix != "s3://monedula-sim/" || lt.Creds[0].Config["s3.endpoint"] != r.s3Base || lt.Creds[0].Config["client.region"] != "us-east-1" {
		t.Errorf("storage-credentials %+v", lt.Creds)
	}
	if !strings.HasPrefix(lt.Location, "s3://monedula-sim/g1/lkc-sim/orders/metadata/00003-") {
		t.Errorf("metadata-location %s", lt.Location)
	}
	etag := resp.Header.Get("ETag")
	if resp, _ = r.do("GET", r.catBase+"/v1/namespaces/lkc-sim/tables/orders", map[string]string{"If-None-Match": etag}); resp.StatusCode != 304 {
		t.Errorf("If-None-Match: %d", resp.StatusCode)
	}
	_, b = r.do("GET", r.catBase+"/v1/namespaces/lkc-sim/tables/orders?snapshots=refs", nil)
	var refs struct {
		Metadata struct {
			Snapshots []any `json:"snapshots"`
		} `json:"metadata"`
	}
	json.Unmarshal(b, &refs)
	if len(refs.Metadata.Snapshots) != 1 {
		t.Errorf("snapshots=refs: %d snapshots", len(refs.Metadata.Snapshots))
	}
	resp, b = r.do("GET", r.catBase+"/v1/namespaces/lkc-sim/tables/nope", nil)
	if typ, _ := errType(t, b); resp.StatusCode != 404 || typ != "NoSuchTableException" {
		t.Errorf("missing table: %d %s", resp.StatusCode, b)
	}
	if resp, _ = r.do("HEAD", r.catBase+"/v1/namespaces/lkc-sim/tables/orders", nil); resp.StatusCode != 204 {
		t.Errorf("HEAD table: %d", resp.StatusCode)
	}
	if resp, _ = r.do("GET", r.catBase+"/v1/namespaces/lkc-sim/views", nil); resp.StatusCode != 400 {
		t.Errorf("unknown route: %d", resp.StatusCode)
	}
}

func TestCatalogRefusesEveryWrite(t *testing.T) {
	r := newHTTPRig(t)
	cases := []struct{ method, path, want string }{
		{"POST", "/v1/namespaces", "read-only on the bridge"},
		{"DELETE", "/v1/namespaces/lkc-sim", "read-only on the bridge"},
		{"POST", "/v1/namespaces/lkc-sim/properties", "read-only on the bridge"},
		{"POST", "/v1/namespaces/lkc-sim/tables", "read-only on the bridge"},
		{"POST", "/v1/namespaces/lkc-sim/tables/orders", tableflowRefusal},
		{"DELETE", "/v1/namespaces/redpanda/tables/orders", "redpanda.orders is written by Redpanda Iceberg Topics."},
		{"POST", "/v1/namespaces/iceberg/tables/events", "is written by the Iceberg Kafka Connect sink."},
		{"POST", "/v1/namespaces/default/tables/audit", "audit is written by the table client."},
		{"POST", "/v1/namespaces/aiven/tables/clicks/metrics", "Aiven Iceberg Topics"},
		{"POST", "/v1/tables/rename", "read-only on the bridge"},
		{"POST", "/v1/namespaces/lkc-sim/register", "read-only on the bridge"},
		{"POST", "/v1/transactions/commit", "read-only on the bridge"},
		{"PUT", "/v1/config", "read-only on the bridge"},
	}
	run := func() {
		for _, c := range cases {
			resp, b := r.do(c.method, r.catBase+c.path, nil)
			typ, code := errType(t, b)
			if resp.StatusCode != 403 || typ != "ForbiddenException" || code != 403 || !strings.Contains(string(b), c.want) {
				t.Errorf("%s %s: %d %s", c.method, c.path, resp.StatusCode, b)
			}
		}
	}
	run()
	// While the catalog is down, writes still answer 403.
	r.h.SetCatalogDown(true)
	applyAll(t, r.m, r.h.Drain())
	run()
}

func TestCatalogDownAnd503s(t *testing.T) {
	r := newHTTPRig(t)
	r.h.SetCatalogDown(true)
	applyAll(t, r.m, r.h.Drain())
	for _, p := range []string{"/v1/config", "/v1/namespaces", "/v1/namespaces/lkc-sim/tables/orders"} {
		resp, b := r.do("GET", r.catBase+p, nil)
		if typ, _ := errType(t, b); resp.StatusCode != 503 || typ != "ServiceUnavailableException" {
			t.Errorf("down %s: %d %s", p, resp.StatusCode, b)
		}
	}
	// The object store keeps serving while the catalog is down.
	st := r.m.Tables()[0]
	if resp, _ := r.do("GET", r.s3Base+"/"+strings.TrimPrefix(st.MetadataLocation, "s3://"), nil); resp.StatusCode != 200 {
		t.Errorf("S3 while the catalog is down: %d", resp.StatusCode)
	}
	r.h.SetCatalogDown(false)
	applyAll(t, r.m, r.h.Drain())
	if resp, _ := r.do("GET", r.catBase+"/v1/config", nil); resp.StatusCode != 200 {
		t.Errorf("up again: %d", resp.StatusCode)
	}
	// No host paired: 503.
	r.paired.Store(false)
	resp, b := r.do("GET", r.catBase+"/v1/config", nil)
	if typ, _ := errType(t, b); resp.StatusCode != 503 || typ != "ServiceUnavailableException" {
		t.Errorf("unpaired: %d %s", resp.StatusCode, b)
	}
}

func TestHostAndOriginChecks(t *testing.T) {
	r := newHTTPRig(t)
	_, catPort, _ := strings.Cut(r.srv.CatalogAddr(), ":")
	_, s3Port, _ := strings.Cut(r.srv.S3Addr(), ":")
	for _, base := range []struct{ url, port string }{{r.catBase + "/v1/config", catPort}, {r.s3Base + "/monedula-sim/x", s3Port}} {
		for _, h := range []map[string]string{
			{"Host": "evil.example:" + base.port},
			{"Host": "127.0.0.1:1"},
			{"Host": "127.0.0.1"},
			{"Origin": "https://evil.example"},
			{"Origin": "null"},
			{"Origin": "http://127.0.0.1:" + base.port},
		} {
			resp, b := r.do("GET", base.url, h)
			if resp.StatusCode != 403 {
				t.Errorf("%s with %v: %d %s", base.url, h, resp.StatusCode, b)
			}
		}
		if resp, _ := r.do("GET", base.url, map[string]string{"Host": "localhost:" + base.port}); resp.StatusCode == 403 {
			t.Errorf("%s with Host localhost: 403", base.url)
		}
	}
	// A preflight carries Origin too.
	if resp, _ := r.do("OPTIONS", r.catBase+"/v1/config", map[string]string{"Origin": "https://x.example", "Access-Control-Request-Method": "GET"}); resp.StatusCode != 403 {
		t.Errorf("preflight: %d", resp.StatusCode)
	}
}

func TestS3Subset(t *testing.T) {
	r := newHTTPRig(t)
	st := r.m.Tables()[0]
	url := r.s3Base + "/" + strings.TrimPrefix(st.MetadataLocation, "s3://")
	resp, b := r.do("GET", url, nil)
	if resp.StatusCode != 200 || string(b) != string(st.Metadata) || resp.Header.Get("ETag") == "" {
		t.Fatalf("GET: %d", resp.StatusCode)
	}
	n := len(b)
	resp, b = r.do("HEAD", url, nil)
	if resp.StatusCode != 200 || resp.Header.Get("Content-Length") != itoa(int64(n)) || resp.Header.Get("Last-Modified") == "" || len(b) != 0 {
		t.Errorf("HEAD: %d %v", resp.StatusCode, resp.Header)
	}
	resp, b = r.do("GET", url, map[string]string{"Range": "bytes=2-5"})
	if resp.StatusCode != 206 || string(b) != string(st.Metadata[2:6]) || resp.Header.Get("Content-Range") != "bytes 2-5/"+itoa(int64(n)) {
		t.Errorf("range: %d %q %s", resp.StatusCode, b, resp.Header.Get("Content-Range"))
	}
	resp, b = r.do("GET", url, map[string]string{"Range": "bytes=-8"})
	if resp.StatusCode != 206 || string(b) != string(st.Metadata[n-8:]) {
		t.Errorf("suffix range: %d %q", resp.StatusCode, b)
	}
	resp, b = r.do("GET", url, map[string]string{"Range": "bytes=10-"})
	if resp.StatusCode != 206 || string(b) != string(st.Metadata[10:]) {
		t.Errorf("open range: %d", resp.StatusCode)
	}
	if resp, _ = r.do("GET", url, map[string]string{"Range": "bytes=999999-"}); resp.StatusCode != 416 {
		t.Errorf("range past the end: %d", resp.StatusCode)
	}
	resp, b = r.do("GET", r.s3Base+"/monedula-sim/g1/nope", nil)
	if resp.StatusCode != 404 || !strings.Contains(string(b), "<Code>NoSuchKey</Code>") {
		t.Errorf("missing key: %d %s", resp.StatusCode, b)
	}
	if resp, _ = r.do("GET", r.s3Base+"/other/x", nil); resp.StatusCode != 404 {
		t.Errorf("other bucket: %d", resp.StatusCode)
	}
	if resp, b = r.do("GET", r.s3Base+"/monedula-sim?list-type=2", nil); resp.StatusCode != 501 || !strings.Contains(string(b), "NotImplemented") {
		t.Errorf("list: %d %s", resp.StatusCode, b)
	}
	// Writes: 403 AccessDenied with the catalog's refusal for the table whose
	// location holds the key (an engine's INSERT uploads its data file first).
	if writeRefusal(st) != "The simulator's catalog is read-only on the bridge (simulator choice): aiven.clicks is written by Aiven Iceberg Topics." {
		t.Fatalf("the rig's first table: refusal %q", writeRefusal(st))
	}
	var tf *ServedTable
	for _, x := range r.m.Tables() {
		if x.Writer == "tableflow" {
			tf = x
		}
	}
	if tf == nil {
		t.Fatal("the rig has no Tableflow table")
	}
	dataKey := r.s3Base + "/" + strings.TrimPrefix(strings.SplitN(tf.MetadataLocation, "/metadata/", 2)[0], "s3://") + "/data/new.parquet"
	for _, c := range []struct{ m, u, want string }{
		{"PUT", url, writeRefusal(st)},
		{"PUT", dataKey, tableflowRefusal},
		{"POST", dataKey + "?uploads", tableflowRefusal},
		{"DELETE", url, writeRefusal(st)},
		{"POST", r.s3Base + "/monedula-sim?delete", writeRefusal(nil)},
		{"PUT", r.s3Base + "/monedula-sim/g1/elsewhere/x.parquet", writeRefusal(nil)},
	} {
		resp, b = r.do(c.m, c.u, nil)
		var e s3Error
		// The raw body carries the quote as is (DuckDB shows it undecoded).
		if resp.StatusCode != 403 || xml.Unmarshal(b, &e) != nil || e.Code != "AccessDenied" || e.Message != "Access Denied: "+c.want ||
			!strings.Contains(string(b), "<Message>Access Denied: "+c.want+"</Message>") {
			t.Errorf("%s %s: %d %s", c.m, c.u, resp.StatusCode, b)
		}
	}
	if resp, _ = r.do("PUT", r.s3Base+"/other/x", nil); resp.StatusCode != 404 {
		t.Errorf("write to another bucket: %d", resp.StatusCode)
	}
	r.h.Storage(true)
	applyAll(t, r.m, r.h.Drain())
	if resp, b = r.do("GET", url, nil); resp.StatusCode != 503 || !strings.Contains(string(b), "ServiceUnavailable") {
		t.Errorf("storage down: %d %s", resp.StatusCode, b)
	}
	r.h.Storage(false)
	applyAll(t, r.m, r.h.Drain())
	// A drop of the mirror (the host left): every key is gone.
	r.m.Drop()
	if resp, _ = r.do("GET", url, nil); resp.StatusCode != 404 {
		t.Errorf("after drop: %d", resp.StatusCode)
	}
}
