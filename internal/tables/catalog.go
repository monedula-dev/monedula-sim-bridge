package tables

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
)

// The read-only Iceberg REST catalog (spec 6.2, 6.3, 7.3, 9), Iceberg
// 1.12.0's rest-catalog-open-api.yaml without a prefix.

// Endpoints is what GET /v1/config names: the read routes only, so a client
// that checks the list knows writes are not offered.
var Endpoints = []string{
	"GET /v1/{prefix}/namespaces",
	"GET /v1/{prefix}/namespaces/{namespace}",
	"HEAD /v1/{prefix}/namespaces/{namespace}",
	"GET /v1/{prefix}/namespaces/{namespace}/tables",
	"GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
	"HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}",
}

// writerNames names the table writers in write refusals.
var writerNames = map[string]string{
	"connectSink":     "the Iceberg Kafka Connect sink",
	"tableflow":       "Confluent Tableflow",
	"redpandaIceberg": "Redpanda Iceberg Topics",
	"aivenIceberg":    "Aiven Iceberg Topics",
	"ursaTables":      "StreamNative Ursa's compaction service",
	"":                "the table client",
}

// tableflowRefusal is Confluent's own wording for Tableflow tables.
const tableflowRefusal = "Tableflow tables are read-only for query engines, and all writes go through Tableflow."

// Catalog serves the REST catalog from a mirror.
type Catalog struct {
	mirror *Mirror
	// paired reports whether a host is paired; the catalog answers 503 while
	// none is.
	paired func() bool
	// s3Endpoint is the S3 subset's URL, given to clients in loadTable.
	s3Endpoint func() string
}

type errorBody struct {
	Error errorModel `json:"error"`
}

type errorModel struct {
	Message string `json:"message"`
	Type    string `json:"type"`
	Code    int    `json:"code"`
}

func writeJSON(w http.ResponseWriter, r *http.Request, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	if r.Method != http.MethodHead {
		json.NewEncoder(w).Encode(v)
	}
}

func writeError(w http.ResponseWriter, r *http.Request, code int, typ, msg string) {
	writeJSON(w, r, code, errorBody{Error: errorModel{Message: msg, Type: typ, Code: code}})
}

func catalogRefuse(w http.ResponseWriter, r *http.Request, msg string) {
	writeError(w, r, http.StatusForbidden, "ForbiddenException", msg)
}

// splitPath splits an escaped URL path into unescaped segments.
func splitPath(escaped string) ([]string, bool) {
	segs := strings.Split(strings.Trim(escaped, "/"), "/")
	for i, s := range segs {
		u, err := url.PathUnescape(s)
		if err != nil {
			return nil, false
		}
		segs[i] = u
	}
	return segs, true
}

// namespaceOf decodes a namespace path parameter: levels joined by the unit
// separator (0x1F, %1F on the wire).
func namespaceOf(s string) []string { return strings.Split(s, "\x1f") }

func (c *Catalog) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	segs, ok := splitPath(r.URL.EscapedPath())
	if !ok || len(segs) < 2 || segs[0] != "v1" {
		writeError(w, r, http.StatusBadRequest, "BadRequestException", "No route for request: "+r.Method+" "+r.URL.Path)
		return
	}
	segs = segs[1:]
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		c.refuseWrite(w, r, segs)
		return
	}
	if c.paired != nil && !c.paired() {
		writeError(w, r, http.StatusServiceUnavailable, "ServiceUnavailableException", "No simulator tab is paired with the bridge.")
		return
	}
	st := c.mirror.State()
	if st.Down {
		writeError(w, r, http.StatusServiceUnavailable, "ServiceUnavailableException", "The catalog is down in the simulator.")
		return
	}
	if st.OverCap {
		writeError(w, r, http.StatusServiceUnavailable, "SlowDownException", "The bridge's table mirror is full (--tables-max-bytes); undo or reset the playground to serve tables again.")
		return
	}
	switch {
	case len(segs) == 1 && segs[0] == "config" && r.Method == http.MethodGet:
		writeJSON(w, r, http.StatusOK, map[string]any{"defaults": map[string]string{}, "overrides": map[string]string{}, "endpoints": Endpoints})
	case len(segs) == 1 && segs[0] == "namespaces" && r.Method == http.MethodGet:
		c.listNamespaces(w, r)
	case len(segs) == 2 && segs[0] == "namespaces":
		c.namespace(w, r, namespaceOf(segs[1]))
	case len(segs) == 3 && segs[0] == "namespaces" && segs[2] == "tables" && r.Method == http.MethodGet:
		c.listTables(w, r, namespaceOf(segs[1]))
	case len(segs) == 4 && segs[0] == "namespaces" && segs[2] == "tables":
		c.loadTable(w, r, namespaceOf(segs[1]), segs[3])
	default:
		writeError(w, r, http.StatusBadRequest, "BadRequestException", "No route for request: "+r.Method+" "+r.URL.Path)
	}
}

// refuseWrite answers every write route 403 (spec 7.3): the catalog is
// read-only, naming the table's writer when the route names a table.
func (c *Catalog) refuseWrite(w http.ResponseWriter, r *http.Request, segs []string) {
	var t *ServedTable
	if len(segs) >= 4 && segs[0] == "namespaces" && segs[2] == "tables" {
		t = c.find(namespaceOf(segs[1]), segs[3])
	}
	writeError(w, r, http.StatusForbidden, "ForbiddenException", writeRefusal(t))
}

// writeRefusal is the message of a refused write to table t (nil: a write
// that names no served table). The catalog and the S3 subset give the same.
func writeRefusal(t *ServedTable) string {
	if t == nil {
		return "The simulator's catalog is read-only on the bridge (simulator choice)."
	}
	if t.Writer == "tableflow" {
		return tableflowRefusal
	}
	who, ok := writerNames[t.Writer]
	if !ok {
		who = t.Writer
	}
	return "The simulator's catalog is read-only on the bridge (simulator choice): " + t.Name + " is written by " + who + "."
}

func (c *Catalog) find(ns []string, table string) *ServedTable {
	for _, t := range c.mirror.Tables() {
		if t.Table == table && slices.Equal(t.Namespace, ns) {
			return t
		}
	}
	return nil
}

// namespaces is every namespace the listed tables imply, parents included.
func (c *Catalog) namespaces() [][]string {
	seen := map[string]bool{}
	var out [][]string
	for _, t := range c.mirror.Tables() {
		for i := 1; i <= len(t.Namespace); i++ {
			ns := t.Namespace[:i]
			k := strings.Join(ns, "\x1f")
			if !seen[k] {
				seen[k] = true
				out = append(out, slices.Clone(ns))
			}
		}
	}
	slices.SortFunc(out, func(a, b []string) int { return strings.Compare(strings.Join(a, "\x1f"), strings.Join(b, "\x1f")) })
	return out
}

func (c *Catalog) nsExists(ns []string) bool {
	for _, n := range c.namespaces() {
		if slices.Equal(n, ns) {
			return true
		}
	}
	return false
}

func noSuchNamespace(w http.ResponseWriter, r *http.Request, ns []string) {
	writeError(w, r, http.StatusNotFound, "NoSuchNamespaceException", "Namespace does not exist: "+strings.Join(ns, "."))
}

func (c *Catalog) listNamespaces(w http.ResponseWriter, r *http.Request) {
	var parent []string
	if p := r.URL.Query().Get("parent"); p != "" {
		parent = namespaceOf(p)
		if !c.nsExists(parent) {
			noSuchNamespace(w, r, parent)
			return
		}
	}
	out := [][]string{}
	for _, n := range c.namespaces() {
		if len(n) == len(parent)+1 && slices.Equal(n[:len(parent)], parent) {
			out = append(out, n)
		}
	}
	writeJSON(w, r, http.StatusOK, map[string]any{"namespaces": out})
}

func (c *Catalog) namespace(w http.ResponseWriter, r *http.Request, ns []string) {
	if !c.nsExists(ns) {
		noSuchNamespace(w, r, ns)
		return
	}
	if r.Method == http.MethodHead {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	writeJSON(w, r, http.StatusOK, map[string]any{"namespace": ns, "properties": map[string]string{}})
}

type tableIdentifier struct {
	Namespace []string `json:"namespace"`
	Name      string   `json:"name"`
}

func (c *Catalog) listTables(w http.ResponseWriter, r *http.Request, ns []string) {
	if !c.nsExists(ns) {
		noSuchNamespace(w, r, ns)
		return
	}
	out := []tableIdentifier{}
	for _, t := range c.mirror.Tables() {
		if slices.Equal(t.Namespace, ns) {
			out = append(out, tableIdentifier{Namespace: t.Namespace, Name: t.Table})
		}
	}
	writeJSON(w, r, http.StatusOK, map[string]any{"identifiers": out})
}

// StorageConfig is the loadTable config pointing clients at the S3 subset:
// path-style, a fixed region and dummy credentials (the endpoint accepts any
// signature). The region goes under both names: PyIceberg reads s3.region,
// the Java FileIO (Spark, Trino's REST catalog, Flink) reads client.region
// and otherwise asks the AWS SDK's provider chain, which fails off EC2
// ("Unable to load region from any of the providers in the chain").
func StorageConfig(endpoint string) map[string]string {
	return map[string]string{
		"s3.endpoint":          endpoint,
		"s3.path-style-access": "true",
		"s3.region":            "us-east-1",
		"client.region":        "us-east-1",
		"s3.access-key-id":     "sim",
		"s3.secret-access-key": "sim",
	}
}

func (c *Catalog) loadTable(w http.ResponseWriter, r *http.Request, ns []string, table string) {
	t := c.find(ns, table)
	if t == nil {
		writeError(w, r, http.StatusNotFound, "NoSuchTableException", "Table does not exist: "+strings.Join(append(slices.Clone(ns), table), "."))
		return
	}
	if r.Method == http.MethodHead {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	mode := r.URL.Query().Get("snapshots")
	if mode == "" {
		mode = "all"
	}
	if mode != "all" && mode != "refs" {
		writeError(w, r, http.StatusBadRequest, "BadRequestException", "Invalid snapshots mode: "+mode)
		return
	}
	sum := sha256.Sum256([]byte(t.MetadataLocation + "|" + mode))
	etag := `"` + hex.EncodeToString(sum[:16]) + `"`
	w.Header().Set("ETag", etag)
	if inm := r.Header.Get("If-None-Match"); inm != "" && (inm == etag || inm == "*") {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	md := t.Metadata
	if mode == "refs" {
		md = t.RefsMetadata
	}
	cfg := StorageConfig(c.s3Endpoint())
	writeJSON(w, r, http.StatusOK, map[string]any{
		"metadata-location":   t.MetadataLocation,
		"metadata":            md,
		"config":              cfg,
		"storage-credentials": []any{map[string]any{"prefix": "s3://" + Bucket + "/", "config": cfg}},
	})
}

// endpointURL is http://127.0.0.1:<port>.
func endpointURL(port int) string { return "http://127.0.0.1:" + strconv.Itoa(port) }
