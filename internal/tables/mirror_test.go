package tables

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"
	"github.com/twmb/avro/ocf"

	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/tables/tablestest"
)

func applyAll(t *testing.T, m *Mirror, msgs [][]byte) {
	t.Helper()
	for _, msg := range msgs {
		if err := m.Apply(tablestest.Type(msg), msg); err != nil {
			t.Fatalf("apply %.200s: %v", msg, err)
		}
	}
}

func standardMirror(t *testing.T) (*Mirror, *tablestest.Host) {
	t.Helper()
	h := tablestest.Standard()
	m := NewMirror(MirrorOptions{Logf: t.Logf})
	applyAll(t, m, h.Drain())
	return m, h
}

func storedObject(t *testing.T, m *Mirror, path string) []byte {
	t.Helper()
	key, ok := strings.CutPrefix(path, "s3://"+Bucket+"/")
	if !ok {
		t.Fatalf("not in the bucket: %s", path)
	}
	b, _, _, ok, _ := m.Object(key)
	if !ok {
		t.Fatalf("not stored: %s", path)
	}
	return b
}

type mdDoc struct {
	FormatVersion   int    `json:"format-version"`
	Location        string `json:"location"`
	CurrentSnapshot int64  `json:"current-snapshot-id"`
	NextRowID       *int64 `json:"next-row-id"`
	Snapshots       []struct {
		ID           int64             `json:"snapshot-id"`
		ManifestList string            `json:"manifest-list"`
		Summary      map[string]string `json:"summary"`
		FirstRowID   *int64            `json:"first-row-id"`
	} `json:"snapshots"`
}

func readOCF(t *testing.T, b []byte) (*ocf.Reader, []map[string]any) {
	t.Helper()
	r, err := ocf.NewReader(bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	var out []map[string]any
	for {
		var v map[string]any
		if err := r.Decode(&v); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			t.Fatal(err)
		}
		out = append(out, v)
	}
	return r, out
}

// Every file of every table is stored, with the header metadata, field ids
// and real lengths the readers need; sizes in the summaries are real.
func TestStandardEncodesEveryFile(t *testing.T) {
	m, h := standardMirror(t)
	served := m.Tables()
	if len(served) != len(h.Live()) {
		t.Fatalf("%d tables served, want %d", len(served), len(h.Live()))
	}
	for _, st := range served {
		model := h.Tables[st.Name]
		var md mdDoc
		if err := json.Unmarshal(st.Metadata, &md); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(storedObject(t, m, st.MetadataLocation), st.Metadata) {
			t.Errorf("%s: stored metadata differs from loadTable's", st.Name)
		}
		if md.FormatVersion != model.FV || md.CurrentSnapshot != model.Current().ID {
			t.Errorf("%s: format %d current %d", st.Name, md.FormatVersion, md.CurrentSnapshot)
		}
		if (md.NextRowID != nil) != (model.FV >= 3) {
			t.Errorf("%s: next-row-id %v in format %d", st.Name, md.NextRowID, model.FV)
		}
		for _, s := range md.Snapshots {
			if s.Summary["operation"] == "" {
				t.Errorf("%s snapshot %d: no operation", st.Name, s.ID)
			}
			if (s.FirstRowID != nil) != (model.FV >= 3) {
				t.Errorf("%s snapshot %d: first-row-id %v", st.Name, s.ID, s.FirstRowID)
			}
			lr, list := readOCF(t, storedObject(t, m, s.ManifestList))
			if got := string(lr.Metadata()["avro.codec"]); got != "deflate" {
				t.Errorf("manifest list codec %q, want deflate (PyIceberg reads a missing codec as gzip)", got)
			}
			if got := string(lr.Metadata()["format-version"]); got != string(rune('0'+model.FV)) {
				t.Errorf("manifest list format-version %q", got)
			}
			if !strings.Contains(lr.Schema().String(), `"field-id":500`) {
				t.Errorf("manifest list schema without field ids: %s", lr.Schema().String())
			}
			var total int64
			for _, ml := range list {
				mb := storedObject(t, m, ml["manifest_path"].(string))
				if ml["manifest_length"].(int64) != int64(len(mb)) {
					t.Errorf("manifest_length %v, file %d bytes", ml["manifest_length"], len(mb))
				}
				mr, entries := readOCF(t, mb)
				for _, k := range []string{"schema", "schema-id", "partition-spec", "partition-spec-id", "format-version", "content"} {
					if _, ok := mr.Metadata()[k]; !ok {
						t.Errorf("manifest without %s metadata", k)
					}
				}
				for _, e := range entries {
					df := e["data_file"].(map[string]any)
					fb := storedObject(t, m, df["file_path"].(string))
					if df["file_size_in_bytes"].(int64) != int64(len(fb)) {
						t.Errorf("%s: size %v, file %d", df["file_path"], df["file_size_in_bytes"], len(fb))
					}
					if e["status"].(int32) != 2 {
						if df["file_format"] == "PUFFIN" {
							total += df["content_size_in_bytes"].(int64)
						} else {
							total += int64(len(fb))
						}
					}
					if df["file_format"] == "PARQUET" {
						checkParquet(t, fb, df)
					}
				}
			}
			if got := s.Summary["total-files-size"]; got != itoa(total) {
				t.Errorf("%s snapshot %d: total-files-size %s, files %d", st.Name, s.ID, got, total)
			}
		}
	}
}

func itoa(n int64) string { b, _ := json.Marshal(n); return string(b) }

func checkParquet(t *testing.T, b []byte, df map[string]any) {
	t.Helper()
	f, err := parquet.OpenFile(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		t.Fatalf("%s: %v", df["file_path"], err)
	}
	if f.NumRows() != df["record_count"].(int64) {
		t.Errorf("%s: %d rows, record_count %v", df["file_path"], f.NumRows(), df["record_count"])
	}
	for _, c := range f.Schema().Fields() {
		if c.ID() == 0 {
			t.Errorf("%s: column %s has no field id", df["file_path"], c.Name())
		}
	}
	if df["content"].(int32) == 1 {
		names := []string{}
		for _, c := range f.Schema().Fields() {
			names = append(names, c.Name())
		}
		if !slices.Equal(names, []string{"file_path", "pos"}) || f.Schema().Fields()[0].ID() != fieldIDDeleteFilePath {
			t.Errorf("position delete columns %v", names)
		}
	}
}

// Columns keep the schema's order (parquet.Group would sort them by name).
func TestParquetKeepsSchemaOrder(t *testing.T) {
	b, err := writeParquet([]pqColumn{{3, "zeta", typeLong, true}, {1, "alpha", typeString, false}, {2, "ts", typeTimestamp, false}},
		[][]value{{int64(1), "a", int64(5)}, {int64(2), nil, nil}})
	if err != nil {
		t.Fatal(err)
	}
	f, err := parquet.OpenFile(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, c := range f.Schema().Fields() {
		got = append(got, c.Name())
	}
	if !slices.Equal(got, []string{"zeta", "alpha", "ts"}) || f.Schema().Fields()[0].ID() != 3 {
		t.Fatalf("columns %v", got)
	}
}

func TestStaleGenerationIgnored(t *testing.T) {
	m := NewMirror(MirrorOptions{})
	if err := m.Apply(TypeCatalog, []byte(`{"type":"tables.catalog","generation":1,"tables":["a"]}`)); !errors.Is(err, ErrStale) {
		t.Fatalf("before reset: %v", err)
	}
	m.Apply(TypeReset, []byte(`{"type":"tables.reset","generation":2,"epochMs":0}`))
	if err := m.Apply(TypeCatalog, []byte(`{"type":"tables.catalog","generation":1,"tables":["a"]}`)); !errors.Is(err, ErrStale) {
		t.Fatalf("old generation: %v", err)
	}
	if m.HasTables() {
		t.Fatal("a stale catalog was applied")
	}
}

// A version that names a file the host never sent is refused and the
// previous version stays served.
func TestVersionWithMissingFileRefused(t *testing.T) {
	h := tablestest.NewHost(1)
	tb := h.CreateTable("x.t", "", 2, []tablestest.Field{{ID: 1, Name: "id", Type: "long", Required: true}}, nil, 0)
	c := tb.Begin("append", 1)
	c.Append(tablestest.Row{1: int64(1)})
	c.Commit()
	h.Catalog()
	m := NewMirror(MirrorOptions{})
	applyAll(t, m, h.Drain())
	before := m.Tables()[0].MetadataLocation
	c = tb.Begin("append", 2)
	c.Append(tablestest.Row{1: int64(2)})
	c.Commit()
	msgs := h.Drain()
	for _, msg := range msgs[1:] { // drop the data file
		m.Apply(tablestest.Type(msg), msg)
	}
	if got := m.Tables()[0].MetadataLocation; got != before {
		t.Fatalf("served %s after a refused version, want %s", got, before)
	}
}

func TestOverCapRefusesAndSlowsDown(t *testing.T) {
	h := tablestest.Standard()
	m := NewMirror(MirrorOptions{MaxBytes: 2000})
	for _, msg := range h.Drain() {
		m.Apply(tablestest.Type(msg), msg)
	}
	if !m.State().OverCap {
		t.Fatal("not over the cap")
	}
	m.Apply(TypeReset, []byte(`{"type":"tables.reset","generation":9,"epochMs":0}`))
	if m.State().OverCap {
		t.Fatal("a reset keeps the cap state")
	}
}

func TestGoneAndDrop(t *testing.T) {
	m, h := standardMirror(t)
	var clicks *ServedTable
	for _, st := range m.Tables() {
		if st.Name == "aiven.clicks" {
			clicks = st
		}
	}
	h.Tables["aiven.clicks"].Drop()
	applyAll(t, m, h.Drain())
	key := strings.TrimPrefix(clicks.MetadataLocation, "s3://"+Bucket+"/")
	if _, _, _, ok, _ := m.Object(key); ok {
		t.Fatal("a dropped table's metadata is still served")
	}
	for _, st := range m.Tables() {
		if st.Name == "aiven.clicks" {
			t.Fatal("a dropped table is still listed")
		}
	}
}
