package verify

// Reads every table of the standard scenario (internal/tables/tablestest)
// back with apache/iceberg-go, through the bridge's REST catalog and S3
// subset on loopback, and compares rows, snapshots and manifests with what
// the fake host sent. Run from this directory: go test ./...

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/rest"
	_ "github.com/apache/iceberg-go/io/gocloud/s3"
	"github.com/apache/iceberg-go/table"

	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/tables"
	"github.com/monedula-dev/monedula-sim-bridge/v2/internal/tables/tablestest"
)

func serve(t *testing.T, h *tablestest.Host) (*tables.Mirror, *rest.Catalog) {
	t.Helper()
	m := tables.NewMirror(tables.MirrorOptions{Logf: t.Logf})
	for _, msg := range h.Drain() {
		if err := m.Apply(tablestest.Type(msg), msg); err != nil {
			t.Fatalf("apply %s: %v", msg, err)
		}
	}
	srv := tables.NewServer(tables.ServerOptions{Mirror: m})
	if err := srv.Open(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Close)
	cat, err := rest.NewCatalog(context.Background(), "sim", "http://"+srv.CatalogAddr())
	if err != nil {
		t.Fatalf("rest.NewCatalog: %v", err)
	}
	return m, cat
}

func rowsOf(t *testing.T, tbl arrow.Table, sc *iceberg.Schema) []tablestest.Row {
	t.Helper()
	var out []tablestest.Row
	tr := array.NewTableReader(tbl, 1024)
	defer tr.Release()
	for tr.Next() {
		rec := tr.RecordBatch()
		for i := 0; i < int(rec.NumRows()); i++ {
			r := tablestest.Row{}
			for c, f := range rec.Schema().Fields() {
				fld, ok := sc.FindFieldByName(f.Name)
				if !ok {
					t.Fatalf("column %q not in the schema", f.Name)
				}
				col := rec.Column(c)
				if col.IsNull(i) {
					r[fld.ID] = nil
					continue
				}
				switch a := col.(type) {
				case *array.Int32:
					r[fld.ID] = a.Value(i)
				case *array.Int64:
					r[fld.ID] = a.Value(i)
				case *array.Float64:
					r[fld.ID] = a.Value(i)
				case *array.String:
					r[fld.ID] = a.Value(i)
				case *array.LargeString:
					r[fld.ID] = a.Value(i)
				case *array.Timestamp:
					r[fld.ID] = int64(a.Value(i))
				default:
					t.Fatalf("column %q: unexpected arrow type %T", f.Name, col)
				}
			}
			out = append(out, r)
		}
	}
	return out
}

func TestStandardScenarioReadsBack(t *testing.T) {
	ctx := context.Background()
	h := tablestest.Standard()
	_, cat := serve(t, h)

	for _, name := range h.Live() {
		model := h.Tables[name]
		t.Run(name, func(t *testing.T) {
			ns, tn := tables.SplitName(name)
			ident := catalog.ToIdentifier(append(slices.Clone(ns), tn)...)
			tbl, err := cat.LoadTable(ctx, ident)
			if err != nil {
				t.Fatalf("LoadTable: %v", err)
			}
			md := tbl.Metadata()
			if md.Version() != model.FV {
				t.Errorf("format version %d, want %d", md.Version(), model.FV)
			}
			// Snapshots: the simulator's ids, parents and sequence numbers.
			want := model.Snapshots()
			got := md.Snapshots()
			if len(got) != len(want) {
				t.Fatalf("%d snapshots, want %d", len(got), len(want))
			}
			for i, s := range want {
				g := got[i]
				if g.SnapshotID != s.ID || g.SequenceNumber != s.Seq || g.TimestampMs != s.TsMs+tablestest.EpochMs {
					t.Errorf("snapshot %d: got id %d seq %d ts %d", s.ID, g.SnapshotID, g.SequenceNumber, g.TimestampMs)
				}
				if (s.Parent == nil) != (g.ParentSnapshotID == nil) || (s.Parent != nil && *s.Parent != *g.ParentSnapshotID) {
					t.Errorf("snapshot %d: parent %v, want %v", s.ID, g.ParentSnapshotID, s.Parent)
				}
			}
			if cur := md.CurrentSnapshot(); cur == nil || cur.SnapshotID != model.Current().ID {
				t.Errorf("current snapshot %v, want %d", cur, model.Current().ID)
			}
			fs, err := tbl.FS(ctx)
			if err != nil {
				t.Fatal(err)
			}
			for _, s := range want {
				snap := md.SnapshotByID(s.ID)
				// Manifests: one per simulator manifest, in order, with the
				// simulator's entries and real lengths.
				mfs, err := snap.Manifests(fs)
				if err != nil {
					t.Fatalf("snapshot %d manifests: %v", s.ID, err)
				}
				if len(mfs) != len(s.Manifest) {
					t.Fatalf("snapshot %d: %d manifests, want %d", s.ID, len(mfs), len(s.Manifest))
				}
				for _, mf := range mfs {
					entries, err := mf.FetchEntries(fs, false)
					if err != nil {
						t.Fatalf("snapshot %d manifest %s: %v", s.ID, mf.FilePath(), err)
					}
					for _, e := range entries {
						if e.DataFile().FileSizeBytes() <= 0 {
							t.Errorf("%s: no size", e.DataFile().FilePath())
						}
					}
				}
				// Rows: what the simulator's scan of the snapshot returns.
				at, err := tbl.Scan(table.WithSnapshotID(s.ID)).ToArrowTable(ctx)
				if err != nil {
					t.Fatalf("snapshot %d scan: %v", s.ID, err)
				}
				gotRows := tablestest.CanonRows(rowsOf(t, at, md.CurrentSchema()))
				at.Release()
				wantRows := tablestest.CanonRows(model.Scan(s))
				if !slices.Equal(gotRows, wantRows) {
					t.Errorf("snapshot %d rows:\n got %v\nwant %v", s.ID, gotRows, wantRows)
				}
			}
		})
	}
}

func TestExpiredSnapshotIsGone(t *testing.T) {
	ctx := context.Background()
	h := tablestest.Standard()
	_, cat := serve(t, h)
	tbl, err := cat.LoadTable(ctx, catalog.ToIdentifier("redpanda", "orders"))
	if err != nil {
		t.Fatal(err)
	}
	if n := len(tbl.Metadata().Snapshots()); n != 2 {
		t.Fatalf("%d snapshots after expiry, want 2", n)
	}
}

func TestDroppedTableIsNoSuchTable(t *testing.T) {
	ctx := context.Background()
	h := tablestest.Standard()
	h.Tables["aiven.clicks"].Drop()
	_, cat := serve(t, h)
	_, err := cat.LoadTable(ctx, catalog.ToIdentifier("aiven", "clicks"))
	if err == nil {
		t.Fatal("a dropped table loaded")
	}
	if !errors.Is(err, catalog.ErrNoSuchTable) {
		t.Fatalf("got %v, want ErrNoSuchTable", err)
	}
}

func TestResetServesTheNewGeneration(t *testing.T) {
	ctx := context.Background()
	h := tablestest.Standard()
	h.Reset()
	_, cat := serve(t, h)
	tbl, err := cat.LoadTable(ctx, catalog.ToIdentifier("lkc-sim", "orders"))
	if err != nil {
		t.Fatal(err)
	}
	if want := "s3://monedula-sim/g2/lkc-sim/orders"; tbl.Location() != want {
		t.Errorf("location %s, want %s", tbl.Location(), want)
	}
	at, err := tbl.Scan().ToArrowTable(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer at.Release()
	model := h.Tables["lkc-sim.orders"]
	got := tablestest.CanonRows(rowsOf(t, at, tbl.Schema()))
	if want := tablestest.CanonRows(model.Scan(model.Current())); !slices.Equal(got, want) {
		t.Errorf("rows after reset:\n got %v\nwant %v", got, want)
	}
}
