// Package tablestest builds the tables.* messages a host sends (protocol v5)
// from a tiny model of the simulator's Iceberg tables, and computes the rows
// a scan of each snapshot must return. The unit tests of internal/tables and
// the separate verification module (verify/, read back with apache/iceberg-go)
// replay the same scenarios.
//
// The model writes the way the simulator does: one data file per partition
// per commit, a new manifest per commit with the earlier manifests reused,
// explicit sequence numbers, rows keyed by field id, timestamps in sim
// milliseconds from 0.
package tablestest

import (
	"cmp"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"maps"
	"math/bits"
	"slices"
	"strconv"
	"strings"
)

// EpochMs is the wall clock at sim time 0 the scenarios use.
const EpochMs int64 = 1795000000000

// Field is a column: Type is int, long, string, timestamp or double.
type Field struct {
	ID       int
	Name     string
	Type     string
	Required bool
}

// PartField is a partition field over a source column.
type PartField struct {
	SourceID  int
	FieldID   int
	Transform string // identity, day, hour, bucket[N]
	Name      string
}

// Row is keyed by field id; values are sim values (string, int64, float64,
// nil; timestamps in sim ms).
type Row map[int]any

// Host collects the messages of one generation and owns the id counter.
type Host struct {
	Gen    int64
	msgs   [][]byte
	nextID int
	Tables map[string]*Table
	order  []string
	down   bool
}

// NewHost starts generation gen with a tables.reset.
func NewHost(gen int64) *Host {
	h := &Host{Gen: gen, nextID: 1, Tables: map[string]*Table{}}
	h.send(map[string]any{"type": "tables.reset", "generation": gen, "epochMs": EpochMs})
	return h
}

func (h *Host) send(m map[string]any) {
	b, err := json.Marshal(m)
	if err != nil {
		panic(err)
	}
	h.msgs = append(h.msgs, b)
}

func (h *Host) id(prefix string) string {
	h.nextID++
	return fmt.Sprintf("%s-%d", prefix, h.nextID)
}

// Drain returns the messages sent since the last Drain.
func (h *Host) Drain() [][]byte {
	out := h.msgs
	h.msgs = nil
	return out
}

// Type is a message's type.
func Type(msg []byte) string {
	var e struct {
		Type string `json:"type"`
	}
	json.Unmarshal(msg, &e)
	return e.Type
}

// Catalog sends tables.catalog with every live table.
func (h *Host) Catalog() {
	h.send(map[string]any{"type": "tables.catalog", "generation": h.Gen, "down": h.down, "tables": h.Live()})
}

// SetCatalogDown sends the catalog's state with down set.
func (h *Host) SetCatalogDown(down bool) {
	h.down = down
	h.Catalog()
}

// Storage sends tables.storage.
func (h *Host) Storage(down bool) {
	h.send(map[string]any{"type": "tables.storage", "generation": h.Gen, "down": down})
}

// Live is the names of the tables not dropped, in creation order.
func (h *Host) Live() []string {
	out := []string{}
	for _, n := range h.order {
		if !h.Tables[n].Dropped {
			out = append(out, n)
		}
	}
	return out
}

// Table is one table of the model.
type Table struct {
	h       *Host
	Name    string
	Writer  string
	FV      int
	Fields  []Field
	Spec    []PartField
	Created int64

	Dropped   bool
	version   int
	lastSeq   int64
	snapshots []*Snapshot
	files     map[string]map[string]any // every file sent, by id (JSON shape)
	data      map[string]*dataFile
	dels      map[string]*deleteFile
	manifests map[string]*manifest
	lists     map[string][]string // manifest list id -> manifest ids
	metaLog   []map[string]any
	snapLog   []map[string]any
	nowMs     int64
}

// Snapshot is one snapshot of the model.
type Snapshot struct {
	ID       int64
	Parent   *int64
	Seq      int64
	TsMs     int64
	Op       string
	ListID   string
	Expired  bool
	Manifest []string
	summary  map[string]string
}

type dataFile struct {
	id       string
	rows     []Row
	seq      int64 // data sequence number
	part     map[string]any
	snapshot int64
}

type deleteFile struct {
	id       string
	kind     string // position_deletes, dv, equality_deletes
	seq      int64
	pos      map[string][]int64 // data file -> positions
	eqIDs    []int
	keys     [][]any
	snapshot int64
}

type manifest struct {
	id      string
	content string
	entries []map[string]any
	fileIDs []string
}

// CreateTable adds a table at sim time atMs (no snapshot yet; nothing sent
// until the first commit).
func (h *Host) CreateTable(name, writer string, fv int, fields []Field, spec []PartField, atMs int64) *Table {
	t := &Table{h: h, Name: name, Writer: writer, FV: fv, Fields: fields, Spec: spec, Created: atMs,
		files: map[string]map[string]any{}, data: map[string]*dataFile{}, dels: map[string]*deleteFile{},
		manifests: map[string]*manifest{}, lists: map[string][]string{}, nowMs: atMs}
	h.Tables[name] = t
	h.order = append(h.order, name)
	return t
}

func (t *Table) field(id int) Field {
	for _, f := range t.Fields {
		if f.ID == id {
			return f
		}
	}
	panic(fmt.Sprintf("no field %d", id))
}

// ---- transforms on sim values ----

func murmur3(data []byte) uint32 {
	const c1, c2 = 0xcc9e2d51, 0x1b873593
	var h uint32
	n := len(data) &^ 3
	for i := 0; i < n; i += 4 {
		k := binary.LittleEndian.Uint32(data[i:])
		k *= c1
		k = bits.RotateLeft32(k, 15)
		k *= c2
		h ^= k
		h = bits.RotateLeft32(h, 13)
		h = h*5 + 0xe6546b64
	}
	var k uint32
	switch len(data) & 3 {
	case 3:
		k ^= uint32(data[n+2]) << 16
		fallthrough
	case 2:
		k ^= uint32(data[n+1]) << 8
		fallthrough
	case 1:
		k ^= uint32(data[n])
		k *= c1
		k = bits.RotateLeft32(k, 15)
		k *= c2
		h ^= k
	}
	h ^= uint32(len(data))
	h ^= h >> 16
	h *= 0x85ebca6b
	h ^= h >> 13
	h *= 0xc2b2ae35
	h ^= h >> 16
	return h
}

func floorDiv(a, b int64) int64 {
	q := a / b
	if a%b != 0 && (a < 0) != (b < 0) {
		q--
	}
	return q
}

// simTransform is the simulator's partition value (on unshifted sim ms).
func simTransform(tr, typ string, v any) any {
	if v == nil {
		return nil
	}
	switch {
	case tr == "identity":
		return v
	case tr == "day":
		return floorDiv(v.(int64), 86400000)
	case tr == "hour":
		return floorDiv(v.(int64), 3600000)
	case strings.HasPrefix(tr, "bucket["):
		n, _ := strconv.Atoi(tr[7 : len(tr)-1])
		var b []byte
		switch x := v.(type) {
		case string:
			b = []byte(x)
		case int64:
			if typ == "timestamp" {
				x *= 1000
			}
			b = binary.LittleEndian.AppendUint64(nil, uint64(x))
		}
		return int64((int32(murmur3(b)) & 0x7fffffff) % int32(n))
	}
	panic("transform " + tr)
}

func (t *Table) partitionOf(r Row) map[string]any {
	p := map[string]any{}
	for _, pf := range t.Spec {
		p[pf.Name] = simTransform(pf.Transform, t.field(pf.SourceID).Type, r[pf.SourceID])
	}
	return p
}

func less(a, b any) bool {
	switch x := a.(type) {
	case string:
		return x < b.(string)
	case int64:
		return x < b.(int64)
	case float64:
		return x < b.(float64)
	}
	return false
}

func stats(rows []Row, ids []int) map[string]any {
	out := map[string]any{}
	for _, id := range ids {
		var lo, hi any
		nulls := 0
		for _, r := range rows {
			v := r[id]
			if v == nil {
				nulls++
				continue
			}
			if lo == nil || less(v, lo) {
				lo = v
			}
			if hi == nil || less(hi, v) {
				hi = v
			}
		}
		e := map[string]any{"nullCount": nulls}
		if lo != nil {
			e["min"], e["max"] = lo, hi
		}
		out[strconv.Itoa(id)] = e
	}
	return out
}

func jsonRow(r Row) map[string]any {
	m := map[string]any{}
	for k, v := range r {
		m[strconv.Itoa(k)] = v
	}
	return m
}

func (t *Table) fieldIDs() []int {
	ids := make([]int, len(t.Fields))
	for i, f := range t.Fields {
		ids[i] = f.ID
	}
	return ids
}

// ---- commits ----

// Commit is one snapshot being built.
type Commit struct {
	t        *Table
	snap     *Snapshot
	newData  []string
	newDels  []string
	removeDV map[string]string // data file -> DV replaced (v3)
	summary  map[string]string
}

// Begin starts a snapshot with operation op at sim time atMs.
func (t *Table) Begin(op string, atMs int64) *Commit {
	t.nowMs = atMs
	t.lastSeq++
	s := &Snapshot{ID: int64(1000 + len(t.snapshots)*7 + int(t.lastSeq)), Seq: t.lastSeq, TsMs: atMs, Op: op}
	if cur := t.Current(); cur != nil {
		s.Parent = &cur.ID
	}
	return &Commit{t: t, snap: s, removeDV: map[string]string{}, summary: map[string]string{}}
}

// Current is the head of main.
func (t *Table) Current() *Snapshot {
	for i := len(t.snapshots) - 1; i >= 0; i-- {
		if !t.snapshots[i].Expired {
			return t.snapshots[i]
		}
	}
	return nil
}

// Snapshots are the live snapshots, oldest first.
func (t *Table) Snapshots() []*Snapshot {
	var out []*Snapshot
	for _, s := range t.snapshots {
		if !s.Expired {
			out = append(out, s)
		}
	}
	return out
}

// Append writes rows: one data file per partition, in row order.
func (c *Commit) Append(rows ...Row) []string {
	t := c.t
	groups := map[string][]Row{}
	var keys []string
	parts := map[string]map[string]any{}
	for _, r := range rows {
		p := t.partitionOf(r)
		b, _ := json.Marshal(p)
		k := string(b)
		if _, ok := groups[k]; !ok {
			keys = append(keys, k)
			parts[k] = p
		}
		groups[k] = append(groups[k], r)
	}
	var ids []string
	for _, k := range keys {
		id := t.h.id("f")
		rs := groups[k]
		jr := make([]map[string]any, len(rs))
		for i, r := range rs {
			jr[i] = jsonRow(r)
		}
		t.files[id] = map[string]any{"id": id, "kind": "data", "specId": 0, "partition": parts[k],
			"recordCount": len(rs), "stats": stats(rs, t.fieldIDs()), "rows": jr}
		t.data[id] = &dataFile{id: id, rows: rs, seq: c.snap.Seq, part: parts[k], snapshot: c.snap.ID}
		c.newData = append(c.newData, id)
		ids = append(ids, id)
	}
	return ids
}

// DeletePositions deletes rows of a data file by position: a position
// delete file in v2, a deletion vector in v3 (merged with the file's
// current DV, which it replaces).
func (c *Commit) DeletePositions(dataFileID string, pos ...int64) string {
	t := c.t
	df := t.data[dataFileID]
	id := t.h.id("d")
	if t.FV >= 3 {
		all := slices.Clone(pos)
		for _, did := range t.liveDeletes(t.Current()) {
			d := t.dels[did]
			if d.kind == "dv" && d.pos[dataFileID] != nil {
				all = append(all, d.pos[dataFileID]...)
				c.removeDV[dataFileID] = did
			}
		}
		slices.Sort(all)
		all = slices.Compact(all)
		t.files[id] = map[string]any{"id": id, "kind": "dv", "dataFileId": dataFileID, "positions": all, "recordCount": len(all)}
		t.dels[id] = &deleteFile{id: id, kind: "dv", seq: c.snap.Seq, pos: map[string][]int64{dataFileID: all}, snapshot: c.snap.ID}
	} else {
		dl := make([]map[string]any, len(pos))
		for i, p := range pos {
			dl[i] = map[string]any{"fileId": dataFileID, "pos": p}
		}
		t.files[id] = map[string]any{"id": id, "kind": "position_deletes", "specId": 0, "partition": df.part,
			"deletes": dl, "recordCount": len(pos)}
		t.dels[id] = &deleteFile{id: id, kind: "position_deletes", seq: c.snap.Seq, pos: map[string][]int64{dataFileID: slices.Clone(pos)}, snapshot: c.snap.ID}
	}
	c.newDels = append(c.newDels, id)
	return id
}

// DeleteEquality writes an equality delete file over eqIDs; partition is
// the file's partition tuple (sim values).
func (c *Commit) DeleteEquality(eqIDs []int, partition map[string]any, keys ...[]any) string {
	t := c.t
	id := t.h.id("e")
	rows := make([]Row, len(keys))
	for i, k := range keys {
		rows[i] = Row{}
		for j, fid := range eqIDs {
			rows[i][fid] = k[j]
		}
	}
	t.files[id] = map[string]any{"id": id, "kind": "equality_deletes", "specId": 0, "partition": partition,
		"equalityFieldIds": eqIDs, "keys": keys, "recordCount": len(keys), "stats": stats(rows, eqIDs)}
	t.dels[id] = &deleteFile{id: id, kind: "equality_deletes", seq: c.snap.Seq, eqIDs: eqIDs, keys: keys, snapshot: c.snap.ID}
	c.newDels = append(c.newDels, id)
	return id
}

// Summary sets snapshot summary keys.
func (c *Commit) Summary(kv map[string]string) { maps.Copy(c.summary, kv) }

func (t *Table) partSummaries(ids []string) []map[string]any {
	out := make([]map[string]any, len(t.Spec))
	for i, pf := range t.Spec {
		var lo, hi any
		null := false
		for _, id := range ids {
			var p map[string]any
			if df := t.data[id]; df != nil {
				p = df.part
			} else if d := t.dels[id]; d != nil {
				p, _ = t.files[id]["partition"].(map[string]any)
				if d.kind == "dv" {
					for dfid := range d.pos {
						p = t.data[dfid].part
					}
				}
			}
			v := p[pf.Name]
			if v == nil {
				null = true
				continue
			}
			if lo == nil || less(v, lo) {
				lo = v
			}
			if hi == nil || less(hi, v) {
				hi = v
			}
		}
		out[i] = map[string]any{"containsNull": null, "lower": lo, "upper": hi}
	}
	return out
}

func (t *Table) newManifest(content string, snap *Snapshot, entries []map[string]any, ids []string) string {
	id := t.h.id("m")
	t.manifests[id] = &manifest{id: id, content: content, entries: entries, fileIDs: ids}
	t.files[id] = map[string]any{"id": id, "kind": "manifest", "content": content, "specId": 0,
		"addedSnapshotId": snap.ID, "entries": entries, "partitions": t.partSummaries(ids)}
	return id
}

// Commit lands the snapshot: new data and delete manifests after the
// previous snapshot's manifests (a DV replaced in v3 is rewritten DELETED in
// the new delete manifest and its old manifest dropped), then sends the new
// files and the version.
func (c *Commit) Commit() *Snapshot {
	t := c.t
	s := c.snap
	var prev []string
	if cur := t.Current(); cur != nil {
		prev = cur.Manifest
	}
	var ms []string
	if len(c.newData) > 0 {
		var entries []map[string]any
		for _, id := range c.newData {
			entries = append(entries, map[string]any{"status": "ADDED", "snapshotId": s.ID, "dataSequenceNumber": s.Seq, "fileSequenceNumber": s.Seq, "fileId": id})
		}
		ms = append(ms, t.newManifest("data", s, entries, c.newData))
	}
	keepPrev := prev
	if len(c.newDels) > 0 || len(c.removeDV) > 0 {
		var entries []map[string]any
		var ids []string
		for _, id := range c.newDels {
			entries = append(entries, map[string]any{"status": "ADDED", "snapshotId": s.ID, "dataSequenceNumber": s.Seq, "fileSequenceNumber": s.Seq, "fileId": id})
			ids = append(ids, id)
		}
		if len(c.removeDV) > 0 {
			// Rewrite the delete manifests holding a replaced DV: the
			// replaced DVs DELETED, the others EXISTING.
			replaced := map[string]bool{}
			for _, did := range c.removeDV {
				replaced[did] = true
			}
			keepPrev = nil
			for _, mid := range prev {
				m := t.manifests[mid]
				hit := false
				for _, fid := range m.fileIDs {
					hit = hit || replaced[fid]
				}
				if !hit {
					keepPrev = append(keepPrev, mid)
					continue
				}
				for i, fid := range m.fileIDs {
					e := m.entries[i]
					if e["status"] == "DELETED" {
						continue
					}
					ne := maps.Clone(e)
					if replaced[fid] {
						ne["status"], ne["snapshotId"] = "DELETED", s.ID
					} else {
						ne["status"] = "EXISTING"
					}
					entries = append(entries, ne)
					ids = append(ids, fid)
				}
			}
		}
		ms = append(ms, t.newManifest("deletes", s, entries, ids))
	}
	s.Manifest = append(slices.Clone(keepPrev), ms...)
	listID := t.h.id("l")
	t.lists[listID] = s.Manifest
	t.files[listID] = map[string]any{"id": listID, "kind": "manifest_list", "snapshotId": s.ID, "manifestIds": s.Manifest}
	s.ListID = listID
	summary := map[string]string{"added-data-files": strconv.Itoa(len(c.newData)), "added-files-size": "0", "total-files-size": "0"}
	maps.Copy(summary, c.summary)
	s.summary = summary
	t.snapshots = append(t.snapshots, s)
	t.snapLog = append(t.snapLog, map[string]any{"snapshotId": s.ID, "timestampMs": s.TsMs})
	// Send: data and delete files one per message, then manifests and the list.
	for _, id := range append(slices.Clone(c.newData), c.newDels...) {
		t.h.send(map[string]any{"type": "tables.files", "generation": t.h.Gen, "table": t.Name, "files": []any{t.files[id]}})
	}
	var meta []any
	for _, id := range ms {
		meta = append(meta, t.files[id])
	}
	meta = append(meta, t.files[listID])
	t.h.send(map[string]any{"type": "tables.files", "generation": t.h.Gen, "table": t.Name, "files": meta})
	t.SendVersion()
	return s
}

func (s *Snapshot) json() map[string]any {
	m := map[string]any{"id": s.ID, "parentId": s.Parent, "sequenceNumber": s.Seq, "timestampMs": s.TsMs,
		"operation": s.Op, "manifestListId": s.ListID, "schemaId": 0, "summary": s.summary}
	return m
}

// SendVersion sends the table's metadata as a new version.
func (t *Table) SendVersion() {
	if t.version > 0 {
		t.metaLog = append(t.metaLog, map[string]any{"version": t.version, "fileId": fmt.Sprintf("meta-%s-%d", t.Name, t.version), "timestampMs": t.nowMs})
	}
	t.version++
	t.h.send(t.versionMsg())
}

func (t *Table) versionMsg() map[string]any {
	fields := make([]map[string]any, len(t.Fields))
	for i, f := range t.Fields {
		fields[i] = map[string]any{"id": f.ID, "name": f.Name, "type": f.Type, "required": f.Required}
	}
	spec := make([]map[string]any, len(t.Spec))
	lastPart := 999
	for i, p := range t.Spec {
		spec[i] = map[string]any{"sourceId": p.SourceID, "fieldId": p.FieldID, "transform": p.Transform, "name": p.Name}
		lastPart = max(lastPart, p.FieldID)
	}
	var snaps []any
	for _, s := range t.Snapshots() {
		snaps = append(snaps, s.json())
	}
	refs := map[string]any{}
	if cur := t.Current(); cur != nil {
		refs["main"] = map[string]any{"snapshotId": cur.ID, "type": "branch", "createdAtMs": t.Created}
	}
	var snapLog []any
	for _, l := range t.snapLog {
		for _, s := range t.Snapshots() {
			if s.ID == l["snapshotId"] {
				snapLog = append(snapLog, l)
			}
		}
	}
	m := map[string]any{
		"formatVersion": t.FV, "properties": map[string]string{"write.format.default": "parquet"},
		"schemas": []any{map[string]any{"schemaId": 0, "fields": fields}}, "currentSchemaId": 0,
		"lastColumnId": t.Fields[len(t.Fields)-1].ID, "specs": []any{map[string]any{"specId": 0, "fields": spec}},
		"defaultSpecId": 0, "lastPartitionId": lastPart, "sortOrders": []any{map[string]any{"orderId": 0, "fields": []any{}}},
		"defaultSortOrderId": 0, "snapshots": snaps, "refs": refs, "snapshotLog": snapLog,
		"metadataLog": t.metaLog, "lastSequenceNumber": t.lastSeq, "createdAtMs": t.Created,
	}
	msg := map[string]any{"type": "tables.version", "generation": t.h.Gen, "table": t.Name, "version": t.version, "metadata": m}
	if t.Writer != "" {
		msg["writer"] = t.Writer
	}
	return msg
}

// Expire removes the oldest live snapshot and reports the files no live
// snapshot references any more (the manifest list, manifests and content
// files), as tables.gone.
func (t *Table) Expire(atMs int64) []string {
	t.nowMs = atMs
	live := t.Snapshots()
	old := live[0]
	old.Expired = true
	still := map[string]bool{}
	for _, s := range t.Snapshots() {
		still[s.ListID] = true
		for _, mid := range s.Manifest {
			still[mid] = true
			for _, fid := range t.manifests[mid].fileIDs {
				still[fid] = true
			}
		}
	}
	gone := []string{old.ListID}
	for _, mid := range old.Manifest {
		if !still[mid] {
			gone = append(gone, mid)
			for _, fid := range t.manifests[mid].fileIDs {
				if !still[fid] {
					gone = append(gone, fid)
				}
			}
		}
	}
	t.SendVersion()
	t.h.send(map[string]any{"type": "tables.gone", "generation": t.h.Gen, "fileIds": gone})
	return gone
}

// Drop drops the table: the catalog stops listing it and its files go.
func (t *Table) Drop() {
	t.Dropped = true
	t.h.Catalog()
	ids := slices.Sorted(maps.Keys(t.files))
	t.h.send(map[string]any{"type": "tables.gone", "generation": t.h.Gen, "fileIds": ids})
}

// FilesOf returns the JSON shape of a sent file (for tests that tamper).
func (t *Table) FilesOf(id string) map[string]any { return t.files[id] }

// PushAll sends every file the live snapshots reference and the current
// version again (after a tables.reset, as the host's full push).
func (t *Table) PushAll() {
	seen := map[string]bool{}
	var content, meta []string
	for _, s := range t.Snapshots() {
		for _, mid := range s.Manifest {
			for _, fid := range t.manifests[mid].fileIDs {
				if !seen[fid] {
					seen[fid] = true
					content = append(content, fid)
					if d := t.dels[fid]; d != nil && d.kind == "dv" {
						for dfid := range d.pos {
							if !seen[dfid] {
								seen[dfid] = true
								content = append(content, dfid)
							}
						}
					}
				}
			}
			if !seen[mid] {
				seen[mid] = true
				meta = append(meta, mid)
			}
		}
		meta = append(meta, s.ListID)
	}
	for _, id := range content {
		t.h.send(map[string]any{"type": "tables.files", "generation": t.h.Gen, "table": t.Name, "files": []any{t.files[id]}})
	}
	var ms []any
	for _, id := range meta {
		ms = append(ms, t.files[id])
	}
	t.h.send(map[string]any{"type": "tables.files", "generation": t.h.Gen, "table": t.Name, "files": ms})
	t.h.send(t.versionMsg())
}

// Reset moves the host to a new generation and pushes every live table
// again (an undo or a re-pair).
func (h *Host) Reset() {
	h.Gen++
	h.send(map[string]any{"type": "tables.reset", "generation": h.Gen, "epochMs": EpochMs})
	for _, n := range h.Live() {
		h.Tables[n].PushAll()
	}
	h.Catalog()
}

// ---- the reference scan ----

func (t *Table) liveDeletes(s *Snapshot) []string {
	if s == nil {
		return nil
	}
	var out []string
	for _, mid := range s.Manifest {
		m := t.manifests[mid]
		if m.content != "deletes" {
			continue
		}
		for i, fid := range m.fileIDs {
			if m.entries[i]["status"] != "DELETED" {
				out = append(out, fid)
			}
		}
	}
	return out
}

// Served converts a sim value of a column to the value an engine reads:
// int32, int64, float64, string, nil; timestamps shifted to micros.
func Served(typ string, v any) any {
	if v == nil {
		return nil
	}
	switch typ {
	case "int":
		return int32(v.(int64))
	case "timestamp":
		return (v.(int64) + EpochMs) * 1000
	}
	return v
}

// Scan is the rows of a snapshot after deletes (position deletes and DVs
// apply to data files of a data sequence number up to theirs, equality
// deletes to lower ones), as served values keyed by field id.
func (t *Table) Scan(s *Snapshot) []Row {
	dels := t.liveDeletes(s)
	var out []Row
	for _, mid := range s.Manifest {
		m := t.manifests[mid]
		if m.content != "data" {
			continue
		}
		for i, fid := range m.fileIDs {
			if m.entries[i]["status"] == "DELETED" {
				continue
			}
			df := t.data[fid]
		rows:
			for pos, r := range df.rows {
				for _, did := range dels {
					d := t.dels[did]
					switch d.kind {
					case "position_deletes", "dv":
						if d.seq >= df.seq && slices.Contains(d.pos[fid], int64(pos)) {
							continue rows
						}
					case "equality_deletes":
						if d.seq <= df.seq {
							continue
						}
						for _, k := range d.keys {
							match := true
							for j, id := range d.eqIDs {
								if r[id] != k[j] {
									match = false
								}
							}
							if match {
								continue rows
							}
						}
					}
				}
				sr := Row{}
				for _, f := range t.Fields {
					sr[f.ID] = Served(f.Type, r[f.ID])
				}
				out = append(out, sr)
			}
		}
	}
	return out
}

// Canon is a row as a comparable string (field order by id).
func Canon(r Row) string {
	ids := slices.Sorted(maps.Keys(r))
	var b strings.Builder
	for _, id := range ids {
		fmt.Fprintf(&b, "%d=%T:%v;", id, r[id], r[id])
	}
	return b.String()
}

// CanonRows is a multiset of rows as a sorted list of Canon strings.
func CanonRows(rows []Row) []string {
	out := make([]string, len(rows))
	for i, r := range rows {
		out[i] = Canon(r)
	}
	slices.SortFunc(out, cmp.Compare)
	return out
}
