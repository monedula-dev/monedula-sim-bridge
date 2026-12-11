package tables

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// DefaultMaxBytes caps the bytes of the files the mirror stores (spec 11,
// --tables-max-bytes).
const DefaultMaxBytes = 256 << 20

// MirrorOptions configures a Mirror.
type MirrorOptions struct {
	// MaxBytes caps the stored file bytes; past it the version is refused
	// and the catalog answers 503 SlowDown until the next reset. 0 means
	// DefaultMaxBytes, negative means no cap.
	MaxBytes int64
	// Now stamps stored objects' Last-Modified; nil means time.Now.
	Now func() time.Time
	// Logf receives refused messages and versions; nil discards them.
	Logf func(format string, args ...any)
}

// Mirror holds the tables the host pushed: the raw simulator files of the
// current generation, their encoded forms, and the served state the catalog
// and the S3 subset read. Apply and Drop are called from one goroutine (the
// host's read loop); readers may call the read methods concurrently.
type Mirror struct {
	opts MirrorOptions

	// applyMu serializes Apply and Drop and guards the writer state.
	applyMu sync.Mutex
	active  bool // a tables.reset was received since the last drop
	gen     int64
	epochMs int64
	raw     map[string]*rawFile
	enc     map[string]*encFile
	inst    map[string]*tableInst

	// mu guards the served state below.
	mu          sync.RWMutex
	servedGen   int64
	catalogDown bool
	storageDown bool
	overCap     bool
	listed      map[string]bool
	served      map[string]*ServedTable
	store       map[string]*object
	storeBytes  int64
}

// NewMirror returns an empty mirror that ignores every message until a
// tables.reset.
func NewMirror(opts MirrorOptions) *Mirror {
	if opts.MaxBytes == 0 {
		opts.MaxBytes = DefaultMaxBytes
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Logf == nil {
		opts.Logf = func(string, ...any) {}
	}
	m := &Mirror{opts: opts}
	m.clear()
	return m
}

// ServedTable is one table version the catalog serves.
type ServedTable struct {
	Name             string // the simulator's dotted name
	Namespace        []string
	Table            string
	Writer           string
	MetadataLocation string
	// Metadata is the metadata.json document; RefsMetadata the same with
	// only the snapshots refs reach (loadTable snapshots=refs).
	Metadata     json.RawMessage
	RefsMetadata json.RawMessage
}

type rawFile struct {
	*File
	table string
}

// encFile is a file the bridge encoded: a content file, a manifest or a
// manifest list, with what manifests and manifest lists repeat about it.
type encFile struct {
	id, table, kind string
	key             string
	size            int64

	// Content files.
	content            int // 0 data, 1 position deletes (and DVs), 2 equality deletes
	format             string
	specID             int
	partition          []value
	recordCount        int64
	valueCounts        map[int]int64
	nullCounts         map[int]int64
	lower, upper       map[int][]byte
	equalityIDs        []int
	referencedDataFile string
	contentOffset      *int64
	contentSize        *int64

	// Manifests.
	mContent                                int // 0 data, 1 deletes
	seq, minSeq, addedSnapshotID            int64
	addedFiles, existingFiles, deletedFiles int32
	addedRows, existingRows, deletedRows    int64
	summaries                               []any
	entries                                 []ManifestEntry

	// Manifest lists: the manifests, in order.
	manifestIDs []string
}

// summarySize is what a snapshot summary counts for a file: the blob for a
// deletion vector (as Iceberg's ScanTaskUtil.contentSizeInBytes), the file
// otherwise.
func (e *encFile) summarySize() int64 {
	if e.contentSize != nil {
		return *e.contentSize
	}
	return e.size
}

// tableInst is one incarnation of a table in the mirror (a re-created table
// is a new one: a new UUID, a new set of keys).
type tableInst struct {
	name, uuid, prefix string
	createdAtMs        int64
	keys               map[string]bool   // every stored key of this incarnation
	metaKeys           map[string]string // metadata file id (from metadata logs) -> key
	partByTuple        map[string][]value
	// Row lineage (format v3), derived from cumulative row counts.
	manifestFirstRow map[string]int64
	snapFirstRow     map[int64]int64
	snapAddedRows    map[int64]int64
	nextRowID        int64
}

func (m *Mirror) clear() {
	m.raw = map[string]*rawFile{}
	m.enc = map[string]*encFile{}
	m.inst = map[string]*tableInst{}
	m.mu.Lock()
	m.catalogDown, m.storageDown, m.overCap = false, false, false
	m.listed = map[string]bool{}
	m.served = map[string]*ServedTable{}
	m.store = map[string]*object{}
	m.storeBytes = 0
	m.servedGen = m.gen
	m.mu.Unlock()
}

// Drop forgets everything (the host left): the catalog lists nothing and
// every key answers NoSuchKey until the next host resets the mirror.
func (m *Mirror) Drop() {
	m.applyMu.Lock()
	defer m.applyMu.Unlock()
	m.active = false
	m.gen = 0
	m.clear()
}

// ErrStale is returned for a message of another generation, or before any
// tables.reset.
var ErrStale = errors.New("tables: message of another generation")

// Apply handles one tables.* message. An error means the message was
// refused (and logged); the mirror keeps its previous state.
func (m *Mirror) Apply(typ string, data []byte) error {
	m.applyMu.Lock()
	defer m.applyMu.Unlock()
	err := m.apply(typ, data)
	if err != nil && !errors.Is(err, ErrStale) {
		m.opts.Logf("tables: %s refused: %v", typ, err)
	}
	return err
}

func decode(data []byte, v any) error {
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	return d.Decode(v)
}

func (m *Mirror) apply(typ string, data []byte) error {
	if typ == TypeReset {
		var r ResetMessage
		if err := decode(data, &r); err != nil {
			return err
		}
		m.active = true
		m.gen = r.Generation
		m.epochMs = r.EpochMs
		m.clear()
		return nil
	}
	var g struct {
		Generation int64 `json:"generation"`
	}
	if err := decode(data, &g); err != nil {
		return err
	}
	if !m.active || g.Generation != m.gen {
		return ErrStale
	}
	switch typ {
	case TypeFiles:
		var f FilesMessage
		if err := decode(data, &f); err != nil {
			return err
		}
		for _, file := range f.Files {
			if file == nil || file.ID == "" {
				return errors.New("a file without an id")
			}
			if _, done := m.enc[file.ID]; done {
				continue // immutable: already encoded
			}
			m.raw[file.ID] = &rawFile{File: file, table: f.Table}
		}
		return nil
	case TypeVersion:
		var v VersionMessage
		if err := decode(data, &v); err != nil {
			return err
		}
		if v.Metadata == nil {
			return errors.New("tables.version without metadata")
		}
		return m.applyVersion(&v)
	case TypeCatalog:
		var c CatalogMessage
		if err := decode(data, &c); err != nil {
			return err
		}
		m.applyCatalog(&c)
		return nil
	case TypeGone:
		var gm GoneMessage
		if err := decode(data, &gm); err != nil {
			return err
		}
		m.applyGone(gm.FileIDs)
		return nil
	case TypeStorage:
		var s StorageMessage
		if err := decode(data, &s); err != nil {
			return err
		}
		m.mu.Lock()
		m.storageDown = s.Down
		m.mu.Unlock()
		return nil
	}
	return fmt.Errorf("unknown message type %q", typ)
}

func (m *Mirror) applyCatalog(c *CatalogMessage) {
	listed := make(map[string]bool, len(c.Tables))
	for _, t := range c.Tables {
		listed[t] = true
	}
	var dropped []*tableInst
	for name, in := range m.inst {
		if !listed[name] {
			dropped = append(dropped, in)
			delete(m.inst, name)
		}
	}
	m.mu.Lock()
	m.catalogDown = c.Down
	m.listed = listed
	for _, in := range dropped {
		m.dropInstLocked(in)
	}
	m.mu.Unlock()
	for _, in := range dropped {
		m.forgetTable(in.name)
	}
}

// dropInstLocked removes a table incarnation's served version and every
// file stored for it. Callers hold m.mu.
func (m *Mirror) dropInstLocked(in *tableInst) {
	delete(m.served, in.name)
	for k := range in.keys {
		m.deleteLocked(k)
	}
}

// forgetTable drops the raw and encoded files of a dropped table.
func (m *Mirror) forgetTable(name string) {
	for id, r := range m.raw {
		if r.table == name {
			delete(m.raw, id)
		}
	}
	for id, e := range m.enc {
		if e.table == name {
			delete(m.enc, id)
		}
	}
}

func (m *Mirror) deleteLocked(key string) {
	if o := m.store[key]; o != nil {
		m.storeBytes -= int64(len(o.data))
		delete(m.store, key)
	}
}

func (m *Mirror) applyGone(ids []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, id := range ids {
		if e := m.enc[id]; e != nil {
			m.deleteLocked(e.key)
		}
		if r := m.raw[id]; r != nil && m.enc[id] == nil {
			delete(m.raw, id)
		}
		for _, in := range m.inst {
			if k, ok := in.metaKeys[id]; ok {
				m.deleteLocked(k)
			}
		}
	}
}

// ---- read side ----

// CatalogState is what every catalog route checks first.
type CatalogState struct {
	Down    bool // the simulator's catalog is down
	OverCap bool // the mirror refused a version past its byte cap
}

// State returns the catalog's state.
func (m *Mirror) State() CatalogState {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return CatalogState{Down: m.catalogDown, OverCap: m.overCap}
}

// Tables returns the tables the catalog lists that have a served version,
// sorted by name.
func (m *Mirror) Tables() []*ServedTable {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []*ServedTable
	for name := range m.listed {
		if st := m.served[name]; st != nil {
			out = append(out, st)
		}
	}
	slices.SortFunc(out, func(a, b *ServedTable) int { return cmp.Compare(a.Name, b.Name) })
	return out
}

// HasTables reports whether the catalog lists at least one table.
func (m *Mirror) HasTables() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.listed) > 0
}

// Object returns a stored file's bytes, ETag and modification time; ok is
// false for an unknown or gone key. storageDown reports a modelled object
// storage outage.
func (m *Mirror) Object(key string) (data []byte, etag string, modified time.Time, ok, storageDown bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.storageDown {
		return nil, "", time.Time{}, false, true
	}
	o := m.store[key]
	if o == nil {
		return nil, "", time.Time{}, false, false
	}
	return o.data, o.etag, o.modified, true, false
}

// ---- encoding a version ----

// vctx is the encoding of one pushed version: files encoded on the way are
// staged and committed only when the whole version succeeds.
type vctx struct {
	m       *Mirror
	in      *tableInst
	name    string
	md      *TableMetadata
	conv    converter
	types   map[int]Field
	specs   map[int]PartitionSpec
	schema  Schema
	fv      int
	pending map[string]*encFile
	objects map[string][]byte
	parts   map[string][]value
	// row lineage staged for this version
	firstRow  map[string]int64
	snapFirst map[int64]int64
	snapAdded map[int64]int64
	nextRowID int64
	snapSeq   map[int64]int64
}

func (m *Mirror) applyVersion(v *VersionMessage) error {
	md := v.Metadata
	if md.FormatVersion != 2 && md.FormatVersion != 3 {
		return fmt.Errorf("table %s: format version %d is not served", v.Table, md.FormatVersion)
	}
	uuid := tableUUID(m.gen, v.Table, md.CreatedAtMs)
	in := m.inst[v.Table]
	replaced := in != nil && in.uuid != uuid
	if in == nil || replaced {
		in = &tableInst{name: v.Table, uuid: uuid, prefix: tableKeyPrefix(m.gen, v.Table), createdAtMs: md.CreatedAtMs,
			keys: map[string]bool{}, metaKeys: map[string]string{}, partByTuple: map[string][]value{},
			manifestFirstRow: map[string]int64{}, snapFirstRow: map[int64]int64{}, snapAddedRows: map[int64]int64{}}
	}
	c := &vctx{m: m, in: in, name: v.Table, md: md, conv: converter{epochMs: m.epochMs},
		types: map[int]Field{}, specs: map[int]PartitionSpec{}, fv: md.FormatVersion,
		pending: map[string]*encFile{}, objects: map[string][]byte{}, parts: map[string][]value{},
		firstRow: map[string]int64{}, snapFirst: map[int64]int64{}, snapAdded: map[int64]int64{},
		nextRowID: in.nextRowID, snapSeq: map[int64]int64{}}
	schemas := slices.Clone(md.Schemas)
	slices.SortFunc(schemas, func(a, b Schema) int { return cmp.Compare(a.SchemaID, b.SchemaID) })
	found := false
	for _, s := range schemas {
		for _, f := range s.Fields {
			c.types[f.ID] = f
		}
		if s.SchemaID == md.CurrentSchemaID {
			c.schema, found = s, true
		}
	}
	if !found {
		return fmt.Errorf("table %s: no current schema %d", v.Table, md.CurrentSchemaID)
	}
	for _, s := range md.Specs {
		c.specs[s.SpecID] = s
	}
	snaps := slices.Clone(md.Snapshots)
	slices.SortFunc(snaps, func(a, b Snapshot) int { return cmp.Compare(a.SequenceNumber, b.SequenceNumber) })
	for _, s := range snaps {
		c.snapSeq[s.ID] = s.SequenceNumber
	}
	for _, s := range snaps {
		if _, err := c.manifestList(s); err != nil {
			return fmt.Errorf("table %s version %d: %w", v.Table, v.Version, err)
		}
	}
	metaKey := metadataKey(in.prefix, in.uuid, v.Version)
	full, refsOnly, err := c.metadataJSON()
	if err != nil {
		return fmt.Errorf("table %s version %d: %w", v.Table, v.Version, err)
	}
	c.objects[metaKey] = full

	// Commit: the files first, then the pointer.
	var newBytes int64
	for k, b := range c.objects {
		if !in.keys[k] {
			newBytes += int64(len(b))
		}
	}
	now := m.opts.Now()
	m.mu.Lock()
	if m.opts.MaxBytes > 0 && m.storeBytes+newBytes > m.opts.MaxBytes {
		m.overCap = true
		m.mu.Unlock()
		return fmt.Errorf("table %s version %d: the mirror would hold more than %d bytes", v.Table, v.Version, m.opts.MaxBytes)
	}
	if replaced {
		m.dropInstLocked(m.inst[v.Table])
	}
	for k, b := range c.objects {
		if in.keys[k] {
			continue
		}
		m.store[k] = newObject(b, now)
		m.storeBytes += int64(len(b))
		in.keys[k] = true
	}
	ns, tbl := SplitName(v.Table)
	m.served[v.Table] = &ServedTable{Name: v.Table, Namespace: ns, Table: tbl, Writer: v.Writer,
		MetadataLocation: s3Path(metaKey), Metadata: full, RefsMetadata: refsOnly}
	m.mu.Unlock()

	if replaced {
		for id, e := range m.enc {
			if e.table == v.Table {
				delete(m.enc, id)
			}
		}
	}
	m.inst[v.Table] = in
	for id, e := range c.pending {
		m.enc[id] = e
		if r := m.raw[id]; r != nil {
			r.Rows, r.Keys, r.Deletes, r.Positions = nil, nil, nil, nil // encoded: the bytes are what count now
		}
	}
	for k, p := range c.parts {
		in.partByTuple[k] = p
	}
	for k, x := range c.firstRow {
		in.manifestFirstRow[k] = x
	}
	for k, x := range c.snapFirst {
		in.snapFirstRow[k] = x
	}
	for k, x := range c.snapAdded {
		in.snapAddedRows[k] = x
	}
	in.nextRowID = c.nextRowID
	for _, e := range md.MetadataLog {
		in.metaKeys[e.FileID] = metadataKey(in.prefix, in.uuid, e.Version)
	}
	return nil
}

func (c *vctx) lookup(id string) *encFile {
	if e := c.pending[id]; e != nil {
		return e
	}
	if e := c.m.enc[id]; e != nil && e.table == c.name {
		return e
	}
	return nil
}

func (c *vctx) rawOf(id, kind string) (*rawFile, error) {
	r := c.m.raw[id]
	if r == nil {
		return nil, fmt.Errorf("file %s was not sent", id)
	}
	if r.table != c.name {
		return nil, fmt.Errorf("file %s belongs to table %s", id, r.table)
	}
	if kind != "" && r.Kind != kind {
		return nil, fmt.Errorf("file %s is a %s, not a %s", id, r.Kind, kind)
	}
	return r, nil
}

func (c *vctx) put(e *encFile, data []byte) {
	e.size = int64(len(data))
	c.pending[e.id] = e
	c.objects[e.key] = data
}

// content encodes a data or delete file the first time a manifest names it.
func (c *vctx) content(id string) (*encFile, error) {
	if e := c.lookup(id); e != nil {
		return e, nil
	}
	r, err := c.rawOf(id, "")
	if err != nil {
		return nil, err
	}
	switch r.Kind {
	case KindData:
		return c.dataFile(r)
	case KindPositionDeletes:
		return c.positionDeletes(r)
	case KindEqualityDeletes:
		return c.equalityDeletes(r)
	case KindDV:
		return c.deletionVector(r)
	}
	return nil, fmt.Errorf("file %s: a manifest entry cannot name a %s", id, r.Kind)
}

func fieldIDOf(k string) (int, bool) {
	n, err := strconv.Atoi(k)
	return n, err == nil
}

func (c *vctx) spec(id int) (PartitionSpec, error) {
	s, ok := c.specs[id]
	if !ok {
		return s, fmt.Errorf("no partition spec %d", id)
	}
	return s, nil
}

func tupleKey(specID int, t map[string]any) string {
	b, _ := json.Marshal(t)
	return strconv.Itoa(specID) + "|" + string(b)
}

// partitionPath is Iceberg's partitionToPath: name=value per field.
func partitionPath(spec PartitionSpec, vals []value) string {
	segs := make([]string, len(spec.Fields))
	for i, f := range spec.Fields {
		t, _ := parseTransform(f.Transform)
		segs[i] = url.QueryEscape(f.Name) + "=" + url.QueryEscape(humanPartition(t, vals[i]))
	}
	return strings.Join(segs, "/")
}

func (c *vctx) dataKey(spec PartitionSpec, part []value, name string) string {
	if len(spec.Fields) == 0 {
		return c.in.prefix + "/data/" + name
	}
	return c.in.prefix + "/data/" + partitionPath(spec, part) + "/" + name
}

// servedPartition is a file's partition tuple as served: the simulator's
// values, except fields over a timestamp column, which are recomputed on the
// shifted value (spec 6.5) from sample (a row of the file) when it has the
// source column, else copied from a data file of the table with the same
// simulator tuple, else computed from the start of the simulator's interval.
func (c *vctx) servedPartition(spec PartitionSpec, sim map[string]any, sample func(sourceID int) (value, bool)) ([]value, error) {
	out := make([]value, len(spec.Fields))
	var same []value
	if v, ok := c.parts[tupleKey(spec.SpecID, sim)]; ok {
		same = v
	} else if v, ok := c.in.partByTuple[tupleKey(spec.SpecID, sim)]; ok {
		same = v
	}
	for i, pf := range spec.Fields {
		src, ok := c.types[pf.SourceID]
		if !ok {
			return nil, fmt.Errorf("partition field %s: no source column %d", pf.Name, pf.SourceID)
		}
		t, err := parseTransform(pf.Transform)
		if err != nil {
			return nil, err
		}
		simV := sim[pf.Name]
		if !t.timeDependent(src.Type) {
			if out[i], err = c.conv.column(t.resultType(src.Type), simV); err != nil {
				return nil, fmt.Errorf("partition field %s: %w", pf.Name, err)
			}
			continue
		}
		if sample != nil {
			if sv, ok := sample(pf.SourceID); ok {
				if out[i], err = t.apply(src.Type, sv); err != nil {
					return nil, err
				}
				continue
			}
		}
		if same != nil {
			out[i] = same[i]
			continue
		}
		if out[i], err = c.shiftedFromSim(t, simV); err != nil {
			return nil, fmt.Errorf("partition field %s: %w", pf.Name, err)
		}
	}
	return out, nil
}

// shiftedFromSim maps a simulator time partition value to the served one
// through the start of its interval (a file with no row to read it from).
func (c *vctx) shiftedFromSim(t transform, simV any) (value, error) {
	if simV == nil {
		return nil, nil
	}
	n, err := asInt(simV)
	if err != nil {
		return nil, err
	}
	var startMs int64
	switch t.kind {
	case "identity":
		startMs = n
	case "hour":
		startMs = n * 3600000
	case "day":
		startMs = n * 86400000
	case "month":
		startMs = daysFromCivil(1970+floorDiv(n, 12), n-floorDiv(n, 12)*12+1, 1) * 86400000
	case "year":
		startMs = daysFromCivil(1970+n, 1, 1) * 86400000
	default: // bucket of a timestamp: the bucket of the shifted value is unknown
		return int32(n), nil
	}
	return t.apply(typeTimestamp, (startMs+c.conv.epochMs)*1000)
}

// daysFromCivil is H. Hinnant's (year, month 1-12, day) -> days since epoch.
func daysFromCivil(y, m, d int64) int64 {
	if m <= 2 {
		y--
	}
	era := floorDiv(y, 400)
	yoe := y - era*400
	mp := (m + 9) % 12
	doy := (153*mp+2)/5 + d - 1
	doe := yoe*365 + yoe/4 - yoe/100 + doy
	return era*146097 + doe - 719468
}

func (c *vctx) metrics(e *encFile, stats map[string]Stat, recordCount int64) error {
	if len(stats) == 0 {
		return nil
	}
	e.valueCounts, e.nullCounts = map[int]int64{}, map[int]int64{}
	for k, st := range stats {
		id, ok := fieldIDOf(k)
		if !ok {
			return fmt.Errorf("stats key %q is not a field id", k)
		}
		f, ok := c.types[id]
		if !ok {
			continue
		}
		e.valueCounts[id] = recordCount
		e.nullCounts[id] = st.NullCount
		for _, b := range []struct {
			v   any
			dst *map[int][]byte
		}{{st.Min, &e.lower}, {st.Max, &e.upper}} {
			if b.v == nil {
				continue
			}
			sv, err := c.conv.column(f.Type, b.v)
			if err != nil {
				return fmt.Errorf("stats of field %d: %w", id, err)
			}
			bin, err := singleValue(f.Type, sv)
			if err != nil {
				return err
			}
			if *b.dst == nil {
				*b.dst = map[int][]byte{}
			}
			(*b.dst)[id] = bin
		}
	}
	return nil
}

func (c *vctx) dataFile(r *rawFile) (*encFile, error) {
	spec, err := c.spec(r.SpecID)
	if err != nil {
		return nil, fmt.Errorf("data file %s: %w", r.ID, err)
	}
	if int64(len(r.Rows)) != r.RecordCount {
		return nil, fmt.Errorf("data file %s: %d rows for record count %d (rows were not sent)", r.ID, len(r.Rows), r.RecordCount)
	}
	// The columns the file holds: the field ids its rows carry, in the
	// current schema's order, then by id; every current column for an empty
	// file.
	present := map[int]bool{}
	for _, row := range r.Rows {
		for k := range row {
			if id, ok := fieldIDOf(k); ok {
				if _, known := c.types[id]; known {
					present[id] = true
				}
			}
		}
	}
	var ids []int
	for _, f := range c.schema.Fields {
		if len(r.Rows) == 0 || present[f.ID] {
			ids = append(ids, f.ID)
			delete(present, f.ID)
		}
	}
	ids = append(ids, sortedKeys(present)...)
	cols := make([]pqColumn, len(ids))
	rows := make([][]value, len(r.Rows))
	for i := range rows {
		rows[i] = make([]value, len(ids))
	}
	for j, id := range ids {
		f := c.types[id]
		k := strconv.Itoa(id)
		required := f.Required
		for i, row := range r.Rows {
			v, err := c.conv.column(f.Type, row[k])
			if err != nil {
				return nil, fmt.Errorf("data file %s row %d field %d: %w", r.ID, i, id, err)
			}
			if v == nil {
				required = false
			}
			rows[i][j] = v
		}
		cols[j] = pqColumn{id: id, name: f.Name, typ: f.Type, required: required}
	}
	data, err := writeParquet(cols, rows)
	if err != nil {
		return nil, fmt.Errorf("data file %s: %w", r.ID, err)
	}
	var sample func(int) (value, bool)
	if len(rows) > 0 {
		sample = func(src int) (value, bool) {
			j := slices.Index(ids, src)
			if j < 0 {
				return nil, true // a column the file does not have reads as null
			}
			return rows[0][j], true
		}
	}
	part, err := c.servedPartition(spec, r.Partition, sample)
	if err != nil {
		return nil, fmt.Errorf("data file %s: %w", r.ID, err)
	}
	c.parts[tupleKey(spec.SpecID, r.Partition)] = part
	e := &encFile{id: r.ID, table: c.name, kind: KindData, content: 0, format: "PARQUET", specID: spec.SpecID,
		partition: part, recordCount: r.RecordCount, key: c.dataKey(spec, part, r.ID+".parquet")}
	if err := c.metrics(e, r.Stats, r.RecordCount); err != nil {
		return nil, fmt.Errorf("data file %s: %w", r.ID, err)
	}
	c.put(e, data)
	return e, nil
}

func (c *vctx) positionDeletes(r *rawFile) (*encFile, error) {
	spec, err := c.spec(r.SpecID)
	if err != nil {
		return nil, fmt.Errorf("position delete file %s: %w", r.ID, err)
	}
	type del struct {
		path string
		pos  int64
	}
	dels := make([]del, len(r.Deletes))
	var first *encFile
	paths := map[string]bool{}
	for i, d := range r.Deletes {
		df, err := c.content(d.FileID)
		if err != nil {
			return nil, fmt.Errorf("position delete file %s: %w", r.ID, err)
		}
		if df.kind != KindData {
			return nil, fmt.Errorf("position delete file %s names %s, not a data file", r.ID, d.FileID)
		}
		if first == nil {
			first = df
		}
		dels[i] = del{s3Path(df.key), d.Pos}
		paths[dels[i].path] = true
	}
	slices.SortFunc(dels, func(a, b del) int {
		if x := cmp.Compare(a.path, b.path); x != 0 {
			return x
		}
		return cmp.Compare(a.pos, b.pos)
	})
	rows := make([][]value, len(dels))
	for i, d := range dels {
		rows[i] = []value{d.path, d.pos}
	}
	data, err := writeParquet([]pqColumn{
		{id: fieldIDDeleteFilePath, name: "file_path", typ: typeString, required: true},
		{id: fieldIDDeletePos, name: "pos", typ: typeLong, required: true},
	}, rows)
	if err != nil {
		return nil, fmt.Errorf("position delete file %s: %w", r.ID, err)
	}
	var part []value
	if first != nil && first.specID == spec.SpecID {
		part = first.partition
	} else if part, err = c.servedPartition(spec, r.Partition, nil); err != nil {
		return nil, fmt.Errorf("position delete file %s: %w", r.ID, err)
	}
	e := &encFile{id: r.ID, table: c.name, kind: KindPositionDeletes, content: 1, format: "PARQUET", specID: spec.SpecID,
		partition: part, recordCount: int64(len(dels)), key: c.dataKey(spec, part, r.ID+"-deletes.parquet")}
	if len(paths) == 1 {
		e.referencedDataFile = dels[0].path
	}
	c.put(e, data)
	return e, nil
}

func (c *vctx) equalityDeletes(r *rawFile) (*encFile, error) {
	spec, err := c.spec(r.SpecID)
	if err != nil {
		return nil, fmt.Errorf("equality delete file %s: %w", r.ID, err)
	}
	if len(r.EqualityFieldIDs) == 0 {
		return nil, fmt.Errorf("equality delete file %s: no equality field ids", r.ID)
	}
	cols := make([]pqColumn, len(r.EqualityFieldIDs))
	rows := make([][]value, len(r.Keys))
	for i := range rows {
		if len(r.Keys[i]) != len(cols) {
			return nil, fmt.Errorf("equality delete file %s: key %d has %d values for %d columns", r.ID, i, len(r.Keys[i]), len(cols))
		}
		rows[i] = make([]value, len(cols))
	}
	for j, id := range r.EqualityFieldIDs {
		f, ok := c.types[id]
		if !ok {
			return nil, fmt.Errorf("equality delete file %s: unknown field %d", r.ID, id)
		}
		required := f.Required
		for i, k := range r.Keys {
			v, err := c.conv.column(f.Type, k[j])
			if err != nil {
				return nil, fmt.Errorf("equality delete file %s key %d: %w", r.ID, i, err)
			}
			if v == nil {
				required = false
			}
			rows[i][j] = v
		}
		cols[j] = pqColumn{id: id, name: f.Name, typ: f.Type, required: required}
	}
	data, err := writeParquet(cols, rows)
	if err != nil {
		return nil, fmt.Errorf("equality delete file %s: %w", r.ID, err)
	}
	var sample func(int) (value, bool)
	if len(rows) > 0 {
		sample = func(src int) (value, bool) {
			j := slices.Index(r.EqualityFieldIDs, src)
			if j < 0 {
				return nil, false
			}
			return rows[0][j], true
		}
	}
	part, err := c.servedPartition(spec, r.Partition, sample)
	if err != nil {
		return nil, fmt.Errorf("equality delete file %s: %w", r.ID, err)
	}
	e := &encFile{id: r.ID, table: c.name, kind: KindEqualityDeletes, content: 2, format: "PARQUET", specID: spec.SpecID,
		partition: part, recordCount: int64(len(rows)), equalityIDs: slices.Clone(r.EqualityFieldIDs),
		key: c.dataKey(spec, part, r.ID+"-deletes.parquet")}
	if err := c.metrics(e, r.Stats, int64(len(rows))); err != nil {
		return nil, fmt.Errorf("equality delete file %s: %w", r.ID, err)
	}
	c.put(e, data)
	return e, nil
}

func (c *vctx) deletionVector(r *rawFile) (*encFile, error) {
	df, err := c.content(r.DataFileID)
	if err != nil {
		return nil, fmt.Errorf("deletion vector %s: %w", r.ID, err)
	}
	if df.kind != KindData {
		return nil, fmt.Errorf("deletion vector %s names %s, not a data file", r.ID, r.DataFileID)
	}
	data, off, n, err := writeDV(r.Positions, s3Path(df.key))
	if err != nil {
		return nil, fmt.Errorf("deletion vector %s: %w", r.ID, err)
	}
	e := &encFile{id: r.ID, table: c.name, kind: KindDV, content: 1, format: "PUFFIN", specID: df.specID,
		partition: df.partition, recordCount: int64(countUnique(r.Positions)), referencedDataFile: s3Path(df.key),
		contentOffset: &off, contentSize: &n, key: c.in.prefix + "/data/" + r.ID + ".puffin"}
	c.put(e, data)
	return e, nil
}

// ---- manifests ----

func (c *vctx) partTypes(spec PartitionSpec) ([]partType, []transform, []string, error) {
	pts := make([]partType, len(spec.Fields))
	trs := make([]transform, len(spec.Fields))
	srcs := make([]string, len(spec.Fields))
	for i, pf := range spec.Fields {
		src, ok := c.types[pf.SourceID]
		if !ok {
			return nil, nil, nil, fmt.Errorf("partition field %s: no source column %d", pf.Name, pf.SourceID)
		}
		t, err := parseTransform(pf.Transform)
		if err != nil {
			return nil, nil, nil, err
		}
		pts[i] = partType{id: pf.FieldID, name: pf.Name, typ: t.resultType(src.Type)}
		trs[i], srcs[i] = t, src.Type
	}
	return pts, trs, srcs, nil
}

func statusCode(s string) (int32, error) {
	switch s {
	case "EXISTING":
		return 0, nil
	case "ADDED":
		return 1, nil
	case "DELETED":
		return 2, nil
	}
	return 0, fmt.Errorf("unknown entry status %q", s)
}

func ptr[T any](v T) *T { return &v }

func (c *vctx) manifest(id string) (*encFile, error) {
	if e := c.lookup(id); e != nil {
		return e, nil
	}
	r, err := c.rawOf(id, KindManifest)
	if err != nil {
		return nil, err
	}
	spec, err := c.spec(r.SpecID)
	if err != nil {
		return nil, fmt.Errorf("manifest %s: %w", id, err)
	}
	pts, trs, srcs, err := c.partTypes(spec)
	if err != nil {
		return nil, fmt.Errorf("manifest %s: %w", id, err)
	}
	e := &encFile{id: id, table: c.name, kind: KindManifest, specID: spec.SpecID, addedSnapshotID: r.AddedSnapshotID,
		entries: slices.Clone(r.Entries), key: c.in.prefix + "/metadata/" + id + "-m0.avro"}
	switch r.Content {
	case "data":
		e.mContent = 0
	case "deletes":
		e.mContent = 1
	default:
		return nil, fmt.Errorf("manifest %s: unknown content %q", id, r.Content)
	}
	records := make([]map[string]any, len(r.Entries))
	files := make([]*encFile, len(r.Entries))
	var addedSeq, maxSeq int64 = -1, 0
	minLive := int64(-1)
	for i, en := range r.Entries {
		f, err := c.content(en.FileID)
		if err != nil {
			return nil, fmt.Errorf("manifest %s: %w", id, err)
		}
		if (f.content == 0) != (e.mContent == 0) {
			return nil, fmt.Errorf("manifest %s (%s) lists %s file %s", id, r.Content, f.kind, f.id)
		}
		if f.specID != spec.SpecID {
			return nil, fmt.Errorf("manifest %s (spec %d) lists file %s of spec %d", id, spec.SpecID, f.id, f.specID)
		}
		files[i] = f
		st, err := statusCode(en.Status)
		if err != nil {
			return nil, fmt.Errorf("manifest %s: %w", id, err)
		}
		switch st {
		case 0:
			e.existingFiles++
			e.existingRows += f.recordCount
		case 1:
			e.addedFiles++
			e.addedRows += f.recordCount
			addedSeq = en.FileSequenceNumber
		case 2:
			e.deletedFiles++
			e.deletedRows += f.recordCount
		}
		if st != 2 && (minLive < 0 || en.DataSequenceNumber < minLive) {
			minLive = en.DataSequenceNumber
		}
		maxSeq = max(maxSeq, en.FileSequenceNumber)
		part := map[string]any{}
		for j, p := range pts {
			part[avroName(p.name)] = f.partition[j]
		}
		df := map[string]any{
			"content":              int32(f.content),
			"file_path":            s3Path(f.key),
			"file_format":          f.format,
			"partition":            part,
			"record_count":         f.recordCount,
			"file_size_in_bytes":   f.size,
			"column_sizes":         nil,
			"value_counts":         kvInt64(f.valueCounts),
			"null_value_counts":    kvInt64(f.nullCounts),
			"nan_value_counts":     nil,
			"lower_bounds":         kvBytes(f.lower),
			"upper_bounds":         kvBytes(f.upper),
			"key_metadata":         nil,
			"split_offsets":        nil,
			"equality_ids":         nil,
			"sort_order_id":        nil,
			"referenced_data_file": nil,
		}
		if len(f.equalityIDs) > 0 {
			ids := make([]any, len(f.equalityIDs))
			for k, x := range f.equalityIDs {
				ids[k] = int32(x)
			}
			df["equality_ids"] = ids
		}
		if f.referencedDataFile != "" {
			df["referenced_data_file"] = f.referencedDataFile
		}
		if c.fv >= 3 {
			df["first_row_id"] = nil
			df["content_offset"] = nil
			df["content_size_in_bytes"] = nil
			if f.contentOffset != nil {
				df["content_offset"] = *f.contentOffset
				df["content_size_in_bytes"] = *f.contentSize
			}
		} else if f.kind == KindDV {
			return nil, fmt.Errorf("manifest %s: a deletion vector in a format v2 table", id)
		}
		records[i] = map[string]any{
			"status":               st,
			"snapshot_id":          en.SnapshotID,
			"sequence_number":      en.DataSequenceNumber,
			"file_sequence_number": en.FileSequenceNumber,
			"data_file":            df,
		}
	}
	if s, ok := c.snapSeq[r.AddedSnapshotID]; ok {
		e.seq = s
	} else if addedSeq >= 0 {
		e.seq = addedSeq
	} else {
		e.seq = maxSeq
	}
	e.minSeq = e.seq
	if minLive >= 0 {
		e.minSeq = minLive
	}
	// Partition summaries: the simulator's, except fields over a shifted
	// timestamp, recomputed from the entries' served values.
	e.summaries = make([]any, len(pts))
	for j, p := range pts {
		var s map[string]any
		if trs[j].timeDependent(srcs[j]) || len(r.Partitions) != len(pts) {
			s, err = summarize(p.typ, files, j)
		} else {
			s, err = c.simSummary(p.typ, r.Partitions[j])
		}
		if err != nil {
			return nil, fmt.Errorf("manifest %s partition summary %s: %w", id, p.name, err)
		}
		e.summaries[j] = s
	}

	schemaJSON, err := json.Marshal(schemaDoc(c.schema))
	if err != nil {
		return nil, err
	}
	specJSON, err := json.Marshal(specDoc(spec).Fields)
	if err != nil {
		return nil, err
	}
	content := "data"
	if e.mContent == 1 {
		content = "deletes"
	}
	meta := map[string]string{
		"schema":            string(schemaJSON),
		"schema-id":         strconv.Itoa(c.schema.SchemaID),
		"partition-spec":    string(specJSON),
		"partition-spec-id": strconv.Itoa(spec.SpecID),
		"format-version":    strconv.Itoa(c.fv),
		"content":           content,
	}
	avroSchema, err := manifestEntrySchema(c.fv, pts)
	if err != nil {
		return nil, err
	}
	data, err := writeOCF(avroSchema, meta, records, c.in.uuid+"/"+id)
	if err != nil {
		return nil, fmt.Errorf("manifest %s: %w", id, err)
	}
	c.put(e, data)
	return e, nil
}

func (c *vctx) simSummary(t string, s PartitionSummary) (map[string]any, error) {
	out := map[string]any{"contains_null": s.ContainsNull, "contains_nan": nil, "lower_bound": nil, "upper_bound": nil}
	for _, b := range []struct {
		v   any
		key string
	}{{s.Lower, "lower_bound"}, {s.Upper, "upper_bound"}} {
		if b.v == nil {
			continue
		}
		v, err := c.conv.column(t, b.v)
		if err != nil {
			return nil, err
		}
		bin, err := singleValue(t, v)
		if err != nil {
			return nil, err
		}
		out[b.key] = bin
	}
	return out, nil
}

func compareValues(a, b value) int {
	switch x := a.(type) {
	case int32:
		return cmp.Compare(x, b.(int32))
	case int64:
		return cmp.Compare(x, b.(int64))
	case float64:
		return cmp.Compare(x, b.(float64))
	case string:
		return strings.Compare(x, b.(string))
	}
	return 0
}

// summarize is a manifest's field summary over its files' served partition
// values (every entry, DELETED ones included, as PartitionSummary does).
func summarize(t string, files []*encFile, j int) (map[string]any, error) {
	out := map[string]any{"contains_null": false, "contains_nan": nil, "lower_bound": nil, "upper_bound": nil}
	var lo, hi value
	for _, f := range files {
		v := f.partition[j]
		if v == nil {
			out["contains_null"] = true
			continue
		}
		if lo == nil || compareValues(v, lo) < 0 {
			lo = v
		}
		if hi == nil || compareValues(v, hi) > 0 {
			hi = v
		}
	}
	if lo != nil {
		l, err := singleValue(t, lo)
		if err != nil {
			return nil, err
		}
		h, err := singleValue(t, hi)
		if err != nil {
			return nil, err
		}
		out["lower_bound"], out["upper_bound"] = l, h
	}
	return out, nil
}

// manifestList encodes a snapshot's manifest list (and everything below it).
func (c *vctx) manifestList(s Snapshot) (*encFile, error) {
	if e := c.lookup(s.ManifestListID); e != nil {
		return e, nil
	}
	r, err := c.rawOf(s.ManifestListID, KindManifestList)
	if err != nil {
		return nil, fmt.Errorf("snapshot %d: %w", s.ID, err)
	}
	if r.SnapshotID != s.ID {
		return nil, fmt.Errorf("manifest list %s is snapshot %d's, not %d's", r.ID, r.SnapshotID, s.ID)
	}
	ms := make([]*encFile, len(r.ManifestIDs))
	for i, id := range r.ManifestIDs {
		if ms[i], err = c.manifest(id); err != nil {
			return nil, fmt.Errorf("snapshot %d: %w", s.ID, err)
		}
	}
	// Row lineage (v3): each data manifest without a first_row_id gets the
	// next id range, as First Row ID Assignment's simple approach.
	var firstRow int64
	firstRows := make([]*int64, len(ms))
	if c.fv >= 3 {
		firstRow = c.nextRowID
		cursor := c.nextRowID
		for i, mf := range ms {
			if mf.mContent != 0 {
				continue
			}
			if x, ok := c.firstRow[mf.id]; ok {
				firstRows[i] = ptr(x)
			} else if x, ok := c.in.manifestFirstRow[mf.id]; ok {
				firstRows[i] = ptr(x)
			} else {
				firstRows[i] = ptr(cursor)
				c.firstRow[mf.id] = cursor
				cursor += mf.addedRows + mf.existingRows
			}
		}
		c.snapFirst[s.ID] = firstRow
		c.snapAdded[s.ID] = cursor - firstRow
		c.nextRowID = cursor
	}
	records := make([]map[string]any, len(ms))
	for i, mf := range ms {
		rec := map[string]any{
			"manifest_path":        s3Path(mf.key),
			"manifest_length":      mf.size,
			"partition_spec_id":    int32(mf.specID),
			"content":              int32(mf.mContent),
			"sequence_number":      mf.seq,
			"min_sequence_number":  mf.minSeq,
			"added_snapshot_id":    mf.addedSnapshotID,
			"added_files_count":    mf.addedFiles,
			"existing_files_count": mf.existingFiles,
			"deleted_files_count":  mf.deletedFiles,
			"added_rows_count":     mf.addedRows,
			"existing_rows_count":  mf.existingRows,
			"deleted_rows_count":   mf.deletedRows,
			"partitions":           mf.summaries,
			"key_metadata":         nil,
		}
		if c.fv >= 3 {
			rec["first_row_id"] = nil
			if firstRows[i] != nil {
				rec["first_row_id"] = *firstRows[i]
			}
		}
		records[i] = rec
	}
	parent := "null"
	if s.ParentID != nil {
		parent = strconv.FormatInt(*s.ParentID, 10)
	}
	meta := map[string]string{
		"snapshot-id":        strconv.FormatInt(s.ID, 10),
		"parent-snapshot-id": parent,
		"sequence-number":    strconv.FormatInt(s.SequenceNumber, 10),
		"format-version":     strconv.Itoa(c.fv),
	}
	if c.fv >= 3 {
		meta["first-row-id"] = strconv.FormatInt(firstRow, 10)
	}
	schema, err := manifestListSchema(c.fv)
	if err != nil {
		return nil, err
	}
	data, err := writeOCF(schema, meta, records, c.in.uuid+"/"+r.ID)
	if err != nil {
		return nil, fmt.Errorf("manifest list %s: %w", r.ID, err)
	}
	e := &encFile{id: r.ID, table: c.name, kind: KindManifestList, manifestIDs: slices.Clone(r.ManifestIDs),
		key: c.in.prefix + "/metadata/snap-" + strconv.FormatInt(s.ID, 10) + "-" + r.ID + ".avro"}
	c.put(e, data)
	return e, nil
}
