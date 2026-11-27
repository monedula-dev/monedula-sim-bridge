package tables

import (
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
)

// metadata.json is written by hand from the table spec (format v2, v3 where
// the table is v3): every required field, the simulator's ids, timestamps
// shifted by epochMs.

type fieldDoc struct {
	ID       int    `json:"id"`
	Name     string `json:"name"`
	Required bool   `json:"required"`
	Type     string `json:"type"`
}

type schemaDocT struct {
	Type     string     `json:"type"`
	SchemaID int        `json:"schema-id"`
	Fields   []fieldDoc `json:"fields"`
}

func schemaDoc(s Schema) schemaDocT {
	d := schemaDocT{Type: "struct", SchemaID: s.SchemaID, Fields: make([]fieldDoc, len(s.Fields))}
	for i, f := range s.Fields {
		d.Fields[i] = fieldDoc{ID: f.ID, Name: f.Name, Required: f.Required, Type: icebergTypeName(f.Type)}
	}
	return d
}

type partFieldDoc struct {
	Name      string `json:"name"`
	Transform string `json:"transform"`
	SourceID  int    `json:"source-id"`
	FieldID   int    `json:"field-id"`
}

type specDocT struct {
	SpecID int            `json:"spec-id"`
	Fields []partFieldDoc `json:"fields"`
}

func specDoc(s PartitionSpec) specDocT {
	d := specDocT{SpecID: s.SpecID, Fields: make([]partFieldDoc, len(s.Fields))}
	for i, f := range s.Fields {
		d.Fields[i] = partFieldDoc{Name: f.Name, Transform: f.Transform, SourceID: f.SourceID, FieldID: f.FieldID}
	}
	return d
}

type sortFieldDoc struct {
	Transform string `json:"transform"`
	SourceID  int    `json:"source-id"`
	Direction string `json:"direction"`
	NullOrder string `json:"null-order"`
}

type sortOrderDoc struct {
	OrderID int            `json:"order-id"`
	Fields  []sortFieldDoc `json:"fields"`
}

type refDoc struct {
	SnapshotID         int64  `json:"snapshot-id"`
	Type               string `json:"type"`
	MaxRefAgeMs        *int64 `json:"max-ref-age-ms,omitempty"`
	MaxSnapshotAgeMs   *int64 `json:"max-snapshot-age-ms,omitempty"`
	MinSnapshotsToKeep *int   `json:"min-snapshots-to-keep,omitempty"`
}

type snapshotDoc struct {
	SnapshotID       int64             `json:"snapshot-id"`
	ParentSnapshotID *int64            `json:"parent-snapshot-id,omitempty"`
	SequenceNumber   int64             `json:"sequence-number"`
	TimestampMs      int64             `json:"timestamp-ms"`
	ManifestList     string            `json:"manifest-list"`
	Summary          map[string]string `json:"summary"`
	SchemaID         *int              `json:"schema-id,omitempty"`
	FirstRowID       *int64            `json:"first-row-id,omitempty"`
	AddedRows        *int64            `json:"added-rows,omitempty"`
}

type snapLogDoc struct {
	TimestampMs int64 `json:"timestamp-ms"`
	SnapshotID  int64 `json:"snapshot-id"`
}

type metaLogDoc struct {
	TimestampMs  int64  `json:"timestamp-ms"`
	MetadataFile string `json:"metadata-file"`
}

type metadataDoc struct {
	FormatVersion       int               `json:"format-version"`
	TableUUID           string            `json:"table-uuid"`
	Location            string            `json:"location"`
	LastSequenceNumber  int64             `json:"last-sequence-number"`
	LastUpdatedMs       int64             `json:"last-updated-ms"`
	LastColumnID        int               `json:"last-column-id"`
	CurrentSchemaID     int               `json:"current-schema-id"`
	Schemas             []schemaDocT      `json:"schemas"`
	DefaultSpecID       int               `json:"default-spec-id"`
	PartitionSpecs      []specDocT        `json:"partition-specs"`
	LastPartitionID     int               `json:"last-partition-id"`
	DefaultSortOrderID  int               `json:"default-sort-order-id"`
	SortOrders          []sortOrderDoc    `json:"sort-orders"`
	Properties          map[string]string `json:"properties"`
	CurrentSnapshotID   int64             `json:"current-snapshot-id"`
	Refs                map[string]refDoc `json:"refs"`
	Snapshots           []snapshotDoc     `json:"snapshots"`
	Statistics          []any             `json:"statistics"`
	PartitionStatistics []any             `json:"partition-statistics"`
	SnapshotLog         []snapLogDoc      `json:"snapshot-log"`
	MetadataLog         []metaLogDoc      `json:"metadata-log"`
	NextRowID           *int64            `json:"next-row-id,omitempty"`
}

// sizeKeys rewrites a snapshot summary's size keys with real bytes, so an
// engine's snapshots table agrees with its files table (spec 6.6). Only the
// keys the simulator's summary has are rewritten.
func (c *vctx) sizeKeys(s Snapshot, summary map[string]string) error {
	ml := c.lookup(s.ManifestListID)
	if ml == nil {
		return fmt.Errorf("snapshot %d: manifest list not encoded", s.ID)
	}
	var added, removed, total int64
	for _, id := range ml.manifestIDs {
		mf := c.lookup(id)
		if mf == nil {
			return fmt.Errorf("snapshot %d: manifest %s not encoded", s.ID, id)
		}
		for _, en := range mf.entries {
			f := c.lookup(en.FileID)
			if f == nil {
				return fmt.Errorf("snapshot %d: file %s not encoded", s.ID, en.FileID)
			}
			size := f.summarySize()
			switch en.Status {
			case "ADDED":
				total += size
				if en.SnapshotID == s.ID {
					added += size
				}
			case "EXISTING":
				total += size
			case "DELETED":
				if en.SnapshotID == s.ID {
					removed += size
				}
			}
		}
	}
	for k, v := range map[string]int64{"added-files-size": added, "removed-files-size": removed, "total-files-size": total} {
		if _, ok := summary[k]; ok {
			summary[k] = strconv.FormatInt(v, 10)
		}
	}
	return nil
}

// metadataJSON builds the version's metadata.json, and the same document
// with only the snapshots refs reach (loadTable snapshots=refs, as Iceberg's
// suppressHistoricalSnapshots).
func (c *vctx) metadataJSON() (full, refsOnly []byte, err error) {
	md := c.md
	ep := c.conv.epochMs
	d := metadataDoc{
		FormatVersion:       c.fv,
		TableUUID:           c.in.uuid,
		Location:            s3Path(c.in.prefix),
		LastSequenceNumber:  md.LastSequenceNumber,
		LastColumnID:        md.LastColumnID,
		CurrentSchemaID:     md.CurrentSchemaID,
		DefaultSpecID:       md.DefaultSpecID,
		LastPartitionID:     md.LastPartitionID,
		DefaultSortOrderID:  md.DefaultSortOrderID,
		Properties:          map[string]string{},
		CurrentSnapshotID:   -1,
		Refs:                map[string]refDoc{},
		Snapshots:           []snapshotDoc{},
		Statistics:          []any{},
		PartitionStatistics: []any{},
		SnapshotLog:         []snapLogDoc{},
		MetadataLog:         []metaLogDoc{},
	}
	maps.Copy(d.Properties, md.Properties)
	latest := md.CreatedAtMs
	for _, s := range md.Schemas {
		d.Schemas = append(d.Schemas, schemaDoc(s))
	}
	for _, s := range md.Specs {
		d.PartitionSpecs = append(d.PartitionSpecs, specDoc(s))
	}
	for _, o := range md.SortOrders {
		od := sortOrderDoc{OrderID: o.OrderID, Fields: []sortFieldDoc{}}
		for _, f := range o.Fields {
			od.Fields = append(od.Fields, sortFieldDoc{Transform: f.Transform, SourceID: f.SourceID, Direction: f.Direction, NullOrder: f.NullOrder})
		}
		d.SortOrders = append(d.SortOrders, od)
	}
	if len(d.SortOrders) == 0 {
		d.SortOrders = []sortOrderDoc{{OrderID: 0, Fields: []sortFieldDoc{}}}
	}
	for _, name := range slices.Sorted(maps.Keys(md.Refs)) {
		r := md.Refs[name]
		d.Refs[name] = refDoc{SnapshotID: r.SnapshotID, Type: r.Type, MaxRefAgeMs: r.MaxRefAgeMs,
			MaxSnapshotAgeMs: r.MaxSnapshotAgeMs, MinSnapshotsToKeep: r.MinSnapshotsToKeep}
		latest = max(latest, r.CreatedAtMs)
	}
	if main, ok := md.Refs["main"]; ok {
		d.CurrentSnapshotID = main.SnapshotID
	}
	snaps := slices.Clone(md.Snapshots)
	slices.SortStableFunc(snaps, func(a, b Snapshot) int { return cmp.Compare(a.SequenceNumber, b.SequenceNumber) })
	for _, s := range snaps {
		ml := c.lookup(s.ManifestListID)
		if ml == nil {
			return nil, nil, fmt.Errorf("snapshot %d: manifest list not encoded", s.ID)
		}
		summary := map[string]string{}
		maps.Copy(summary, s.Summary)
		summary["operation"] = s.Operation
		if err := c.sizeKeys(s, summary); err != nil {
			return nil, nil, err
		}
		sd := snapshotDoc{SnapshotID: s.ID, ParentSnapshotID: s.ParentID, SequenceNumber: s.SequenceNumber,
			TimestampMs: s.TimestampMs + ep, ManifestList: s3Path(ml.key), Summary: summary, SchemaID: s.SchemaID}
		if c.fv >= 3 {
			if x, ok := c.snapFirst[s.ID]; ok {
				sd.FirstRowID, sd.AddedRows = ptr(x), ptr(c.snapAdded[s.ID])
			} else if x, ok := c.in.snapFirstRow[s.ID]; ok {
				sd.FirstRowID, sd.AddedRows = ptr(x), ptr(c.in.snapAddedRows[s.ID])
			}
		}
		d.Snapshots = append(d.Snapshots, sd)
		latest = max(latest, s.TimestampMs)
	}
	for _, l := range md.SnapshotLog {
		d.SnapshotLog = append(d.SnapshotLog, snapLogDoc{TimestampMs: l.TimestampMs + ep, SnapshotID: l.SnapshotID})
		latest = max(latest, l.TimestampMs)
	}
	for _, l := range md.MetadataLog {
		d.MetadataLog = append(d.MetadataLog, metaLogDoc{TimestampMs: l.TimestampMs + ep,
			MetadataFile: s3Path(metadataKey(c.in.prefix, c.in.uuid, l.Version))})
		latest = max(latest, l.TimestampMs)
	}
	d.LastUpdatedMs = latest + ep
	if c.fv >= 3 {
		d.NextRowID = ptr(c.nextRowID)
	}
	if full, err = json.Marshal(d); err != nil {
		return nil, nil, err
	}
	heads := map[int64]bool{}
	for _, r := range md.Refs {
		heads[r.SnapshotID] = true
	}
	kept := d.Snapshots[:0:0]
	for _, s := range d.Snapshots {
		if heads[s.SnapshotID] {
			kept = append(kept, s)
		}
	}
	d.Snapshots = kept
	if refsOnly, err = json.Marshal(d); err != nil {
		return nil, nil, err
	}
	return full, refsOnly, nil
}

func sortedKeys[K cmp.Ordered, V any](m map[K]V) []K {
	return slices.Sorted(maps.Keys(m))
}
