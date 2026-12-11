// Package tables serves the simulator's Apache Iceberg tables to real
// engines (DuckDB, PyIceberg, Spark, Trino): a mirror fed by the host's
// tables.* messages (protocol v5), an encoder that turns each pushed table
// version into real files (metadata.json, Avro manifest lists and manifests,
// Parquet data and delete files, Puffin deletion vectors), a read-only
// Iceberg REST catalog and a read-only S3-compatible subset that serves those
// files from memory. See docs/protocol-v5.md, "Tables".
//
// The bridge never decides what a table contains: it encodes what the host
// sends, id for id (snapshot ids, sequence numbers, field ids, manifests and
// their entries). Only byte sizes, paths, the table UUID and, for format v3,
// row-lineage ids are the bridge's own.
package tables

// Message type names (host -> bridge, protocol v5).
const (
	TypeReset   = "tables.reset"
	TypeFiles   = "tables.files"
	TypeVersion = "tables.version"
	TypeCatalog = "tables.catalog"
	TypeGone    = "tables.gone"
	TypeStorage = "tables.storage"
)

// IsTablesMessage reports whether a message type is one of the tables.* types.
func IsTablesMessage(typ string) bool {
	switch typ {
	case TypeReset, TypeFiles, TypeVersion, TypeCatalog, TypeGone, TypeStorage:
		return true
	}
	return false
}

// ResetMessage drops the mirror; every later message carries its generation.
type ResetMessage struct {
	Type       string `json:"type"`
	Generation int64  `json:"generation"`
	EpochMs    int64  `json:"epochMs"`
}

// FilesMessage carries new immutable files of one table, in the simulator's
// own shapes.
type FilesMessage struct {
	Type       string  `json:"type"`
	Generation int64   `json:"generation"`
	Table      string  `json:"table"`
	Files      []*File `json:"files"`
}

// VersionMessage is a table's metadata at version, sent after every file it
// references.
type VersionMessage struct {
	Type       string         `json:"type"`
	Generation int64          `json:"generation"`
	Table      string         `json:"table"`
	Version    int            `json:"version"`
	Metadata   *TableMetadata `json:"metadata"`
	// Writer picks the write refusal text: connectSink, tableflow,
	// redpandaIceberg, aivenIceberg, ursaTables; absent for the table client.
	Writer string `json:"writer,omitempty"`
}

// CatalogMessage is the catalog's state: down or up, and the tables it lists.
// A table absent from Tables is dropped.
type CatalogMessage struct {
	Type       string   `json:"type"`
	Generation int64    `json:"generation"`
	Down       bool     `json:"down"`
	Tables     []string `json:"tables"`
}

// GoneMessage lists files the frame shows deleted.
type GoneMessage struct {
	Type       string   `json:"type"`
	Generation int64    `json:"generation"`
	FileIDs    []string `json:"fileIds"`
}

// StorageMessage says whether object storage is down.
type StorageMessage struct {
	Type       string `json:"type"`
	Generation int64  `json:"generation"`
	Down       bool   `json:"down"`
}

// File kinds (IcebergFile.kind).
const (
	KindData            = "data"
	KindPositionDeletes = "position_deletes"
	KindDV              = "dv"
	KindEqualityDeletes = "equality_deletes"
	KindManifest        = "manifest"
	KindManifestList    = "manifest_list"
)

// File is one simulator file (DataFile, PositionDeleteFile,
// DeletionVectorFile, EqualityDeleteFile, ManifestFile or ManifestListFile)
// without state, orphan, sizeBytes and writtenAtMs. Fields a kind does not
// have stay zero.
type File struct {
	ID   string `json:"id"`
	Kind string `json:"kind"`

	// data, position_deletes, equality_deletes; manifest (its spec).
	SpecID int `json:"specId"`
	// Partition is keyed by partition field name (data and delete files):
	// a string, a number (json.Number) or nil.
	Partition   map[string]any `json:"partition"`
	RecordCount int64          `json:"recordCount"`
	// Stats are column stats keyed by field id (data and equality delete
	// files).
	Stats map[string]Stat `json:"stats"`
	// Rows are keyed by field id (data files).
	Rows []map[string]any `json:"rows"`

	// Deletes are the (data file, position) pairs of a position delete file.
	Deletes []PositionDelete `json:"deletes"`

	// DataFileID and Positions of a deletion vector.
	DataFileID string  `json:"dataFileId"`
	Positions  []int64 `json:"positions"`

	// EqualityFieldIDs and Keys of an equality delete file.
	EqualityFieldIDs []int   `json:"equalityFieldIds"`
	Keys             [][]any `json:"keys"`

	// Manifest fields.
	Content         string             `json:"content"`
	AddedSnapshotID int64              `json:"addedSnapshotId"`
	Entries         []ManifestEntry    `json:"entries"`
	Partitions      []PartitionSummary `json:"partitions"`

	// Manifest list fields.
	SnapshotID  int64    `json:"snapshotId"`
	ManifestIDs []string `json:"manifestIds"`
}

// Stat is one column's stats: min and max when known, and the null count.
type Stat struct {
	Min       any   `json:"min"`
	Max       any   `json:"max"`
	NullCount int64 `json:"nullCount"`
}

// PositionDelete names one deleted row by data file and position.
type PositionDelete struct {
	FileID string `json:"fileId"`
	Pos    int64  `json:"pos"`
}

// ManifestEntry is one entry of a manifest.
type ManifestEntry struct {
	Status             string `json:"status"` // ADDED, EXISTING, DELETED
	SnapshotID         int64  `json:"snapshotId"`
	DataSequenceNumber int64  `json:"dataSequenceNumber"`
	FileSequenceNumber int64  `json:"fileSequenceNumber"`
	FileID             string `json:"fileId"`
}

// PartitionSummary is a manifest's summary of one partition field.
type PartitionSummary struct {
	ContainsNull bool `json:"containsNull"`
	Lower        any  `json:"lower"`
	Upper        any  `json:"upper"`
}

// TableMetadata is an IcebergTable as the host sends it.
type TableMetadata struct {
	FormatVersion      int                `json:"formatVersion"`
	Properties         map[string]string  `json:"properties"`
	Schemas            []Schema           `json:"schemas"`
	CurrentSchemaID    int                `json:"currentSchemaId"`
	LastColumnID       int                `json:"lastColumnId"`
	Specs              []PartitionSpec    `json:"specs"`
	DefaultSpecID      int                `json:"defaultSpecId"`
	LastPartitionID    int                `json:"lastPartitionId"`
	SortOrders         []SortOrder        `json:"sortOrders"`
	DefaultSortOrderID int                `json:"defaultSortOrderId"`
	Snapshots          []Snapshot         `json:"snapshots"`
	Refs               map[string]Ref     `json:"refs"`
	SnapshotLog        []SnapshotLogEntry `json:"snapshotLog"`
	MetadataLog        []MetadataLogEntry `json:"metadataLog"`
	LastSequenceNumber int64              `json:"lastSequenceNumber"`
	CreatedAtMs        int64              `json:"createdAtMs"`
}

// Schema is an IcebergSchema.
type Schema struct {
	SchemaID int     `json:"schemaId"`
	Fields   []Field `json:"fields"`
}

// Field is an IcebergField; Type is int, long, string, timestamp or double.
type Field struct {
	ID       int    `json:"id"`
	Name     string `json:"name"`
	Type     string `json:"type"`
	Required bool   `json:"required"`
}

// PartitionSpec is a partition spec.
type PartitionSpec struct {
	SpecID int              `json:"specId"`
	Fields []PartitionField `json:"fields"`
}

// PartitionField is one field of a partition spec.
type PartitionField struct {
	SourceID  int    `json:"sourceId"`
	FieldID   int    `json:"fieldId"`
	Transform string `json:"transform"`
	Name      string `json:"name"`
}

// SortOrder is a sort order.
type SortOrder struct {
	OrderID int         `json:"orderId"`
	Fields  []SortField `json:"fields"`
}

// SortField is one field of a sort order.
type SortField struct {
	SourceID  int    `json:"sourceId"`
	Transform string `json:"transform"`
	Direction string `json:"direction"`
	NullOrder string `json:"nullOrder"`
}

// Snapshot is an IcebergSnapshot.
type Snapshot struct {
	ID             int64             `json:"id"`
	ParentID       *int64            `json:"parentId"`
	SequenceNumber int64             `json:"sequenceNumber"`
	TimestampMs    int64             `json:"timestampMs"`
	Operation      string            `json:"operation"`
	ManifestListID string            `json:"manifestListId"`
	SchemaID       *int              `json:"schemaId"`
	Summary        map[string]string `json:"summary"`
}

// Ref is a branch or tag.
type Ref struct {
	SnapshotID         int64  `json:"snapshotId"`
	Type               string `json:"type"`
	CreatedAtMs        int64  `json:"createdAtMs"`
	MaxRefAgeMs        *int64 `json:"maxRefAgeMs,omitempty"`
	MaxSnapshotAgeMs   *int64 `json:"maxSnapshotAgeMs,omitempty"`
	MinSnapshotsToKeep *int   `json:"minSnapshotsToKeep,omitempty"`
}

// SnapshotLogEntry is one entry of the snapshot log.
type SnapshotLogEntry struct {
	SnapshotID  int64 `json:"snapshotId"`
	TimestampMs int64 `json:"timestampMs"`
}

// MetadataLogEntry is one earlier metadata version.
type MetadataLogEntry struct {
	Version     int    `json:"version"`
	FileID      string `json:"fileId"`
	TimestampMs int64  `json:"timestampMs"`
}
