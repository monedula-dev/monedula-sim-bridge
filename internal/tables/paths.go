package tables

import (
	"crypto/sha1"
	"fmt"
	"net/url"
	"strconv"
	"strings"
)

// DefaultNamespace holds the tables whose simulator name has no dot
// (simulator choice, spec 6.2).
const DefaultNamespace = "default"

// SplitName maps a simulator table name to a catalog identifier: every
// dotted part but the last is a namespace level, the last is the table
// ("lkc-sim.orders" is namespace [lkc-sim], table orders). A name with no dot
// goes to namespace "default".
func SplitName(name string) (namespace []string, table string) {
	parts := strings.Split(name, ".")
	if len(parts) == 1 {
		return []string{DefaultNamespace}, name
	}
	return parts[:len(parts)-1], parts[len(parts)-1]
}

// tableKeyPrefix is a table's location inside the bucket for a generation:
// g<generation>/<namespace levels>/<table>.
func tableKeyPrefix(gen int64, name string) string {
	ns, tbl := SplitName(name)
	segs := make([]string, 0, len(ns)+2)
	segs = append(segs, "g"+strconv.FormatInt(gen, 10))
	for _, n := range ns {
		segs = append(segs, url.PathEscape(n))
	}
	segs = append(segs, url.PathEscape(tbl))
	return strings.Join(segs, "/")
}

// nameUUID is a name-based (version 5, SHA-1) UUID in the URL namespace.
func nameUUID(name string) string {
	ns := [16]byte{0x6b, 0xa7, 0xb8, 0x11, 0x9d, 0xad, 0x11, 0xd1, 0x80, 0xb4, 0x00, 0xc0, 0x4f, 0xd4, 0x30, 0xc8}
	h := sha1.New()
	h.Write(ns[:])
	h.Write([]byte(name))
	s := h.Sum(nil)[:16]
	s[6] = (s[6] & 0x0f) | 0x50
	s[8] = (s[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", s[0:4], s[4:6], s[6:8], s[8:10], s[10:16])
}

// tableUUID is stable while the table lives and new after a re-create or a
// new generation (spec 6.4).
func tableUUID(gen int64, name string, createdAtMs int64) string {
	return nameUUID(fmt.Sprintf("monedula-sim-bridge/table/g%d/%s/%d", gen, name, createdAtMs))
}

// metadataKey is the key of a table's metadata file at version. The current
// version's simulator file id is not in tables.version, so the name carries a
// UUID derived from the table UUID and the version instead (the same for a
// version whether it is current or in a later version's metadata log).
func metadataKey(prefix, uuid string, version int) string {
	return fmt.Sprintf("%s/metadata/%05d-%s.metadata.json", prefix, version, nameUUID(uuid+"/metadata/"+strconv.Itoa(version)))
}
