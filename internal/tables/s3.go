package tables

import (
	"bytes"
	"encoding/xml"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
)

// The read-only S3 subset (spec 6.8): GET with and without Range and HEAD on
// /<bucket>/<key>, path-style, from memory. Any signature is accepted. Error
// codes and bodies follow AWS's S3 error responses: NoSuchKey and
// NoSuchBucket (404), InvalidRange (416), AccessDenied (403, also every
// write), NotImplemented (501, ListObjectsV2), ServiceUnavailable (503, a
// modelled object storage outage).
//
// Writes (PUT, POST, DELETE) answer 403 AccessDenied with the catalog's write
// refusal for the table whose location holds the key: an engine's INSERT
// uploads its data files before it commits, so this is the refusal it
// reports, and it names the table's writer as the catalog's 403 does (spec
// 7.3). A key under no served table gets the catalog's general refusal. A
// real bucket behind read-only credentials (Tableflow's vended ones) answers
// the same code.

// S3 serves the mirror's files.
type S3 struct {
	mirror *Mirror
	reqID  atomic.Int64
}

type s3Error struct {
	XMLName    xml.Name `xml:"Error"`
	Code       string   `xml:"Code"`
	Message    string   `xml:"Message"`
	Key        string   `xml:"Key,omitempty"`
	BucketName string   `xml:"BucketName,omitempty"`
	Resource   string   `xml:"Resource,omitempty"`
	RequestID  string   `xml:"RequestId"`
}

func (s *S3) writeError(w http.ResponseWriter, r *http.Request, status int, code, msg, bucket, key string) {
	id := fmt.Sprintf("%016X", s.reqID.Add(1))
	w.Header().Set("x-amz-request-id", id)
	if r.Method == http.MethodHead {
		w.WriteHeader(status)
		return
	}
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	b, _ := xml.Marshal(s3Error{Code: code, Message: msg, Key: key, BucketName: bucket, Resource: r.URL.Path, RequestID: id})
	// encoding/xml escapes quotes in text too; element text needs only &, <
	// and > escaped, and DuckDB's httpfs shows the message without decoding
	// entities ("The simulator&#39;s catalog ..."), so the quotes go out as is.
	b = bytes.ReplaceAll(bytes.ReplaceAll(b, []byte("&#39;"), []byte("'")), []byte("&#34;"), []byte(`"`))
	w.Write([]byte(xml.Header))
	w.Write(b)
}

func (s *S3) refuse(w http.ResponseWriter, r *http.Request, msg string) {
	s.writeError(w, r, http.StatusForbidden, "AccessDenied", "Access Denied: "+msg, "", "")
}

func (s *S3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/")
	bucket, key, _ := strings.Cut(path, "/")
	if bucket != Bucket {
		s.writeError(w, r, http.StatusNotFound, "NoSuchBucket", "The specified bucket does not exist", bucket, "")
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		s.writeError(w, r, http.StatusForbidden, "AccessDenied", "Access Denied: "+writeRefusal(s.tableOf(key)), bucket, key)
		return
	}
	if key == "" {
		// ListObjects(V2) and the other bucket-level reads.
		s.writeError(w, r, http.StatusNotImplemented, "NotImplemented", "Listing is not implemented by the bridge's object store.", bucket, "")
		return
	}
	data, etag, modified, ok, down := s.mirror.Object(key)
	if down {
		w.Header().Set("Retry-After", "1")
		s.writeError(w, r, http.StatusServiceUnavailable, "ServiceUnavailable", "Please reduce your request rate. (Object storage is down in the simulator.)", bucket, key)
		return
	}
	if !ok {
		s.writeError(w, r, http.StatusNotFound, "NoSuchKey", "The specified key does not exist.", bucket, key)
		return
	}
	h := w.Header()
	h.Set("ETag", etag)
	h.Set("Last-Modified", modified.Format(http.TimeFormat))
	h.Set("Accept-Ranges", "bytes")
	h.Set("Content-Type", "application/octet-stream")
	h.Set("x-amz-request-id", fmt.Sprintf("%016X", s.reqID.Add(1)))
	size := int64(len(data))
	start, end, partial := int64(0), size-1, false
	if rg := r.Header.Get("Range"); rg != "" {
		var kind rangeKind
		start, end, kind = parseRange(rg, size)
		if kind == rangeInvalid {
			h.Set("Content-Range", "bytes */"+strconv.FormatInt(size, 10))
			s.writeError(w, r, http.StatusRequestedRangeNotSatisfiable, "InvalidRange", "The requested range is not satisfiable", bucket, key)
			return
		}
		partial = kind == rangePartial
	}
	n := end - start + 1
	if size == 0 {
		n = 0
	}
	h.Set("Content-Length", strconv.FormatInt(n, 10))
	if partial {
		h.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, size))
		w.WriteHeader(http.StatusPartialContent)
	} else {
		w.WriteHeader(http.StatusOK)
	}
	if r.Method == http.MethodGet && n > 0 {
		w.Write(data[start : end+1])
	}
}

// tableOf is the served table whose location holds key, or nil.
func (s *S3) tableOf(key string) *ServedTable {
	for _, t := range s.mirror.Tables() {
		loc, _, found := strings.Cut(strings.TrimPrefix(t.MetadataLocation, "s3://"+Bucket+"/"), "/metadata/")
		if found && strings.HasPrefix(key, loc+"/") {
			return t
		}
	}
	return nil
}

type rangeKind int

const (
	rangeWhole   rangeKind = iota // no usable range: the whole object, 200
	rangePartial                  // 206
	rangeInvalid                  // 416
)

// parseRange reads a single byte range ("bytes=a-b", "bytes=a-",
// "bytes=-n") against an object of size bytes. A range S3 ignores (a
// malformed header or several ranges) gives the whole object, as S3 does; a
// range starting past the end is not satisfiable.
func parseRange(h string, size int64) (start, end int64, kind rangeKind) {
	whole := func() (int64, int64, rangeKind) { return 0, size - 1, rangeWhole }
	spec, found := strings.CutPrefix(strings.TrimSpace(h), "bytes=")
	if !found || strings.Contains(spec, ",") {
		return whole()
	}
	a, b, found := strings.Cut(strings.TrimSpace(spec), "-")
	if !found {
		return whole()
	}
	if a == "" {
		n, err := strconv.ParseInt(b, 10, 64)
		if err != nil || n < 0 {
			return whole()
		}
		if n == 0 || size == 0 {
			return 0, 0, rangeInvalid
		}
		return size - min(n, size), size - 1, rangePartial
	}
	s, err := strconv.ParseInt(a, 10, 64)
	if err != nil || s < 0 {
		return whole()
	}
	if s >= size {
		return 0, 0, rangeInvalid
	}
	e := size - 1
	if b != "" {
		x, err := strconv.ParseInt(b, 10, 64)
		if err != nil || x < s {
			return whole()
		}
		e = min(x, size-1)
	}
	return s, e, rangePartial
}
