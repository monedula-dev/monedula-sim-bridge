package tables

import (
	"crypto/md5"
	"encoding/hex"
	"time"
)

// Bucket is the one bucket the S3 subset serves (path-style).
const Bucket = "monedula-sim"

// object is one stored file. Objects are immutable once stored.
type object struct {
	data     []byte
	etag     string // quoted MD5, as S3 answers for a single-part upload
	modified time.Time
}

func newObject(data []byte, now time.Time) *object {
	sum := md5.Sum(data)
	return &object{data: data, etag: `"` + hex.EncodeToString(sum[:]) + `"`, modified: now.UTC().Truncate(time.Second)}
}

// s3Path is the s3:// location of a key in the bucket.
func s3Path(key string) string { return "s3://" + Bucket + "/" + key }
