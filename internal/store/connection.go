package store

import (
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"strings"

	"github.com/kelindar/s3"
	"github.com/kelindar/s3/aws"
)

// Destination identifies the actual bucket, including WithBucket overrides.
// Sub exposes the client configuration without issuing an S3 request.
func (s Store) Destination() (string, error) {
	dir, err := s.bucket.Sub("tables")
	if err != nil {
		return "", err
	}
	p, ok := dir.(*s3.Prefix)
	if !ok || p.Key == nil || p.Bucket == "" {
		return "", errors.New("table: missing S3 destination for WAL")
	}
	return strings.TrimRight(p.Key.BaseURI, "/") + "/" + p.Bucket, nil
}

// Open resolves the S3 location and returns a bounded store and its key prefix.
// A supplied bucket bypasses credential discovery.
func Open(location string, bucket *s3.Bucket, maxObjectBytes int64) (*Store, string, error) {
	uri, err := url.Parse(location)
	if err != nil || uri.Scheme != "s3" || uri.Host == "" || uri.User != nil ||
		strings.ContainsAny(uri.Host, ":[]") || uri.RawQuery != "" || uri.Fragment != "" {
		return nil, "", errors.New("table: expected s3://bucket/prefix")
	}
	prefix := strings.Trim(uri.Path, "/")
	if prefix == "." {
		prefix = ""
	} // path.Join resolves both spellings to the bucket root.
	if prefix != "" && !fs.ValidPath(prefix) {
		return nil, "", errors.New("table: invalid S3 prefix")
	}
	if bucket == nil {
		key, err := aws.AmbientKey("s3", "", nil)
		if err != nil {
			return nil, "", fmt.Errorf("table: load S3 credentials: %w", err)
		}
		bucket = s3.NewBucket(key, uri.Host)
	}
	return New(bucket, maxObjectBytes), prefix, nil
}
