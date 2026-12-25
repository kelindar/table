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

// Open resolves the S3 location and returns a bounded store and its key prefix.
// A supplied bucket bypasses credential discovery.
func Open(location string, bucket *s3.Bucket, maxObjectBytes int64) (*Store, string, error) {
	uri, err := url.Parse(location)
	if err != nil || uri.Scheme != "s3" || uri.Host == "" || uri.User != nil ||
		strings.ContainsAny(uri.Host, ":[]") || uri.RawQuery != "" || uri.Fragment != "" {
		return nil, "", errors.New("table: expected s3://bucket/prefix")
	}
	prefix := strings.Trim(uri.Path, "/")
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
