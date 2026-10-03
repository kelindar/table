package table

import (
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"strings"

	"github.com/kelindar/s3"
	"github.com/kelindar/s3/aws"
)

func connect(location string, bucket *s3.Bucket) (*s3.Bucket, string, error) {
	uri, err := url.Parse(location)
	if err != nil || uri.Scheme != "s3" || uri.Host == "" || uri.User != nil ||
		strings.ContainsAny(uri.Host, ":[]") || uri.RawQuery != "" || uri.Fragment != "" {
		return nil, "", errors.New("table: expected s3://bucket/prefix")
	}
	prefix := strings.Trim(uri.Path, "/")
	if prefix != "" && !fs.ValidPath(prefix) {
		return nil, "", errors.New("table: invalid S3 prefix")
	}
	if bucket != nil {
		return bucket, prefix, nil
	}
	key, err := aws.AmbientKey("s3", "", nil)
	if err != nil {
		return nil, "", fmt.Errorf("table: load S3 credentials: %w", err)
	}
	return s3.NewBucket(key, uri.Host), prefix, nil
}
