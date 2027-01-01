package store

import (
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/kelindar/s3"
	"github.com/kelindar/s3/aws"
	"github.com/kelindar/table/internal/wait"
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

// Connection binds a store to its object namespace and optional WAL identity.
type Connection struct {
	Objects             Objects
	Requests            *Requests
	Prefix, Destination string
}

// Connect selects the backend before attempting any credential discovery.
func Connect(location string, bucket *s3.Bucket, limit int64, wal bool) (Connection, error) {
	if location != ":memory:" && !strings.HasPrefix(location, "file:") {
		s, prefix, err := Open(location, bucket, limit)
		if err != nil {
			return Connection{}, err
		}
		c := Connection{Objects: s, Requests: s.Requests, Prefix: prefix}
		if wal {
			c.Destination, err = s.Destination()
		}
		return c, err
	}
	if bucket != nil {
		return Connection{}, errors.New("table: WithBucket requires an S3 location")
	}
	localStore := &local{gate: wait.NewGate(), limit: limit}
	c := Connection{Objects: localStore, Requests: new(Requests)}
	if location == ":memory:" {
		if wal {
			return Connection{}, errors.New("table: WithWAL requires persistent storage")
		}
		localStore.memory = make(map[string][]byte)
		return c, nil
	}
	dir, err := fileDirectory(location)
	if err != nil {
		return Connection{}, err
	}
	localStore.dir = dir
	c.Destination = "file:" + dir
	return c, nil
}

func fileDirectory(location string) (string, error) {
	u, err := url.Parse(location)
	if err != nil || u.Host != "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || !strings.HasPrefix(location, "file:///") {
		return "", errors.New("table: expected file:///absolute/path")
	}
	path := u.Path
	if runtime.GOOS == "windows" {
		path = strings.TrimPrefix(path, "/")
	}
	dir := filepath.FromSlash(path)
	if !filepath.IsAbs(dir) {
		return "", errors.New("table: file path must be absolute")
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return "", fmt.Errorf("table: create database directory: %w", err)
	}
	return filepath.EvalSymlinks(dir)
}
