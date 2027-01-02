package checkpoint

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"path"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/store"
	"github.com/zeebo/xxh3"
)

// Local binary-heavy shards keep one object per manifest entry. Low hash
// bits select a separately checksummed column frame within the shard.
const (
	objectBlocks = 21
	rawColumns   = 22
	blockCount   = 128
)

type directory [(blockCount + 1) * 4]byte

var directorySize = func() int64 {
	n, err := codec.Size(make([]byte, len(directory{})))
	if err != nil {
		panic(err)
	}
	return n
}()

func (d *directory) offset(i int) int64 {
	return int64(binary.LittleEndian.Uint32(d[i*4:]))
}

func (s Store) packBlocks(c codec.Checkpoint, size int64) ([]byte, error) {
	if size < 1<<20 || len(c.Records) < 32 || len(c.Records) > 1<<16 || !store.IsFile(s.Bucket) {
		return nil, nil
	}
	for _, d := range s.Fields {
		if d.Kind.Binary() {
			return s.splitBlocks(c, size)
		}
	}
	return nil, nil
}

func (s Store) splitBlocks(c codec.Checkpoint, size int64) ([]byte, error) {
	var groups [blockCount]map[string]codec.Record
	for id, r := range c.Records {
		i := xxh3.HashString(id) % blockCount
		if groups[i] == nil {
			groups[i] = make(map[string]codec.Record)
		}
		groups[i][id] = r
	}
	var offsets directory
	// Keep the compressed format for shards whose row frames are substantially smaller.
	limit := min(s.Limit, size+size/8, row.MaxBlockBytes)
	data := make([]byte, directorySize, limit)
	for i, records := range groups {
		binary.LittleEndian.PutUint32(offsets[4*i:], uint32(len(data)-int(directorySize)))
		c.Records = records
		if len(records) == 0 {
			continue
		}
		page, err := columns(c, s.Fields)
		if errors.Is(err, store.ErrTooLarge) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		frame, err := codec.PackSized(rawColumns, page, int(size/blockCount))
		if err != nil {
			return nil, err
		}
		if int64(len(data)+len(frame)) > limit {
			return nil, nil
		}
		data = append(data, frame...)
	}
	binary.LittleEndian.PutUint32(offsets[4*blockCount:], uint32(len(data)-int(directorySize)))
	header, err := codec.Pack(objectBlocks, offsets[:])
	copy(data, header)
	return data, err
}

func (s Store) decodeBlock(data []byte, i int, m Manifest, shard int) (codec.Checkpoint, error) {
	if len(data) == 0 {
		return codec.Checkpoint{}, nil
	}
	var page columnCheckpoint
	if codec.Unpack(rawColumns, data, &page) != nil {
		return codec.Checkpoint{}, ErrInvalidSegment
	}
	page.Block.Paged = s.Paged
	c := page.Meta
	if bindColumns(&page, s.Fields, s.Hash, s.MaxValueBytes) != nil || len(c.Coverage) != 0 || c.MaxClock.Newer(m.Meta.MaxClock) {
		return codec.Checkpoint{}, ErrInvalidSegment
	}
	span := m.Span(shard)
	for id := range c.Records {
		if int(xxh3.HashString(id)%blockCount) != i || !span.Contains(id) {
			return codec.Checkpoint{}, ErrInvalidSegment
		}
	}
	return c, nil
}

// ReadBlock returns nil for an ordinary shard. Never issue additional
// requests against an object store.
func (s Store) ReadBlock(ctx context.Context, m Manifest, shard int, id string) (records map[string]codec.Record, err error) {
	i := int(xxh3.HashString(id) % blockCount)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f, err := store.OpenFile(s.Bucket, path.Join(s.Dir, m.Shards[shard].ID+".bin"))
	if f == nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	header := make([]byte, directorySize)
	n, err := f.ReadAt(header, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	if n < 6 || header[5] != objectBlocks {
		return nil, nil
	}
	var d directory
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if info.Size() > min(s.Limit, row.MaxBlockBytes) || !d.decode(header[:n], info.Size()) {
		return nil, ErrInvalidSegment
	}
	lo, hi := d.offset(i), d.offset(i+1)
	if hi == lo {
		return make(map[string]codec.Record), nil
	}
	frame := make([]byte, hi-lo)
	if _, err = f.ReadAt(frame, directorySize+lo); err != nil {
		return nil, err
	}
	c, err := s.decodeBlock(frame, i, m, shard)
	return c.Records, err
}

// Full scans read the entire file once and adopt the same column blocks.
func (s Store) unpackBlocks(ctx context.Context, data []byte, m Manifest, shard int) (map[string]codec.Record, error) {
	var d directory
	if len(data) > row.MaxBlockBytes || int64(len(data)) < directorySize || !d.decode(data[:directorySize], int64(len(data))) {
		return nil, ErrInvalidSegment
	}
	data = data[directorySize:]
	var parts [blockCount]map[string]codec.Record
	counts, err := store.ReadBatch(ctx, store.MaxShardReads, func(ctx context.Context, worker int) (int, error) {
		n := 0
		for i := worker; i < blockCount; i += store.MaxShardReads {
			lo, hi := d.offset(i), d.offset(i+1)

			c, err := s.decodeBlock(data[lo:hi], i, m, shard)
			if err != nil {
				return 0, err
			}
			parts[i] = c.Records
			n += len(c.Records)
		}
		return n, ctx.Err()
	})
	if err != nil {
		return nil, err
	}
	n := 0
	for _, k := range counts {
		n += k
	}
	records := make(map[string]codec.Record, n)
	partID := uint8(0)
	for _, part := range parts {
		if len(part) == 0 {
			continue
		}
		for id, r := range part {
			r.Base.Block.Part = partID
			records[id] = r
		}
		partID++
	}
	return records, nil
}

func (d *directory) decode(raw []byte, size int64) bool {
	var buf []byte
	if codec.Unpack(objectBlocks, raw, &buf) != nil || len(buf) != len(d) {
		return false
	}
	copy(d[:], buf)
	for i := range blockCount {
		if d.offset(i) > d.offset(i+1) {
			return false
		}
	}
	return d.offset(0) == 0 && d.offset(blockCount) == size-directorySize
}
