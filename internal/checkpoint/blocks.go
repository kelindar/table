package checkpoint

import (
	"context"
	"encoding/binary"
	"encoding/json/jsontext"
	"errors"
	"io"
	"os"
	"path"
	"sync"
	"sync/atomic"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/schema"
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

// Readers keeps a bounded set of immutable local shard handles. Collisions
// replace one handle, and independent slots read concurrently.
type Readers struct {
	closed atomic.Bool
	files  []readerSlot
}

type readerSlot struct {
	sync.Mutex
	file *blockFile
}

// NewReaders budgets one file and its directory per 512 KiB of page cache.
func NewReaders(budget int64) Readers {
	return Readers{files: make([]readerSlot, min(512, max(1, budget>>19)))}
}

type blockFile struct {
	*os.File
	directory
	shard, table string
	field        string
	prefix       []byte
}

// Close drains in-flight reads and prevents the cache from reopening files.
func (r *Readers) Close() error {
	var err error
	r.closed.Store(true)
	for i := range r.files {
		slot := &r.files[i]
		slot.Lock()
		if slot.file != nil {
			err = errors.Join(err, slot.file.Close())
			slot.file = nil
		}
		slot.Unlock()
	}
	return err
}

func (s Store) openBlocks(shard string) (*blockFile, error) {
	f, err := store.OpenFile(s.Bucket, path.Join(s.Dir, shard+".bin"))
	if f == nil {
		return nil, err
	}
	b := &blockFile{File: f, shard: shard, table: s.Dir}
	header := make([]byte, directorySize)
	n, err := f.ReadAt(header, 0)
	switch {
	case err != nil && !errors.Is(err, io.EOF):
		return nil, errors.Join(err, f.Close())
	case n < 6 || header[5] != objectBlocks:
		return nil, f.Close()
	}
	info, err := f.Stat()
	if err != nil || info.Size() > min(s.Limit, row.MaxBlockBytes) || !b.decode(header[:n], info.Size()) {
		return nil, errors.Join(ErrInvalidSegment, err, f.Close())
	}
	if err := b.prepare(s); err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return b, nil
}

// A single binary column always starts at offset zero in an owned row.
func (f *blockFile) prepare(s Store) error {
	if len(s.Fields) != 1 {
		return nil
	}
	for name, d := range s.Fields {
		if !d.Kind.Binary() {
			break
		}
		doc, err := jsontext.AppendQuote([]byte{'{'}, name)
		if err != nil {
			return err
		}
		doc = append(doc, ':', '0', '}')
		f.field = name
		f.prefix = append(binary.AppendUvarint([]byte{codec.BinaryRowTag}, uint64(len(doc))), doc...)
	}
	return nil
}

var frames = sync.Pool{New: func() any { return new([]byte) }}

// ReadBlock returns false for an ordinary shard.
func (r *Readers) ReadBlock(ctx context.Context, s Store, m Manifest, shard int, id string) (codec.Record, bool, error) {
	if err := ctx.Err(); err != nil || len(r.files) == 0 {
		return codec.Record{}, false, err
	}
	slot := &r.files[shard%len(r.files)]
	slot.Lock()
	defer slot.Unlock()
	if r.closed.Load() {
		return codec.Record{}, false, os.ErrClosed
	}
	name := m.Shards[shard].ID
	f := slot.file
	if f != nil && f.shard == name && f.table == s.Dir {
		return f.read(s, m, shard, id)
	}
	if f != nil {
		slot.file = nil
		if err := f.Close(); err != nil {
			return codec.Record{}, false, err
		}
	}
	f, err := s.openBlocks(name)
	if f == nil {
		return codec.Record{}, false, err
	}
	slot.file = f
	return f.read(s, m, shard, id)
}

func (f *blockFile) read(s Store, m Manifest, shard int, id string) (codec.Record, bool, error) {
	i := int(xxh3.HashString(id) % blockCount)
	lo, hi := f.offset(i), f.offset(i+1)
	if hi == lo {
		return codec.Record{}, true, nil
	}
	buf, ok := frames.Get().(*[]byte)
	if !ok {
		panic("table: invalid frame buffer")
	}
	defer frames.Put(buf)
	frame := *buf
	if cap(frame) < int(hi-lo) {
		frame = make([]byte, hi-lo)
		if len(frame) <= 128<<10 {
			*buf = frame
		}
	}
	frame = frame[:hi-lo]
	if _, err := f.ReadAt(frame, directorySize+lo); err != nil {
		return codec.Record{}, false, err
	}
	if record, ok := f.binaryPoint(s, frame, id, m, shard); ok {
		return record, true, nil
	}
	c, err := s.decodeBlock(frame, i, m, shard)
	return c.Records[id], true, err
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

func (f *blockFile) binaryPoint(s Store, frame []byte, id string, m Manifest, shard int) (codec.Record, bool) {
	if f.prefix == nil || !m.Span(shard).Contains(id) {
		return codec.Record{}, false
	}
	d := s.Fields[f.field]
	r, data := m.Meta.BinarySlot(rawColumns, frame, id, f.field, d.Size)
	if data == nil || !schema.ValidValue(d, schema.Cell{Type: d.Kind, Text: codec.Borrow(data)}, s.MaxValueBytes) {
		return codec.Record{}, false
	}
	raw := make([]byte, len(f.prefix), len(data)+len(f.prefix)+10)
	copy(raw, f.prefix)
	if d.Size == 0 {
		raw = binary.AppendUvarint(raw, uint64(len(data)))
	}
	raw = append(raw, data...)
	r.Payload = raw
	return r, true
}
