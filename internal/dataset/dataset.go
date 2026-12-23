package dataset

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"
	"time"
)

type request struct {
	Offset  int64 `json:"offset"`
	Size    int   `json:"size"`
	Samples int   `json:"samples"`
	Group   int   `json:"group"`
}

type shard struct {
	File   string `json:"file"`
	Index  string `json:"index"`
	SHA256 string `json:"sha256"`
}

// Metadata is the portable dataset summary shared with benchmark reports.
type Metadata struct {
	Plan
	Version     int     `json:"version"`
	SHA256      string  `json:"sha256"`
	Samples     int64   `json:"samples"`
	Bytes       int64   `json:"payload_bytes"`
	Workers     int     `json:"generator_workers"`
	Seconds     float64 `json:"prepare_seconds,omitempty"`
	Generation  float64 `json:"encode_worker_seconds"`
	Compression float64 `json:"compress_worker_seconds"`
	Write       float64 `json:"write_seconds,omitempty"`
}

type manifest struct {
	Metadata
	Requests []request `json:"requests,omitempty"`
	Shards   []shard   `json:"shards,omitempty"`
}

type writer struct {
	manifest
	dir           string
	limit, offset int64
	file          *os.File
	total, part   hash.Hash
}

func newWriter(dir string, limit int64, p Plan) (*writer, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}
	w := &writer{manifest: manifest{Metadata: Metadata{Plan: p, Version: 2}}, dir: dir, limit: limit, total: sha256.New(), part: sha256.New()}
	if _, err := os.Stat(filepath.Join(dir, "manifest.json")); !os.IsNotExist(err) {
		return nil, fmt.Errorf("dataset already exists or is inaccessible: %s", dir)
	}
	return w, nil
}

func (w *writer) close() error {
	if w.file == nil {
		return nil
	}
	err := w.file.Close()
	w.file = nil
	return err
}

func writeJSON(path string, value any) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
	if err != nil {
		return err
	}
	if err = json.NewEncoder(f).Encode(value); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func (w *writer) rotate() error {
	name := filepath.Base(w.file.Name())
	if err := w.close(); err != nil {
		return err
	}
	index := name + ".json"
	if err := writeJSON(filepath.Join(w.dir, index), w.Requests); err != nil {
		return err
	}
	w.Shards = append(w.Shards, shard{name, index, fmt.Sprintf("%x", w.part.Sum(nil))})
	w.Requests = nil
	w.offset = 0
	w.part.Reset()
	return nil
}

func (w *writer) write(e *encoder) error {
	start := time.Now()
	size := len(e.compressed)
	// Never split a remote_write request between files.
	if w.Version != 0 && w.file != nil && (w.offset+int64(size) > w.limit || len(w.Requests) >= 32768) {
		if err := w.rotate(); err != nil {
			return err
		}
	}
	if w.file == nil {
		name := "payload.bin"
		if len(w.Shards) > 0 {
			name = fmt.Sprintf("payload-%05d.bin", len(w.Shards))
		}
		f, err := os.OpenFile(filepath.Join(w.dir, name), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
		if err != nil {
			return err
		}
		w.file = f
	}
	if _, err := w.file.Write(e.compressed); err != nil {
		return err
	}
	w.total.Write(e.compressed)
	w.part.Write(e.compressed)
	w.Requests = append(w.Requests, request{w.offset, size, e.samples, e.group})
	w.offset += int64(size)
	w.Bytes += int64(size)
	w.Samples += int64(e.samples)
	w.Generation += e.generateTime.Seconds()
	w.Compression += e.compressTime.Seconds()
	w.Write += time.Since(start).Seconds()
	return nil
}

func (w *writer) finish(start time.Time, workers int) error {
	if len(w.Shards) > 0 {
		if err := w.rotate(); err != nil {
			return err
		}
	} else if err := w.close(); err != nil {
		return err
	}
	if w.Samples != int64(w.Points)*int64(w.Series) {
		return fmt.Errorf("incomplete generated dataset")
	}
	w.SHA256 = fmt.Sprintf("%x", w.total.Sum(nil))
	w.Workers = workers
	w.Seconds = time.Since(start).Seconds()
	// The manifest is the completion marker. No incomplete dataset is replayable.
	path := filepath.Join(w.dir, "manifest.json")
	var record any = w.manifest
	if w.Version == 0 {
		// Older clients read the original fields and a single payload.bin.
		record = struct {
			Plan
			SHA256   string    `json:"sha256"`
			Samples  int64     `json:"samples"`
			Bytes    int64     `json:"payload_bytes"`
			Seconds  float64   `json:"prepare_seconds"`
			Requests []request `json:"requests"`
		}{w.Plan, w.SHA256, w.Samples, w.Bytes, w.Seconds, w.Requests}
	}
	if err := writeJSON(path+".partial", record); err != nil {
		return err
	}
	return os.Rename(path+".partial", path)
}

func readJSON(path string, target any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, target)
}

// Old datasets and small new datasets have an inline index and one payload.
// Read at most one external index at a time for large datasets.
func (m *manifest) walk(dir string, fn func(*os.File, []request, string) error) error {
	parts := m.Shards
	if len(parts) == 0 {
		parts = []shard{{File: "payload.bin"}}
	}
	for _, part := range parts {
		if filepath.Base(part.File) != part.File || (part.Index != "" && filepath.Base(part.Index) != part.Index) {
			return fmt.Errorf("invalid shard filename")
		}
		items := m.Requests
		if len(m.Shards) > 0 {
			if part.Index == "" || part.SHA256 == "" || len(items) > 0 {
				return fmt.Errorf("invalid shard manifest")
			}
			if err := readJSON(filepath.Join(dir, part.Index), &items); err != nil {
				return err
			}
		}
		if len(items) == 0 {
			return fmt.Errorf("empty request index")
		}
		f, err := os.Open(filepath.Join(dir, part.File))
		if err != nil {
			return err
		}
		err = fn(f, items, part.SHA256)
		f.Close()
		if err != nil {
			return err
		}
	}
	return nil
}

type layout struct {
	count, maxSize int
	bytes          int64
	active         []bool
}

// Verify every file and request boundary before the first HTTP request.
func (m *manifest) verify(ctx context.Context, dir string, workers int) (layout, error) {
	l := layout{active: make([]bool, workers)}
	var samples int64
	digest := sha256.New()
	if m.Version != 0 && m.Version != 2 {
		return l, fmt.Errorf("unsupported manifest version %d", m.Version)
	}
	if m.Series <= 0 || m.Points <= 0 || m.Batch <= 0 || m.Rows <= 0 {
		return l, fmt.Errorf("invalid dataset dimensions")
	}
	groups := ceilDiv(m.Series, m.Rows)
	err := m.walk(dir, func(f *os.File, items []request, sha string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		part := sha256.New()
		size, err := io.Copy(io.MultiWriter(digest, part), f)
		if err != nil {
			return err
		}
		if sha != "" && fmt.Sprintf("%x", part.Sum(nil)) != sha {
			return fmt.Errorf("shard checksum mismatch: %s", f.Name())
		}
		var end int64
		for _, r := range items {
			group := l.count % groups
			width := minInt(m.Rows, m.Series-group*m.Rows)
			batch := minInt(m.Batch, m.Points-l.count/groups*m.Batch)
			if r.Offset != end || r.Size <= 0 || int64(r.Size) > size-end || r.Group != group || batch <= 0 || r.Samples != width*batch {
				return fmt.Errorf("bad request index at %d", l.count)
			}
			l.active[group%workers] = true
			if r.Size > l.maxSize {
				l.maxSize = r.Size
			}
			end += int64(r.Size)
			samples += int64(r.Samples)
			l.count++
		}
		if end != size {
			return fmt.Errorf("incomplete index for %s", f.Name())
		}
		l.bytes += size
		return nil
	})
	if err != nil {
		return l, err
	}
	if samples <= 0 || samples != m.Samples || samples != int64(m.Series)*int64(m.Points) || l.bytes != m.Bytes {
		return l, fmt.Errorf("manifest totals do not match")
	}
	if fmt.Sprintf("%x", digest.Sum(nil)) != m.SHA256 {
		return l, fmt.Errorf("payload checksum mismatch")
	}
	return l, nil
}
