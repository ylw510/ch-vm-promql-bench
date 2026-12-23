// Package report handles benchmark artifacts shared by the runner and the exporter.
package report

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type Row = map[string]any

func Root() string {
	if root := os.Getenv("BENCH_ROOT"); root != "" {
		return root
	}
	dir, err := os.Getwd()
	if err != nil {
		panic(err)
	}
	return dir
}

func Env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func Read(path string, v any) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if err = json.Unmarshal(b, v); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	return nil
}

func Atomic(path string, write func(io.Writer) error) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".staging-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	err = write(f)
	if err == nil {
		err = f.Chmod(0644)
	}
	if e := f.Close(); err == nil {
		err = e
	}
	if err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

func Save(path string, v any) error {
	return Atomic(path, func(w io.Writer) error {
		e := json.NewEncoder(w)
		e.SetIndent("", "  ")
		e.SetEscapeHTML(false)
		return e.Encode(v)
	})
}

func Append(path string, rows ...Row) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(f)
	for _, r := range rows {
		if err = enc.Encode(r); err != nil {
			f.Close()
			return err
		}
	}
	return f.Close()
}

func Each(path string, fn func(Row) error) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	dec := json.NewDecoder(f)
	dec.UseNumber()
	for {
		var r Row
		err = dec.Decode(&r)
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		if err = fn(r); err != nil {
			return err
		}
	}
}

// Table emits ClickHouse JSONCompactEachRowWithNamesAndTypes.
type Table struct{ Names, Types []string }

func Schema(text, nums string) Table {
	t := Table{}
	for i, fields := range []string{text, nums} {
		for _, name := range strings.Fields(fields) {
			t.Names = append(t.Names, name)
			t.Types = append(t.Types, []string{"String", "Nullable(Float64)"}[i])
		}
	}
	return t
}

func (t Table) Write(path string, body func(*json.Encoder) error) error {
	return Atomic(path, func(w io.Writer) error {
		e := json.NewEncoder(w)
		if err := e.Encode(t.Names); err != nil {
			return err
		}
		if err := e.Encode(t.Types); err != nil {
			return err
		}
		if body == nil {
			return nil
		}
		return body(e)
	})
}

// Exporter updates are best effort. Local phase and result files remain authoritative.
func Post(base, path string, payload Row) {
	if base == "" {
		return
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return
	}
	client := http.Client{Timeout: 2 * time.Second}
	if path == "/ingest" {
		client.Timeout = 500 * time.Millisecond
	}
	res, err := client.Post(strings.TrimRight(base, "/")+path, "application/json", bytes.NewReader(data))
	if err == nil {
		io.Copy(io.Discard, res.Body)
		res.Body.Close()
	}
}
