package dataset

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestBoundedReplayAndStreaming(t *testing.T) {
	// Each request goes into its own shard. Group 0 has two series and
	// group 1 has one. The final time block is shorter than the others.
	p := Plan{Profile: "rollup-v1", Name: "http_requests_total", Series: 3, Points: 8, Rows: 2,
		Batch: 3, Start: 100000, Origin: 100000, Step: 1000, Panel: 2, Labels: 7}
	if err := p.Validate(); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	out, err := newWriter(dir, 1, p)
	if err != nil {
		t.Fatal(err)
	}
	defer out.close()
	var want [][]byte
	if err = generate(p, 3, func(e *encoder) error {
		want = append(want, append([]byte(nil), e.compressed...))
		return out.write(e)
	}); err != nil {
		t.Fatal(err)
	}
	if err = out.finish(time.Now(), 3); err != nil {
		t.Fatal(err)
	}
	var m manifest
	if err = readJSON(filepath.Join(dir, "manifest.json"), &m); err != nil {
		t.Fatal(err)
	}
	if len(m.Shards) != 6 {
		t.Fatalf("expected 6 shards, got %d", len(m.Shards))
	}
	l, err := m.verify(context.Background(), dir, 4)
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	seen := make(map[string][2]int)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.Header.Get("Content-Encoding") != "snappy" || r.Header.Get("X-Prometheus-Remote-Write-Version") != "0.1.0" {
			t.Errorf("unexpected request %s %v", r.Method, r.Header)
		}
		b, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		mu.Lock()
		defer mu.Unlock()
		next := seen[r.URL.Path]
		for group := range next {
			i := group + next[group]*2
			if i < len(want) && bytes.Equal(want[i], b) {
				next[group]++
				seen[r.URL.Path] = next
				if r.URL.Path == "/fail" {
					w.WriteHeader(http.StatusBadRequest)
				} else {
					w.WriteHeader(http.StatusNoContent)
				}
				return
			}
		}
		t.Errorf("unexpected payload or order on %s", r.URL.Path)
	}))
	defer server.Close()
	// The replay budget fits exactly one outstanding request.
	if _, err = replay(dir, server.URL+"/offline", &m, l, 0, int64(l.maxSize), nil); err != nil {
		t.Fatal(err)
	}
	if err = stream(p, 3, 2, []string{server.URL + "/ch", server.URL + "/vm"}, time.Now(), io.Discard); err != nil {
		t.Fatal(err)
	}
	if err = stream(p, 3, 2, []string{server.URL + "/fail", server.URL + "/unused"}, time.Now(), io.Discard); err == nil {
		t.Fatal("ignored write failure")
	}
	mu.Lock()
	defer mu.Unlock()
	for _, path := range []string{"/offline", "/ch", "/vm"} {
		if seen[path] != [2]int{3, 3} {
			t.Errorf("incomplete replay %s %v", path, seen[path])
		}
	}
	if _, ok := seen["/unused"]; ok {
		t.Error("mirrored failed writes")
	}
	if err = os.Truncate(filepath.Join(dir, m.Shards[5].File), 0); err != nil {
		t.Fatal(err)
	}
	if _, err = m.verify(context.Background(), dir, 4); err == nil {
		t.Fatal("truncated last shard was accepted")
	}
}
