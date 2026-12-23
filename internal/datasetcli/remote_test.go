package datasetcli

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"

	"ch-vm-promql-bench/internal/report"
	"github.com/golang/snappy"
)

func TestRemoteWrite(t *testing.T) {
	replay := filepath.Join(t.TempDir(), "replay")
	if out, err := exec.Command("go", "build", "-o", replay, "../../scripts/replay").CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	for _, mode := range []string{"go", "single", "python", "external"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			var mu sync.Mutex
			var bodies [][]byte
			type update struct {
				Engine string
				Reset  bool
				Total  int
			}
			var progress []update
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				switch r.URL.Path {
				case "/write":
					b, err := io.ReadAll(r.Body)
					if err != nil {
						t.Error(err)
					}
					bodies = append(bodies, b)
				case "/ingest":
					var u update
					if err := json.NewDecoder(r.Body).Decode(&u); err != nil {
						t.Error(err)
					}
					progress = append(progress, u)
				default:
					t.Error(r.URL.Path)
				}
				w.WriteHeader(http.StatusNoContent)
			}))
			defer server.Close()
			flags := []string{"--workers", "1", "--url", server.URL + "/write", "--engine", "vm", "--progress-url", server.URL}
			if mode == "external" {
				flags = append(flags, "--replay-bin", replay)
			} else {
				flags = append(flags, "--generator", mode)
			}
			run := func(args ...string) {
				t.Helper()
				if code := RemoteWrite(append(flags, args...)); code != 0 {
					t.Fatal(args, code)
				}
			}
			run("--prepare-dir", dir, "--series", "3", "--samples-per-series", "5", "--series-per-request", "2", "--batch", "2", "--profile", "gauge", "--name", "m", "--t0-ms", "100000")
			run("--verify-dir", dir)
			mu.Lock()
			early := len(bodies) + len(progress)
			mu.Unlock()
			if early != 0 {
				t.Fatal("preparation or verification sent requests")
			}
			run("--replay-dir", dir)
			mu.Lock()
			defer mu.Unlock()
			if len(progress) < 2 || progress[0] != (update{"vm", true, 0}) || progress[len(progress)-1] != (update{"vm", false, 15}) {
				t.Fatal(progress)
			}
			var m struct {
				Requests []struct{ Group, Samples, Offset, Size int }
			}
			if err := report.Read(filepath.Join(dir, "manifest.json"), &m); err != nil {
				t.Fatal(err)
			}
			file, err := os.ReadFile(filepath.Join(dir, "payload.bin"))
			if err != nil {
				t.Fatal(err)
			}
			want := []int{4, 2, 4, 2, 2, 1}
			if len(m.Requests) != len(want) || len(bodies) != len(want) {
				t.Fatal(len(m.Requests), len(bodies))
			}
			for i, r := range m.Requests {
				if r.Group != i%2 || r.Samples != want[i] || !bytes.Equal(file[r.Offset:r.Offset+r.Size], bodies[i]) {
					t.Fatalf("request %d: %+v", i, r)
				}
				raw, err := snappy.Decode(nil, bodies[i])
				if err != nil {
					t.Fatal(err)
				}
				for j := 0; j < 3; j++ {
					label := []byte(fmt.Sprintf("\x0a\x08instance\x12\x03i-%d", j))
					if bytes.Contains(raw, label) != (j/2 == i%2) {
						t.Fatalf("request %d instance %d", i, j)
					}
				}
				if !bytes.Contains(raw, binary.AppendUvarint([]byte{0x10}, uint64(100000+2000*(i/2)))) {
					t.Fatalf("request %d timestamp", i)
				}
			}
		})
	}
	for _, args := range [][]string{{"--prepare-dir", "one", "--verify-dir", "two"}, {"--replay-dir="}, {"--generator", "invalid"}} {
		if RemoteWrite(args) != 2 {
			t.Fatal(args)
		}
	}
}
