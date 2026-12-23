package dataset

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/golang/snappy"
)

// Hash the length-prefixed uncompressed Protobuf messages to check request
// boundaries independently of compressor versions and shard placement.
func messageHash(t *testing.T, dir string) string {
	t.Helper()
	var m manifest
	if err := readJSON(filepath.Join(dir, "manifest.json"), &m); err != nil {
		t.Fatal(err)
	}
	h := sha256.New()
	err := m.walk(dir, func(f *os.File, items []request, _ string) error {
		for _, item := range items {
			b := make([]byte, item.Size)
			if _, err := io.ReadFull(f, b); err != nil {
				return err
			}
			raw, err := snappy.Decode(nil, b)
			if err != nil {
				return err
			}
			h.Write(binary.LittleEndian.AppendUint64(nil, uint64(len(raw))))
			h.Write(raw)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}

func TestLegacyWireFormat(t *testing.T) {
	// Golden messages include timestamp varint changes, partial batches, bursts
	// at 37 scrapes and the counter reset at 10007.
	for profile, want := range map[string]string{
		"gauge":    "ebfdafb62d6c84e75bdd10ab9ca7b66cdace3e30f005022d5770a4dc6135a0b1",
		"mixed-v1": "76c135604cf7aae6b5b9051416c2c09de01f95c9b2af6ea4d4a053e2fc1f78cf",
		"counter":  "8af6393cf5f5e13100c9a468a1f8541680d5b111d0b969708e2b103a76673ac7",
	} {
		p := Plan{Profile: profile, Series: 5, Points: 10013, Rows: 3, Batch: 2000, Start: 100, Step: 1000, Name: "test_metric", Labels: 6}
		single, sharded := t.TempDir(), t.TempDir()
		if err := PrepareSingleFile(single, p); err != nil {
			t.Fatal(err)
		}
		if err := Prepare(sharded, p, 3, 65536, GeneratorBudget); err != nil {
			t.Fatal(err)
		}
		for _, d := range []string{single, sharded} {
			if _, err := Open(d, 2, ReplayBudget); err != nil {
				t.Fatal(err)
			}
			if got := messageHash(t, d); got != want {
				t.Fatal(profile, got)
			}
		}
	}
}

func TestRollupWireSamples(t *testing.T) {
	field := func(tag byte, data []byte) []byte {
		return append(binary.AppendUvarint([]byte{tag}, uint64(len(data))), data...)
	}
	for _, metric := range []string{"http_requests_total", "http_errors_total", "cpu_usage", "rc_sparse", "live_counter_total"} {
		p := Plan{Profile: "rollup-v1", Name: metric, Series: 5, Points: 7, Rows: 3, Batch: 4, Start: 1000000, Step: 15000, Panel: 2, Origin: 1030000, Labels: 7}
		if err := p.Validate(); err != nil {
			t.Fatal(err)
		}
		var e encoder
		for seq := 0; seq < 4; seq++ {
			e.encode(p, seq)
			first, base := seq/2*4, seq%2*3
			var want []byte
			for i := base; i < base+3 && i < 5; i++ {
				panel := "no"
				if i < 2 {
					panel = "yes"
				}
				var series []byte
				for _, pair := range [][2]string{{"__name__", metric}, {"fleet", "yes"}, {"instance", strconv.Itoa(i)}, {"job", strconv.Itoa(i % 100)}, {"long_grid", "yes"}, {"panel", panel}, {"window", "yes"}} {
					tag := append(field(10, []byte(pair[0])), field(18, []byte(pair[1]))...)
					series = append(series, field(10, tag)...)
				}
				for j := first; j < first+4 && j < 7; j++ {
					stamp := 1000000 + 15000*j
					value := (1000000 - 2 + j) * (90 + 15*(i%7))
					switch metric {
					case "cpu_usage":
						value = (37*j + 43*i) % 1009
					case "rc_sparse":
						value = (i + j) % 101
						stamp += i % 4 * 60000
					case "http_errors_total":
						value = (1000000 - 2 + j) * (1 + i%3)
					}
					sample := binary.LittleEndian.AppendUint64([]byte{9}, math.Float64bits(float64(value)))
					sample = binary.AppendUvarint(append(sample, 16), uint64(stamp))
					series = append(series, field(18, sample)...)
				}
				want = append(want, field(10, series)...)
			}
			got, err := snappy.Decode(nil, e.compressed)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatal(metric, seq, err)
			}
		}
	}
}

func TestShardDeterminismAndPreflight(t *testing.T) {
	p := Plan{Series: 101, Points: 3000, Rows: 32, Batch: 1000, Start: 1704067200000, Step: 15000, Name: "m", Labels: 5, Profile: "mixed-v1"}
	one, many := t.TempDir(), t.TempDir()
	if err := Prepare(one, p, 1, 256<<20, GeneratorBudget); err != nil {
		t.Fatal(err)
	}
	if err := Prepare(many, p, 4, 1<<20, GeneratorBudget); err != nil {
		t.Fatal(err)
	}
	a, err := Open(one, 1, ReplayBudget)
	if err != nil {
		t.Fatal(err)
	}
	b, err := Open(many, 4, ReplayBudget)
	if err != nil {
		t.Fatal(err)
	}
	if a.m.SHA256 != b.m.SHA256 || len(b.m.Shards) < 2 || messageHash(t, one) != messageHash(t, many) {
		t.Fatal("different request streams")
	}
	last := b.m.Shards[len(b.m.Shards)-1]
	index := filepath.Join(many, last.Index)
	var items []request
	if err = readJSON(index, &items); err != nil {
		t.Fatal(err)
	}
	original, err := os.ReadFile(index)
	if err != nil {
		t.Fatal(err)
	}
	items[len(items)-1].Group++
	data, err := json.Marshal(items)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(index, data, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err = Open(many, 1, ReplayBudget); err == nil || !strings.Contains(err.Error(), "bad request index") {
		t.Fatal(err)
	}
	if err = os.WriteFile(index, original, 0644); err != nil {
		t.Fatal(err)
	}
	if err = os.Truncate(filepath.Join(many, last.File), 1); err != nil {
		t.Fatal(err)
	}
	if _, err = Open(many, 1, ReplayBudget); err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
		t.Fatal(err)
	}
}
