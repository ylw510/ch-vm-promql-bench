// Package dataset generates and replays deterministic Remote Write request files.
package dataset

import (
	"context"
	"fmt"
	"path/filepath"
)

const (
	GeneratorBudget = 512 << 20
	ReplayBudget    = 256 << 20
	ResetPeriod     = 10007
)

// Counter is shared by the wire encoder and Prometheus reference export.
func Counter(index, series int) float64 {
	age := index % ResetPeriod
	return float64((age + 17*(age/37)) * (series + 1))
}

// Gauges fills a batch with values before the per-series offset.
func Gauges(dst []float64, first int) {
	if len(dst) > 0 {
		gaugeGrid(dst, first)
	}
}

// Dataset retains only the manifest and lane layout between replays.
type Dataset struct {
	dir    string
	m      manifest
	layout layout
	budget int64
}

// Open validates every shard, request index and checksum before any write.
func Open(dir string, workers int, budget int64) (*Dataset, error) {
	return OpenContext(context.Background(), dir, workers, budget)
}

// OpenContext checks for interruption between shards.
func OpenContext(ctx context.Context, dir string, workers int, budget int64) (*Dataset, error) {
	if dir == "" || workers < 1 || workers > 1024 || budget <= 0 {
		return nil, fmt.Errorf("invalid replay configuration")
	}
	d := &Dataset{dir: dir, budget: budget}
	if err := readJSON(filepath.Join(dir, "manifest.json"), &d.m); err != nil {
		return nil, err
	}
	l, err := d.m.verify(ctx, dir, workers)
	if err != nil {
		return nil, err
	}
	if int64(l.maxSize) > budget {
		return nil, fmt.Errorf("request exceeds replay queue budget")
	}
	d.layout = l
	return d, nil
}

func (d *Dataset) Plan() Plan { return d.m.Plan }

// Metadata omits potentially large request and shard indexes in benchmark reports.
func (d *Dataset) Metadata() Metadata { return d.m.Metadata }

// Stats includes timing through the final acknowledgement, before visibility probes.
type Stats struct {
	Seconds          float64 `json:"seconds"`
	Samples          int64   `json:"samples"`
	Requests         int     `json:"requests"`
	Connections      int     `json:"connections"`
	SamplesPerSecond float64 `json:"samples_per_second"`
	PayloadBytes     int64   `json:"wire_payload_bytes"`
	BytesPerSecond   float64 `json:"payload_bytes_per_second"`
	CPUSeconds       float64 `json:"client_cpu_seconds"`
	AckUS            int64   `json:"ack_us"`
	StartUS          int64   `json:"start_us"`
	QueueBytes       int     `json:"queue_bytes"`
	P50              float64 `json:"p50_ms"`
	P95              float64 `json:"p95_ms"`
	P99              float64 `json:"p99_ms"`
	Failed           int     `json:"failed"`
	Retries          int     `json:"retries"`
}

// Replay reports acknowledged samples periodically. Files must remain immutable after Open.
func (d *Dataset) Replay(url string, rate int64, progress func(int64)) (*Stats, error) {
	if rate < 0 || url == "" {
		return nil, fmt.Errorf("invalid replay URL or rate")
	}
	return replay(d.dir, url, &d.m, d.layout, rate, d.budget, progress)
}
