package main

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/golang/snappy"
)

// Plan is shared by the function benchmark, historical rollups and live tails.
// All timestamps (including the counter origin used for backfills) are in ms.
type Plan struct {
	Profile  string `json:"profile"`
	Name     string `json:"name"`
	Series   int    `json:"series"`
	Points   int    `json:"samples_per_series"`
	Rows     int    `json:"series_per_request"`
	Batch    int    `json:"samples_per_series_per_request"`
	Start    int64  `json:"t0_ms"`
	Step     int64  `json:"step_ms"`
	Labels   int    `json:"labels"`
	Panel    int    `json:"panel_series,omitempty"`
	Origin   int64  `json:"origin_ms,omitempty"`
	Gauges   int    `json:"gauge_series"`
	Counters int    `json:"counter_series"`
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func ceilDiv(n, d int) int { return 1 + (n-1)/d }

func (p *Plan) validate() error {
	if p.Series < 1 || p.Points < 1 || p.Rows < 1 || p.Batch < 1 || p.Step < 1 || p.Name == "" ||
		p.Labels < 3 || p.Labels > 1003 || len(p.Name) > 1024 || p.Series > math.MaxInt/p.Points {
		return fmt.Errorf("invalid dataset dimensions")
	}
	if p.Points-1 > math.MaxInt64/int(p.Step) || p.Start > math.MaxInt64-int64(p.Points-1)*p.Step-180000 {
		return fmt.Errorf("timestamps overflow milliseconds")
	}
	p.Gauges, p.Counters = 0, 0
	switch p.Profile {
	case "mixed-v1":
		if p.Series < 2 {
			return fmt.Errorf("mixed-v1 needs at least two series")
		}
		p.Counters = p.Series / 2
		p.Gauges = p.Series - p.Counters
	case "gauge":
		p.Gauges = p.Series
	case "counter":
		p.Counters = p.Series
	case "rollup-v1":
		if p.Panel < 1 || (p.Start-p.Origin)%p.Step != 0 {
			return fmt.Errorf("invalid rollup panel or counter origin")
		}
	default:
		return fmt.Errorf("unknown profile %q", p.Profile)
	}
	return nil
}

// A Protobuf WriteRequest contains length-delimited TimeSeries. Match the
// original sorted label order and field encodings, including partial batches.
func field(dst []byte, tag byte, data string) []byte {
	dst = binary.AppendUvarint(append(dst, tag), uint64(len(data)))
	return append(dst, data...)
}

func label(dst []byte, name, value string) []byte {
	var buf [128]byte
	b := field(buf[:0], 10, name)
	b = field(b, 18, value)
	dst = binary.AppendUvarint(append(dst, 10), uint64(len(b)))
	return append(dst, b...)
}

func yes(ok bool) string {
	if ok {
		return "yes"
	}
	return "no"
}

func (p Plan) labels(dst []byte, i int, counter bool) []byte {
	name := p.Name
	if counter {
		name = "bench_counter_total"
	}
	dst = label(dst, "__name__", name)
	if p.Profile == "rollup-v1" {
		dst = label(dst, "fleet", yes(i < 100000))
		dst = label(dst, "instance", strconv.Itoa(i))
		dst = label(dst, "job", strconv.Itoa(i%100))
		dst = label(dst, "long_grid", yes(i < 1000))
		dst = label(dst, "panel", yes(i < p.Panel))
		return label(dst, "window", yes(i < 10000))
	}
	dst = label(dst, "instance", "i-"+strconv.Itoa(i))
	dst = label(dst, "job", "bench")
	for j := 0; j < p.Labels-3; j++ {
		dst = label(dst, fmt.Sprintf("label_%03d", j), "v-"+strconv.Itoa((i+j)%32))
	}
	return dst
}

type encoder struct {
	raw, compressed, header    []byte
	wave                       []float64
	samples, group             int
	generateTime, compressTime time.Duration
}

func (e *encoder) encode(p Plan, sequence int) {
	start := time.Now()
	groups := ceilDiv(p.Series, p.Rows)
	e.group = sequence % groups
	base := e.group * p.Rows
	first := sequence / groups * p.Batch
	n := minInt(p.Batch, p.Points-first)
	width := minInt(p.Rows, p.Series-base)
	e.samples = n * width
	if base < p.Gauges {
		if cap(e.wave) < n {
			e.wave = make([]float64, n)
		}
		gaugeGrid(e.wave[:n], first)
	}
	raw := e.raw[:0]
	if cap(raw) < e.samples*19 {
		raw = make([]byte, 0, e.samples*19+width*(128+25*p.Labels))
	}
	rollup := p.Profile == "rollup-v1"
	offset := (p.Start - p.Origin) / p.Step
	for s := base; s < base+width; s++ {
		counter := !rollup && s >= p.Gauges
		i := s
		if counter {
			i -= p.Gauges
		}
		e.header = p.labels(e.header[:0], i, counter)
		stamp := p.Start + int64(first)*p.Step
		slope := 90 + 15*(i%7)
		if p.Name == "http_errors_total" {
			slope = 1 + i%3
		}
		if rollup && p.Name == "rc_sparse" {
			stamp += int64(i%4) * 60000
		}

		// Prefix the series without copying its sample buffer.
		size := len(e.header) + sampleBytes(stamp, p.Step, n)
		raw = binary.AppendUvarint(append(raw, 10), uint64(size))
		raw = append(raw, e.header...)
		for k := 0; k < n; k++ {
			j := first + k
			var value float64
			switch {
			case counter:
				age := j % 10007
				value = float64((age + 17*(age/37)) * (i + 1))
			case !rollup:
				value = e.wave[k] + float64(i)
			case p.Name == "cpu_usage":
				value = float64((j*37 + i*43) % 1009)
			case p.Name == "rc_sparse":
				value = float64((j + i) % 101)
			default:
				value = float64((1000000 + offset + int64(j)) * int64(slope))
			}
			raw = append(raw, 18, 0, 9)
			lengthAt := len(raw) - 2
			raw = binary.LittleEndian.AppendUint64(raw, math.Float64bits(value))
			raw = binary.AppendUvarint(append(raw, 16), uint64(stamp))
			raw[lengthAt] = byte(len(raw) - lengthAt - 1)
			stamp += p.Step
		}
	}
	e.raw = raw
	e.generateTime = time.Since(start)
	start = time.Now()
	e.compressed = snappy.Encode(e.compressed[:cap(e.compressed)], raw)
	e.compressTime = time.Since(start)
}

func sampleBytes(stamp, step int64, n int) int {
	var tmp [10]byte
	first := binary.PutUvarint(tmp[:], uint64(stamp))
	last := binary.PutUvarint(tmp[:], uint64(stamp+int64(n-1)*step))
	if first == last {
		return (12 + first) * n
	}
	size := 0
	for k := 0; k < n; k++ {
		size += 12 + binary.PutUvarint(tmp[:], uint64(stamp))
		stamp += step
	}
	return size
}

func prepare(dir string, workers int, shardBytes, budget int64, targets []string, writers int) error {
	start := time.Now()
	var p Plan
	dec := json.NewDecoder(os.Stdin)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&p); err != nil {
		return err
	}
	if err := p.validate(); err != nil {
		return err
	}
	n := ceilDiv(p.Points, p.Batch) * ceilDiv(p.Series, p.Rows)
	// Limit concurrent raw and compressed buffers even for wide legacy requests.
	rows, batch := int64(minInt(p.Rows, p.Series)), int64(minInt(p.Batch, p.Points))
	perRow := int64(256 + len(p.Name) + p.Labels*40)
	if batch > budget/22 || rows > budget/(22*batch+perRow) {
		return fmt.Errorf("one request exceeds buffer budget, reduce series or samples per request")
	}
	bound := rows * (22*batch + perRow)
	perWorker := bound + int64(snappy.MaxEncodedLen(int(bound))) + batch*8
	if len(targets) > 0 {
		writers = minInt(writers, ceilDiv(p.Series, p.Rows))
		budget -= int64(writers) * int64(snappy.MaxEncodedLen(int(bound)))
	}
	if budget < perWorker {
		return fmt.Errorf("increase buffer budget or reduce request dimensions")
	}
	workers = minInt(minInt(workers, n), int(budget/perWorker))
	if len(targets) > 0 {
		return stream(p, workers, writers, targets, start)
	}
	out, err := newWriter(dir, shardBytes, p)
	if err != nil {
		return err
	}
	defer out.close()
	if err := generate(p, workers, out.write); err != nil {
		return err
	}
	return out.finish(start, workers)
}

func generate(p Plan, workers int, consume func(*encoder) error) error {
	n := ceilDiv(p.Points, p.Batch) * ceilDiv(p.Series, p.Rows)
	// A worker owns a reusable pair of buffers. Only the ordered writer releases
	// them. The schedule therefore cannot change request order or the digest.
	type slot struct {
		ready    chan *encoder
		released chan struct{}
	}
	slots := make([]slot, workers)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	defer func() { close(stop); wg.Wait() }()
	for w := range slots {
		slots[w] = slot{make(chan *encoder), make(chan struct{})}
		wg.Add(1)
		go func(w int, s slot) {
			defer wg.Done()
			var e encoder
			for seq := w; seq < n; seq += workers {
				e.encode(p, seq)
				select {
				case s.ready <- &e:
				case <-stop:
					return
				}
				select {
				case <-s.released:
				case <-stop:
					return
				}
			}
		}(w, slots[w])
	}
	for seq := 0; seq < n; seq++ {
		s := slots[seq%workers]
		e := <-s.ready
		if err := consume(e); err != nil {
			return err
		}
		s.released <- struct{}{}
	}
	return nil
}
