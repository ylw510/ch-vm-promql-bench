// Replay the precompressed request stream once. Each series belongs to one worker.
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type manifest struct {
	SHA256   string
	Samples  int64
	Requests []struct{ Offset, Size, Samples, Group int }
}

func cpu() float64 {
	var r syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &r); err != nil {
		log.Fatal(err)
	}
	return float64(r.Utime.Nano()+r.Stime.Nano()) / 1e9
}
func main() {
	dir := flag.String("dir", "", "prepared dataset")
	url := flag.String("url", "", "remote write endpoint")
	workers := flag.Int("workers", 4, "maximum persistent connections")
	rate := flag.Int64("rate", 0, "samples/second, zero for unlimited")
	flag.Parse()
	if *workers < 1 || *rate < 0 {
		log.Fatal("invalid workers/rate")
	}
	raw, err := os.ReadFile(filepath.Join(*dir, "manifest.json"))
	if err != nil {
		log.Fatal(err)
	}
	var m manifest
	if err = json.Unmarshal(raw, &m); err != nil {
		log.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(*dir, "payload.bin"))
	if err != nil {
		log.Fatal(err)
	}
	if fmt.Sprintf("%x", sha256.Sum256(data)) != m.SHA256 {
		log.Fatal("payload checksum mismatch")
	}
	lanes := make([][]int, *workers)
	end := 0
	var total int64
	for i, r := range m.Requests {
		if r.Offset != end || r.Size <= 0 || r.Size > len(data)-end || r.Group < 0 || r.Samples <= 0 {
			log.Fatal("bad request manifest")
		}
		end += r.Size
		total += int64(r.Samples)
		lane := r.Group % *workers
		lanes[lane] = append(lanes[lane], i)
	}
	if total <= 0 || total != m.Samples || end != len(data) {
		log.Fatal("manifest totals do not match")
	}
	var sent, scheduled, failed atomic.Int64
	lat := make([]float64, len(m.Requests))
	var wg sync.WaitGroup
	ready := make(chan struct{})
	var start time.Time
	active := 0
	for _, lane := range lanes {
		if len(lane) == 0 {
			continue
		}
		active++
		wg.Add(1)
		go func(indices []int) {
			defer wg.Done()
			transport := &http.Transport{MaxConnsPerHost: 1, MaxIdleConnsPerHost: 1}
			defer transport.CloseIdleConnections()
			client := &http.Client{Transport: transport, Timeout: 180 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
			<-ready
			for _, i := range indices {
				if failed.Load() > 0 {
					return
				}
				r := m.Requests[i]
				if *rate > 0 {
					prior := scheduled.Add(int64(r.Samples)) - int64(r.Samples)
					time.Sleep(time.Until(start.Add(time.Duration(float64(prior) * 1e9 / float64(*rate)))))
				}
				req, err := http.NewRequest("POST", *url, bytes.NewReader(data[r.Offset:r.Offset+r.Size]))
				if err != nil {
					log.Fatal(err)
				}
				req.Header.Set("Content-Type", "application/x-protobuf")
				req.Header.Set("Content-Encoding", "snappy")
				req.Header.Set("X-Prometheus-Remote-Write-Version", "0.1.0")
				before := time.Now()
				res, err := client.Do(req)
				if err == nil {
					var body []byte
					body, err = io.ReadAll(io.LimitReader(res.Body, 4096))
					res.Body.Close()
					if res.StatusCode/100 != 2 {
						err = fmt.Errorf("%s %s", res.Status, body)
					}
				}
				if err != nil {
					failed.Add(1)
					log.Printf("request %d: %v", i, err)
					return
				}
				lat[i] = time.Since(before).Seconds() * 1000
				sent.Add(int64(r.Samples))
			}
		}(lane)
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	t := time.NewTicker(time.Second)
	defer t.Stop()
	c := cpu()
	start = time.Now()
	close(ready)
loop:
	for {
		select {
		case <-done:
			break loop
		case <-t.C:
			fmt.Println(sent.Load())
		}
	}
	finish := time.Now()
	secs := finish.Sub(start).Seconds()
	cost := cpu() - c
	if sent.Load() != total || failed.Load() > 0 {
		log.Fatalf("accepted=%d failed=%d retries=0", sent.Load(), failed.Load())
	}
	sort.Float64s(lat)
	quantile := func(q float64) float64 { return lat[int(math.Ceil(q*float64(len(lat))))-1] }
	if err = json.NewEncoder(os.Stdout).Encode(map[string]any{
		"seconds": secs, "samples": total, "requests": len(lat), "connections": active,
		"samples_per_second": float64(total) / secs, "wire_payload_bytes": len(data), "payload_bytes_per_second": float64(len(data)) / secs,
		"client_cpu_seconds": cost, "ack_us": finish.UnixMicro(), "start_us": start.UnixMicro(),
		"p50_ms": quantile(.5), "p95_ms": quantile(.95), "p99_ms": quantile(.99), "failed": 0, "retries": 0,
	}); err != nil {
		log.Fatal(err)
	}
}
