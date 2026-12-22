// Prepare and replay deterministic Prometheus Remote Write datasets.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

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
	workers := flag.Int("workers", 4, "parallel encoders or persistent connections")
	rate := flag.Int64("rate", 0, "samples/second, zero for unlimited")
	generate := flag.Bool("prepare", false, "read generation plan from stdin")
	mirror := flag.String("mirror-url", "", "second destination for streaming generation")
	writers := flag.Int("writers", 6, "ordered streaming lanes")
	verify := flag.Bool("verify", false, "validate all files without sending data")
	shardMiB := flag.Int64("shard-mib", 256, "target compressed shard size")
	queueMiB := flag.Int64("queue-mib", 256, "maximum buffered replay payload in MiB")
	buffers := flag.Int64("buffers-mib", 512, "generator buffer budget in MiB")
	flag.Parse()
	if (*dir == "" && !*generate) || *writers < 1 || *writers > 1024 || *workers < 1 || *workers > 1024 || *rate < 0 || *shardMiB < 1 || *queueMiB < 1 || *buffers < 1 ||
		*shardMiB > 1<<30 || *queueMiB > 1<<30 || *buffers > 1024 || (*verify && *generate) {
		log.Fatal("invalid dataset arguments")
	}
	runtime.GOMAXPROCS(*workers)
	if *generate {
		var targets []string
		if *url != "" || *mirror != "" {
			if *url == "" || *mirror == "" || *dir != "" {
				log.Fatal("use both streaming endpoints without -dir")
			}
			targets = []string{*url, *mirror}
		} else if *dir == "" {
			log.Fatal("missing -dir")
		}
		if err := prepare(*dir, *workers, *shardMiB<<20, *buffers<<20, targets, *writers); err != nil {
			log.Fatal(err)
		}
		return
	}
	var m manifest
	if err := readJSON(filepath.Join(*dir, "manifest.json"), &m); err != nil {
		log.Fatal(err)
	}
	l, err := m.verify(*dir, *workers)
	if err != nil {
		log.Fatal(err)
	}
	if int64(l.maxSize) > (*queueMiB << 20) {
		log.Fatal("request exceeds replay queue budget")
	}
	if *verify {
		return
	}
	if *url == "" {
		log.Fatal("missing -url")
	}
	if err := replay(*dir, *url, &m, l, *rate, *queueMiB<<20); err != nil {
		log.Fatal(err)
	}
}

type packet struct {
	data           []byte
	samples, index int
}

func newClient() *http.Client {
	return &http.Client{
		Transport:     &http.Transport{MaxConnsPerHost: 1},
		Timeout:       180 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

func send(client *http.Client, url string, data []byte) error {
	req, err := http.NewRequest("POST", url, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("Content-Encoding", "snappy")
	req.Header.Set("X-Prometheus-Remote-Write-Version", "0.1.0")
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	body, err := io.ReadAll(io.LimitReader(res.Body, 4096))
	if err != nil {
		return err
	}
	if res.StatusCode/100 != 2 {
		return fmt.Errorf("%s %s", res.Status, body)
	}
	return nil
}

func replay(dir, url string, m *manifest, l layout, rate, budget int64) error {
	var sent, scheduled, failed atomic.Int64
	lat := make([]float64, l.count)
	lanes := make([]chan packet, len(l.active))
	slots := minInt(l.count, minInt(2*len(lanes), int(budget/int64(l.maxSize))))
	free := make(chan []byte, slots)
	for i := 0; i < slots; i++ {
		free <- make([]byte, l.maxSize)
	}
	var wg sync.WaitGroup
	active := 0
	var start time.Time
	for i, enabled := range l.active {
		if !enabled {
			continue
		}
		active++
		lanes[i] = make(chan packet, 1)
		wg.Add(1)
		go func(ch <-chan packet) {
			defer wg.Done()
			client := newClient()
			defer client.CloseIdleConnections()
			for p := range ch {
				if failed.Load() == 0 {
					if rate > 0 {
						prior := scheduled.Add(int64(p.samples)) - int64(p.samples)
						time.Sleep(time.Until(start.Add(time.Duration(float64(prior) * 1e9 / float64(rate)))))
					}
					before := time.Now()
					err := send(client, url, p.data)
					if err != nil {
						failed.Add(1)
						log.Printf("request %d: %v", p.index, err)
					} else {
						lat[p.index] = time.Since(before).Seconds() * 1000
						sent.Add(int64(p.samples))
					}
				}
				free <- p.data[:cap(p.data)]
			}
		}(lanes[i])
	}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	c := cpu()
	start = time.Now()
	done := make(chan error, 1)
	go func() {
		index := 0
		err := m.walk(dir, func(f *os.File, items []request, _ string) error {
			for _, r := range items {
				if failed.Load() != 0 {
					return fmt.Errorf("remote write failed")
				}
				buf := <-free
				if r.Size < 1 || r.Size > len(buf) || index >= l.count || r.Group != index%ceilDiv(m.Series, m.Rows) {
					return fmt.Errorf("request index changed during replay")
				}
				if _, err := io.ReadFull(f, buf[:r.Size]); err != nil {
					return err
				}
				lanes[r.Group%len(lanes)] <- packet{buf[:r.Size], r.Samples, index}
				index++
			}
			return nil
		})
		for _, ch := range lanes {
			if ch != nil {
				close(ch)
			}
		}
		wg.Wait()
		done <- err
	}()
	var err error
loop:
	for {
		select {
		case <-ticker.C:
			fmt.Println(sent.Load())
		case err = <-done:
			break loop
		}
	}
	finish := time.Now()
	secs := finish.Sub(start).Seconds()
	cost := cpu() - c
	if err != nil || sent.Load() != m.Samples || failed.Load() > 0 {
		return fmt.Errorf("accepted=%d failed=%d retries=0 error=%v", sent.Load(), failed.Load(), err)
	}
	sort.Float64s(lat)
	quantile := func(q float64) float64 { return lat[int(math.Ceil(q*float64(len(lat))))-1] }
	return json.NewEncoder(os.Stdout).Encode(map[string]any{
		"seconds": secs, "samples": m.Samples, "requests": len(lat), "connections": active,
		"samples_per_second": float64(m.Samples) / secs, "wire_payload_bytes": l.bytes, "payload_bytes_per_second": float64(l.bytes) / secs,
		"client_cpu_seconds": cost, "ack_us": finish.UnixMicro(), "start_us": start.UnixMicro(), "queue_bytes": slots * l.maxSize,
		"p50_ms": quantile(.5), "p95_ms": quantile(.95), "p99_ms": quantile(.99), "failed": 0, "retries": 0,
	})
}
