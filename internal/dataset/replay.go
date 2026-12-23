// Prepare and replay deterministic Prometheus Remote Write datasets.
package dataset

import (
	"bytes"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

func cpu() (float64, error) {
	var r syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &r); err != nil {
		return 0, err
	}
	return float64(r.Utime.Nano()+r.Stime.Nano()) / 1e9, nil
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

func replay(dir, url string, m *manifest, l layout, rate, budget int64, progress func(int64)) (*Stats, error) {
	var sent, scheduled, failed atomic.Int64
	lat := make([]float64, l.count)
	lanes := make([]chan packet, len(l.active))
	slots := minInt(l.count, minInt(2*len(lanes), int(budget/int64(l.maxSize))))
	free := make(chan []byte, slots)
	for i := 0; i < slots; i++ {
		free <- make([]byte, l.maxSize)
	}
	c, err := cpu()
	if err != nil {
		return nil, err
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
loop:
	for {
		select {
		case <-ticker.C:
			if progress != nil {
				progress(sent.Load())
			}
		case err = <-done:
			break loop
		}
	}
	finish := time.Now()
	secs := finish.Sub(start).Seconds()
	finishCPU, cpuErr := cpu()
	if cpuErr != nil {
		return nil, cpuErr
	}
	cost := finishCPU - c
	if err != nil || sent.Load() != m.Samples || failed.Load() > 0 {
		return nil, fmt.Errorf("accepted=%d failed=%d retries=0 error=%v", sent.Load(), failed.Load(), err)
	}
	sort.Float64s(lat)
	quantile := func(q float64) float64 { return lat[int(math.Ceil(q*float64(len(lat))))-1] }
	return &Stats{
		Seconds: secs, Samples: m.Samples, Requests: len(lat), Connections: active,
		SamplesPerSecond: float64(m.Samples) / secs, PayloadBytes: l.bytes, BytesPerSecond: float64(l.bytes) / secs,
		CPUSeconds: cost, AckUS: finish.UnixMicro(), StartUS: start.UnixMicro(), QueueBytes: slots * l.maxSize,
		P50: quantile(.5), P95: quantile(.95), P99: quantile(.99),
	}, nil
}
