package dataset

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"time"
)

// Stream is for loading query fixtures only. A lane returns its buffer after
// both stores have acknowledged the request. No writes are retried.
func stream(p Plan, workers, writers int, urls []string, start time.Time, output io.Writer) error {
	type result struct {
		buf []byte
		err error
	}
	type lane struct {
		requests chan []byte
		results  chan result
	}
	lanes := make([]lane, writers)
	for i := range lanes {
		lanes[i] = lane{make(chan []byte), make(chan result, 1)}
		lanes[i].results <- result{}
		go func(l lane) {
			defer close(l.results)
			client := newClient()
			defer client.CloseIdleConnections()
			for data := range l.requests {
				var err error
				for _, url := range urls {
					if err = send(client, url, data); err != nil {
						break
					}
				}
				l.results <- result{data, err}
			}
		}(lanes[i])
	}
	digest := sha256.New()
	m := manifest{Metadata: Metadata{Plan: p, Version: 2, Workers: workers}}
	err := generate(p, workers, func(e *encoder) error {
		l := lanes[e.group%writers]
		prev := <-l.results
		if prev.err != nil {
			return prev.err
		}
		digest.Write(e.compressed)
		m.Bytes += int64(len(e.compressed))
		m.Samples += int64(e.samples)
		m.Generation += e.generateTime.Seconds()
		m.Compression += e.compressTime.Seconds()
		l.requests <- e.compressed
		e.compressed = prev.buf
		return nil
	})
	for _, l := range lanes {
		close(l.requests)
		for r := range l.results {
			if err == nil {
				err = r.err
			}
		}
	}
	if err != nil {
		return err
	}
	m.SHA256 = fmt.Sprintf("%x", digest.Sum(nil))
	return json.NewEncoder(output).Encode(struct {
		manifest
		Load float64 `json:"load_seconds"`
	}{m, time.Since(start).Seconds()})
}
