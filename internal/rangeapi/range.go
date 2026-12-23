package rangeapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptrace"
	"strconv"
	"time"
)

type Point struct {
	Stamp int
	Value float64
}

// Parse pairs directly, avoiding an interface slice allocation for every sample.
func (p *Point) UnmarshalJSON(b []byte) error {
	if len(b) < 5 || b[0] != '[' || b[len(b)-1] != ']' {
		return fmt.Errorf("invalid sample %q", b)
	}
	a, v, ok := bytes.Cut(b[1:len(b)-1], []byte(","))
	if !ok {
		return fmt.Errorf("missing sample value")
	}
	t, err := strconv.ParseFloat(string(bytes.TrimSpace(a)), 64)
	if err != nil || t != float64(int(t)) {
		return fmt.Errorf("invalid timestamp %s", a)
	}
	p.Stamp = int(t)
	v = bytes.TrimSpace(v)
	if bytes.Equal(v, []byte("null")) {
		p.Value = math.NaN()
		return nil
	}
	if len(v) >= 2 && v[0] == '"' && v[len(v)-1] == '"' {
		v = v[1 : len(v)-1]
	}
	p.Value, err = strconv.ParseFloat(string(v), 64)
	return err
}

type Series struct {
	Metric map[string]string `json:"metric"`
	Values []Point           `json:"values"`
}

func (s Series) Key() string {
	// JSON provides unambiguous, sorted string keys even with punctuation in labels.
	b, _ := json.Marshal(s.Metric)
	return string(b)
}

type Reply struct {
	Start, Stop time.Time
	Data        []byte
}

func (r Reply) Millis() float64 { return r.Stop.Sub(r.Start).Seconds() * 1000 }

func Fetch(client *http.Client, req *http.Request) (Reply, error) {
	var r Reply
	// The transport can retry an idempotent GET on a broken pooled connection.
	// A benchmark trial must contain at most one request.
	ctx, cancel := context.WithCancel(req.Context())
	defer cancel()
	attempted := false
	req = req.WithContext(httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GetConn: func(string) {
			if attempted {
				cancel()
			}
			attempted = true
		},
	}))
	// Keep response decoding and validation outside the wall time.
	r.Start = time.Now()
	res, err := client.Do(req)
	if err != nil {
		return r, err
	}
	data, err := io.ReadAll(res.Body)
	r.Stop = time.Now()
	res.Body.Close()
	if err != nil {
		return r, err
	}
	if res.StatusCode != http.StatusOK {
		return r, fmt.Errorf("HTTP %d %.500s", res.StatusCode, data)
	}

	r.Data = data
	return r, nil
}

func Decode(data []byte) ([]Series, any, error) {
	var body struct {
		Status string
		Data   struct {
			ResultType string
			Result     []Series
		}
		Stats struct{ ExecutionTimeMsec any }
	}
	if err := json.Unmarshal(data, &body); err != nil {
		return nil, nil, err
	}
	if body.Status != "success" || body.Data.ResultType != "matrix" || body.Data.Result == nil {
		return nil, nil, fmt.Errorf("invalid range response %.500s", data)
	}

	return body.Data.Result, body.Stats.ExecutionTimeMsec, nil
}
