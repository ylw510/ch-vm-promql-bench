package promql

import (
	"crypto/rand"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"ch-vm-promql-bench/internal/rangeapi"
)

type point = rangeapi.Point
type series = rangeapi.Series
type response struct {
	rows       []series
	ms         float64
	diagnostic any
}

type endpoint struct {
	base, engine, prefix string
	index                int
	client               *http.Client
}

func newEndpoint(base, engine string) *endpoint {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		panic(err)
	}
	return &endpoint{base: strings.TrimRight(base, "/"), engine: engine, prefix: fmt.Sprintf("bench_%x_", id),
		client: &http.Client{Timeout: 600 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
			Transport: &http.Transport{DisableCompression: true, MaxConnsPerHost: 1, IdleConnTimeout: 3 * time.Second}}}
}

func (e *endpoint) close() { e.client.CloseIdleConnections() }

func (e *endpoint) fetch(expr string, start, end, step int) (response, error) {
	var r response
	params := url.Values{"query": {expr}, "start": {strconv.Itoa(start)}, "end": {strconv.Itoa(end)}, "step": {strconv.Itoa(step)}}
	if e.engine == vm {
		params.Set("nocache", "1")
	} else if n := (end-start)/step + 1; n > 11000 && e.engine == ch {
		params.Set("promql_max_points_per_series", strconv.Itoa(n))
	}
	req, err := http.NewRequest(http.MethodGet, e.base+"/api/v1/query_range?"+params.Encode(), nil)
	if err != nil {
		return r, err
	}
	if e.engine == ch {
		e.index++
		id := e.prefix + strconv.Itoa(e.index)
		req.Header.Set("X-ClickHouse-Query-Id", id)
		r.diagnostic = id
	}
	reply, err := rangeapi.Fetch(e.client, req)
	if err != nil {
		return r, err
	}
	r.ms = reply.Millis()
	var stats any
	r.rows, stats, err = rangeapi.Decode(reply.Data)
	if e.engine == vm {
		r.diagnostic = stats
	}
	return r, err
}

// Probe the last series on each ordered replay lane before timing queries.
func (o options) waitVisible(e *endpoint) (float64, error) {
	begin := time.Now()
	p := o.plan
	stamp := o.start + (p.Points-1)*o.sampleStep
	groups := (p.Series-1)/p.Rows + 1
	for g := groups - o.workers; g < groups; g++ {
		if g < 0 {
			continue
		}
		i := (g+1)*p.Rows - 1
		if i >= p.Series {
			i = p.Series - 1
		}
		metric := gaugeMetric
		if i >= p.Gauges {
			metric = counterMetric
			i -= p.Gauges
		}
		expr := fmt.Sprintf(`count_over_time(%s{job="bench",instance="i-%d"}[1s])`, metric, i)
		for {
			r, err := e.fetch(expr, stamp, stamp, 1)
			if err != nil {
				return 0, err
			}
			if len(r.rows) == 1 && len(r.rows[0].Values) == 1 && r.rows[0].Values[0].Stamp == stamp && r.rows[0].Values[0].Value == 1 {
				break
			}
			if time.Since(begin) > 60*time.Second {
				return 0, fmt.Errorf("%s missing last sample for %s", e.base, expr)
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
	return time.Since(begin).Seconds(), nil
}
