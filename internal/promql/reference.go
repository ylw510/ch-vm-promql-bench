package promql

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"ch-vm-promql-bench/internal/dataset"
)

const promImage = "prom/prometheus:v3.8.0"

// Split long ranges on the original grid to stay below Prometheus' step limit.
func (e *endpoint) reference(q query) (matrix, error) {
	result := matrix{}
	for first := q.compareStart; first <= q.end; first += 10000 * q.step {
		last := first + 9999*q.step
		if last > q.end {
			last = q.end
		}
		r, err := e.fetch(q.expr[0], first, last, q.step)
		if err != nil {
			return nil, err
		}
		chunk, err := normalize(r.rows, q, false)
		if err != nil {
			return nil, err
		}
		for k, s := range chunk {
			prev, ok := result[k]
			if !ok {
				result[k] = s
				continue
			}
			if len(s.Values) > 0 && len(prev.Values) > 0 && s.Values[0].Stamp <= prev.Values[len(prev.Values)-1].Stamp {
				return nil, fmt.Errorf("duplicate or out-of-order reference timestamp for %s", k)
			}
			prev.Values = append(prev.Values, s.Values...)
			result[k] = prev
		}
	}
	return result, nil
}

// Bound memory independently of the number of series and the total time span.
func (o options) writeSource(path string, cases []function) error {
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	defer file.Close()
	out := bufio.NewWriterSize(file, 1<<20)
	var needed [2]bool
	for _, f := range cases {
		if f.counter() && o.plan.Counters > 0 {
			needed[1] = true
		} else {
			needed[0] = true
		}
	}
	buf := make([]float64, 32768)
	line := make([]byte, 0, 256)
	for kind, n := range []int{o.plan.Gauges, o.plan.Counters} {
		if !needed[kind] || n == 0 {
			continue
		}
		if o.mode == "single" {
			n = 1
		}
		for i := 0; i < n; i++ {
			key := fmt.Sprintf(`%s{instance="i-%d",job="bench"`, []string{gaugeMetric, counterMetric}[kind], i)
			for j := 0; j < o.plan.Labels-3; j++ {
				key += fmt.Sprintf(`,label_%03d="v-%d"`, j, (i+j)%32)
			}
			key += "} "
			for first := 0; first < o.plan.Points; first += len(buf) {
				size := o.plan.Points - first
				if size > len(buf) {
					size = len(buf)
				}
				if kind == 0 {
					dataset.Gauges(buf[:size], first)
				}
				for j := 0; j < size; j++ {
					k := first + j
					value := buf[j] + float64(i)
					if kind == 1 {
						value = dataset.Counter(k, i)
					}
					line = append(line[:0], key...)
					line = strconv.AppendFloat(line, value, 'g', -1, 64)
					line = append(line, ' ')
					line = strconv.AppendInt(line, int64(o.start+k*o.sampleStep), 10)
					if _, err := out.Write(append(line, '\n')); err != nil {
						return err
					}
				}
			}
		}
	}
	if _, err := out.WriteString("# EOF\n"); err != nil {
		return err
	}
	return out.Flush()
}

func docker(args ...string) (string, error) {
	c := exec.Command("docker", args...)
	c.Stderr = os.Stderr
	b, err := c.Output()
	return strings.TrimSpace(string(b)), err
}

func (o options) startReference(cases []function) (string, func(), error) {
	data := filepath.Join(o.root, "data")
	if err := os.MkdirAll(data, 0755); err != nil {
		return "", nil, err
	}
	root, err := os.MkdirTemp(data, "reference-")
	if err != nil {
		return "", nil, err
	}
	var cid string
	cleanup := func() {
		if cid != "" {
			if _, err := docker("stop", cid); err != nil {
				fmt.Fprintln(os.Stderr, "stop reference", cid, err)
			}
		}
		if err := os.RemoveAll(root); err != nil {
			fmt.Fprintln(os.Stderr, err)
		}
	}
	fail := func(err error) (string, func(), error) { cleanup(); return "", nil, err }
	if err = os.WriteFile(filepath.Join(root, "prom.yml"), []byte("scrape_configs: []\n"), 0644); err != nil {
		return fail(err)
	}
	path := filepath.Join(root, "points.om")
	if err = o.writeSource(path, cases); err != nil {
		return fail(err)
	}
	args := []string{"run", "--rm", "--user", fmt.Sprintf("%d:%d", os.Getuid(), os.Getgid()), "-v", root + ":/work"}
	if _, err = docker(append(args, "--network", "none", "--entrypoint", "/bin/promtool", promImage, "tsdb", "create-blocks-from", "openmetrics", "--max-block-duration=30d", "/work/points.om", "/work/tsdb")...); err != nil {
		return fail(err)
	}
	if err = os.Remove(path); err != nil {
		return fail(err)
	}
	id, err := docker(append(args, "-d", "-p", "127.0.0.1::9090", promImage, "--config.file=/work/prom.yml", "--storage.tsdb.path=/work/tsdb", "--storage.tsdb.retention.time=100y", "--enable-feature=promql-experimental-functions")...)
	if err != nil {
		return fail(err)
	}
	cid = id
	addr, err := docker("port", cid, "9090/tcp")
	if err != nil {
		return fail(err)
	}
	base := "http://" + addr
	client := http.Client{Timeout: 2 * time.Second}
	defer client.CloseIdleConnections()
	deadline := time.Now().Add(time.Minute)
	for time.Now().Before(deadline) {
		r, err := client.Get(base + "/-/ready")
		if err == nil {
			r.Body.Close()
			if r.StatusCode == 200 {
				return base, cleanup, nil
			}
		}
		time.Sleep(250 * time.Millisecond)
	}
	return fail(fmt.Errorf("Prometheus reference did not become ready"))
}

func referenceVersion(base string) (string, error) {
	client := http.Client{Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()
	res, err := client.Get(strings.TrimRight(base, "/") + "/api/v1/status/buildinfo")
	if err != nil {
		return "", err
	}
	defer res.Body.Close()
	var info struct{ Data struct{ Version string } }
	if err := json.NewDecoder(res.Body).Decode(&info); err != nil {
		return "", err
	}
	if res.StatusCode != 200 || info.Data.Version == "" {
		return "", fmt.Errorf("missing Prometheus version from %s", base)
	}
	return info.Data.Version, nil
}
