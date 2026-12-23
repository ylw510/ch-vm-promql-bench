package rollup

import (
	"bytes"
	"context"
	_ "embed"
	"fmt"
	"html"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"text/template"
	"time"

	"ch-vm-promql-bench/internal/report"
)

//go:embed clickhouse.xml
var serverXML string

type servers struct {
	ctx    context.Context
	base   map[string]string
	client *http.Client
	stops  []func()
}

func (s *servers) close() {
	s.client.CloseIdleConnections()
	for i := len(s.stops) - 1; i >= 0; i-- {
		s.stops[i]()
	}
}

func (s *servers) launch(args []string, work, addr, log string, threads int) error {
	f, err := os.OpenFile(log, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	defer f.Close()
	cmd := exec.Command(args[0], args[1:]...)
	cmd.Dir = work
	cmd.Stdout = f
	cmd.Stderr = f
	cmd.Env = append(os.Environ(), "CLICKHOUSE_WATCHDOG_ENABLE=0", "GOMAXPROCS="+strconv.Itoa(threads), "TMPDIR="+work)
	if err = cmd.Start(); err != nil {
		return err
	}
	done := make(chan struct{})
	go func() { cmd.Wait(); close(done) }()
	stop := make(chan struct{})
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		select {
		case <-done:
			return
		case <-stop:
		case <-s.ctx.Done():
		}
		cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-done:
		case <-time.After(time.Minute):
			cmd.Process.Kill()
			<-done
		}
	}()
	s.stops = append(s.stops, func() { close(stop); <-stopped })
	deadline := time.NewTimer(45 * time.Second)
	defer deadline.Stop()
	for {
		conn, e := net.DialTimeout("tcp", addr, 200*time.Millisecond)
		if e == nil {
			conn.Close()
			return nil
		}
		select {
		case <-s.ctx.Done():
			return s.ctx.Err()
		case <-done:
			return fmt.Errorf("server exited, see %s", log)
		case <-deadline.C:
			return fmt.Errorf("startup timeout, see %s", log)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func ports() ([]int, error) {
	var result []int
	for i := 0; i < 3; i++ {
		l, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		defer l.Close()
		result = append(result, l.Addr().(*net.TCPAddr).Port)
	}
	return result, nil
}

func (r *runner) start() error {
	dir := filepath.Join(report.Root(), "build")
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}
	p, err := ports()
	if err != nil {
		return err
	}
	r.servers = &servers{ctx: r.Context, base: map[string]string{}, client: &http.Client{Transport: &http.Transport{DisableCompression: true}, Timeout: 210 * time.Second}}
	for i, k := range []string{"sql", "ch", "vm"} {
		r.base[k] = fmt.Sprintf("http://127.0.0.1:%d", p[i])
	}
	cfg := filepath.Join(r.out, "clickhouse.xml")
	var b bytes.Buffer
	t := template.Must(template.New("server").Parse(serverXML))
	if err = t.Execute(&b, row{"Work": html.EscapeString(r.work), "SQL": p[0], "Prom": p[1], "Threads": r.Threads, "ReadAhead": r.ReadAhead}); err != nil {
		return err
	}
	if err = os.WriteFile(cfg, b.Bytes(), 0644); err != nil {
		return err
	}
	cmds := [][]string{{r.CH, "server", "--config-file", cfg}, {r.VM, fmt.Sprintf("-httpListenAddr=127.0.0.1:%d", p[2]),
		"-storageDataPath=vm", "-memory.allowedBytes=4294967296", "-search.maxWorkersPerQuery=" + strconv.Itoa(r.Threads),
		"-search.cacheTimestampOffset=5m", "-search.disableAutoCacheReset", "-search.maxResponseSeries=1000000",
		"-search.maxSamplesPerQuery=6000000000", "-search.maxUniqueTimeseries=1200000", "-search.maxConcurrentRequests=16", "-search.latencyOffset=0s", "-search.maxQueryDuration=180s"}}
	if err = report.Save(filepath.Join(r.out, "commands.json"), cmds); err != nil {
		return err
	}
	for i, name := range []string{"ch", "vm"} {
		log := fmt.Sprintf("rollup_%s_%s_%s_%d.log", filepath.Base(filepath.Dir(r.out)), filepath.Base(r.out), name, time.Now().UnixNano())
		if err = r.launch(cmds[i], r.work, strings.TrimPrefix(r.base[name], "http://"), filepath.Join(dir, log), r.Threads); err != nil {
			r.close()
			return err
		}
	}
	return nil
}

func (s *servers) request(method, endpoint string, body io.Reader) ([]byte, error) {
	req, err := http.NewRequestWithContext(s.ctx, method, endpoint, body)
	if err != nil {
		return nil, err
	}
	res, err := s.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	if err != nil {
		return nil, err
	}
	if res.StatusCode != 200 && res.StatusCode != 204 {
		return nil, fmt.Errorf("%s: HTTP %d %.700s", endpoint, res.StatusCode, b)
	}
	return b, nil
}

func (s *servers) get(engine, path string) ([]byte, error) {
	return s.request("GET", s.base[engine]+path, nil)
}

func (s *servers) sql(stmt string) (string, error) {
	b, err := s.request("POST", s.base["sql"]+"/", strings.NewReader(stmt))
	return strings.TrimSpace(string(b)), err
}
