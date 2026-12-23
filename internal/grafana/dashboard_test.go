package grafana

import (
	"bytes"
	"encoding/json"
	"encoding/xml"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestProvisionedDashboards(t *testing.T) {
	dir := t.TempDir()
	if err := Build(dir); err != nil {
		t.Fatal(err)
	}
	tracked := "../../docker/grafana/dashboards"
	names, err := filepath.Glob(filepath.Join(tracked, "*.json"))
	if err != nil || len(names) != 9 {
		t.Fatal(names, err)
	}
	seen := map[string]bool{}
	panelCount := 0
	for _, path := range names {
		want, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(filepath.Join(dir, filepath.Base(path)))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(want, data) {
			t.Errorf("%s differs from generated dashboard, run make dashboards", path)
		}
		var b struct {
			UID, Refresh string
			Panels       []struct {
				ID          int
				Type, Title string
				Targets     []struct{ RawSQL string }
				Options     struct{ XTickLabelMaxLength int }
			}
			Links []struct{ URL string }
		}
		if err = json.Unmarshal(data, &b); err != nil {
			t.Fatal(err)
		}
		if seen[b.UID] || b.UID+".json" != filepath.Base(path) || b.Refresh != "" && b.Refresh != "5s" || len(b.Links) != 8 {
			t.Fatal("invalid dashboard", path)
		}
		seen[b.UID] = true
		ids := map[int]bool{}
		charts := 0
		coverage, queries := false, false
		for _, p := range b.Panels {
			if ids[p.ID] || p.ID < 1 {
				t.Fatalf("duplicate or invalid panel %s/%d", b.UID, p.ID)
			}
			ids[p.ID] = true
			panelCount++
			if b.UID != "ch-vm-rollup" {
				continue
			}
			if strings.HasPrefix(p.Title, "Coverage by scale") {
				coverage = true
			}
			if strings.HasPrefix(p.Title, "Executed PromQL") {
				queries = true
			}
			if p.Type == "barchart" {
				charts++
				if len(p.Targets) != 1 || !strings.Contains(p.Targets[0].RawSQL, "promql") || p.Options.XTickLabelMaxLength == 0 {
					t.Fatal(p.Title)
				}
			}
		}
		if b.UID == "ch-vm-rollup" && (charts != 2 || !coverage || !queries) {
			t.Fatal("missing rollup panels")
		}
	}
	if !seen["ch-vm-rollup"] || panelCount != 105 {
		t.Fatal(seen, panelCount)
	}
}

func TestMonitoringConfig(t *testing.T) {
	var profile struct {
		Bytes int `xml:"profiles>default>async_insert_max_data_size"`
	}
	b, err := os.ReadFile("../../docker/clickhouse/users.d/async_insert.xml")
	if err != nil {
		t.Fatal(err)
	}
	if err = xml.Unmarshal(b, &profile); err != nil || profile.Bytes != 10<<20 {
		t.Fatal(profile, err)
	}
	for name, required := range map[string]string{
		"../../docker/prometheus/prometheus.yml": "scrape_interval: 5s",
		"../../docker-compose.yml":               "--housekeeping_interval=5s",
	} {
		b, err := os.ReadFile(name)
		if err != nil || !bytes.Contains(b, []byte(required)) {
			t.Fatal(name, required, err)
		}
	}
}
