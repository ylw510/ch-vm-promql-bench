package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"ch-vm-promql-bench/internal/grafana"
	"ch-vm-promql-bench/internal/report"
	"ch-vm-promql-bench/internal/rollup"
)

func dashboard(args []string) error {
	if len(args) != 1 {
		return fmt.Errorf("usage: bench dashboard build|prepare|viewer|health")
	}
	root := report.Root()
	switch args[0] {
	case "build":
		return grafana.Build(filepath.Join(root, "docker/grafana/dashboards"))
	case "health":
		var v struct{ Status string }
		if err := json.NewDecoder(os.Stdin).Decode(&v); err != nil {
			return err
		}
		if v.Status != "OK" {
			return fmt.Errorf("Grafana datasource status %s", v.Status)
		}
		return nil
	case "viewer":
		var dashboard report.Row
		if err := report.Read(filepath.Join(root, "docker/grafana/dashboards/ch-vm-rollup.json"), &dashboard); err != nil {
			return err
		}
		dashboard["links"] = []any{}
		if err := report.Save(filepath.Join(root, "data/rollup/viewer/ch-vm-rollup.json"), dashboard); err != nil {
			return err
		}
	case "prepare":
	default:
		return fmt.Errorf("unknown dashboard command %q", args[0])
	}
	return rollup.Prepare(filepath.Join(root, "data/dashboard"))
}
