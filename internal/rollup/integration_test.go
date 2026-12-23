package rollup

import (
	"os"
	"testing"
)

// Set both binaries explicitly. Use a small private fixture for all eight families.
func TestTinyRollup(t *testing.T) {
	ch, vm := os.Getenv("ROLLUP_TEST_CH"), os.Getenv("ROLLUP_TEST_VM")
	if ch == "" || vm == "" {
		t.Skip("set ROLLUP_TEST_CH and ROLLUP_TEST_VM for integration")
	}
	t.Setenv("BENCH_ROOT", t.TempDir())
	profiles["tiny"] = scale{40, 15, 86400}
	saved := hits
	hits = map[string]struct{ inputs, outputs int }{"H1": {160, 1}, "H2": {160, 100}, "H3": {80, 80}, "H4": {40, 40}, "H5": {80, 80}}
	defer func() { delete(profiles, "tiny"); hits = saved }()
	if Run([]string{"--ch-bin", ch, "--vm-bin", vm, "--profiles", "tiny", "--ticks", "2", "--concurrency", "2", "--panel-series", "8", "--generator-workers", "2", "--ingest-workers", "2", "--threads", "2"}) != 0 {
		t.Fatal("tiny benchmark failed")
	}
}
