package chversion

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func fixture(t *testing.T) resolver {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("PATH", home+":/usr/bin:/bin")
	// No system install or version switch is performed by these tests.
	stub := `#!/bin/sh
set -eu
echo "$@" >> "$HOME/calls"
case "$2" in
 list) echo '{"versions":[{"version":"26.9.1"}]}' ;;
 install)
    v="$3"
    [ "$v" != latest ] || v=27.1.1
    [ "$v" != missing ] || exit 0
    d="$HOME/.clickhouse/versions/$v"
    mkdir -p "$d"; touch "$d/clickhouse"; chmod +x "$d/clickhouse"
    echo installed
    ;;
 use) echo selected ;;
 *) exit 2 ;;
esac
`
	if err := os.WriteFile(filepath.Join(home, "clickhousectl"), []byte(stub), 0755); err != nil {
		t.Fatal(err)
	}
	return local(home)
}

func TestVersionSelection(t *testing.T) {
	r := fixture(t)
	for i, v := range []string{"26.9.1", "26.10.1", "26.10.1-3"} {
		dir := filepath.Join(r.roots[i], v)
		if err := os.MkdirAll(dir, 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "clickhouse"), nil, 0755); err != nil {
			t.Fatal(err)
		}
	}
	versions, err := r.versions()
	if err != nil || !reflect.DeepEqual(versions, []string{"26.9.1", "26.10.1", "26.10.1-3"}) {
		t.Fatal(versions, err)
	}
	for _, name := range []string{"", "installed", "local-latest", "26.9.1"} {
		v, path, err := r.resolve(name)
		want := "26.10.1-3"
		if name == "26.9.1" {
			want = name
		}
		if err != nil || v != want || path != r.binary(want) {
			t.Fatal(name, v, path, err)
		}
	}
	calls, err := os.ReadFile(filepath.Join(os.Getenv("HOME"), "calls"))
	if err != nil || strings.Contains(string(calls), "install") {
		t.Fatal(err, string(calls))
	}
	for _, name := range []string{"../bin", "--help", "missing"} {
		if _, _, err = r.resolve(name); err == nil {
			t.Fatal("invalid version accepted", name)
		}
	}
	v, _, err := r.resolve("latest")
	if err != nil || v != "27.1.1" {
		t.Fatal(v, err)
	}
	v, _, err = r.resolve("25.2")
	if err != nil || v != "25.2" {
		t.Fatal(v, err)
	}
}
