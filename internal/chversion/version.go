// Package chversion resolves the local ClickHouse executable used by run.sh.
package chversion

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

type resolver struct{ roots []string }

func local(home string) resolver {
	return resolver{[]string{
		filepath.Join(home, ".clickhouse/versions"),
		filepath.Join(home, ".local/share/clickhousectl/versions"),
		filepath.Join(home, ".local/share/clickhouse/versions"),
	}}
}

func validName(v string) bool {
	return v != "" && !strings.HasPrefix(v, "-") && v != "." && v != ".." && !strings.ContainsAny(v, "/\\\r\n\t")
}

func (r resolver) binary(version string) string {
	for _, root := range r.roots {
		candidate := filepath.Join(root, version, "clickhouse")
		if info, err := os.Stat(candidate); err == nil && info.Mode().IsRegular() && info.Mode().Perm()&0111 != 0 {
			return candidate
		}
	}
	return ""
}

func less(a, b string) bool {
	parts := func(s string) []string { return strings.Split(strings.ReplaceAll(s, "-", "."), ".") }
	x, y := parts(a), parts(b)
	for i := 0; i < len(x) && i < len(y); i++ {
		l, _ := strconv.ParseUint(x[i], 10, 64)
		r, _ := strconv.ParseUint(y[i], 10, 64)
		if l != r {
			return l < r
		}
	}
	if len(x) != len(y) {
		return len(x) < len(y)
	}
	return a < b
}

// Include installations from both the CLI registry and older local directories.
func (r resolver) versions() ([]string, error) {
	seen := map[string]bool{}
	if _, err := exec.LookPath("clickhousectl"); err == nil {
		b, err := exec.Command("clickhousectl", "local", "list", "--json").Output()
		var info struct{ Versions []struct{ Version string } }
		if err == nil {
			err = json.Unmarshal(b, &info)
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, "clickhousectl local list:", err)
		} else {
			for _, v := range info.Versions {
				if validName(v.Version) {
					seen[v.Version] = true
				}
			}
		}
	}
	for _, root := range r.roots {
		entries, err := os.ReadDir(root)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		for _, entry := range entries {
			v := entry.Name()
			if !validName(v) {
				continue
			}
			info, err := os.Stat(filepath.Join(root, v, "clickhouse"))
			if err == nil && info.Mode().IsRegular() {
				seen[v] = true
			}
		}
	}
	var versions []string
	for v := range seen {
		versions = append(versions, v)
	}
	sort.Slice(versions, func(i, j int) bool { return less(versions[i], versions[j]) })
	return versions, nil
}

func ctl(action, version string) error {
	cmd := exec.Command("clickhousectl", "local", action, version)
	// Stdout is reserved for the tab-separated resolution consumed by the shell.
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	return cmd.Run()
}

func (r resolver) resolve(requested string) (string, string, error) {
	version := strings.TrimSpace(requested)
	auto := version == "" || version == "local-latest" || version == "installed"
	if auto {
		versions, err := r.versions()
		if err != nil {
			return "", "", err
		}
		if len(versions) > 0 {
			v := versions[len(versions)-1]
			if path := r.binary(v); path != "" {
				return v, path, nil
			}
			return "", "", fmt.Errorf("no executable for installed ClickHouse %s", v)
		}
		version = "latest"
	}
	if !validName(version) {
		return "", "", fmt.Errorf("invalid ClickHouse version %q", version)
	}
	path := r.binary(version)
	if path == "" {
		fmt.Fprintf(os.Stderr, "clickhousectl local install %s ...\n", version)
		if err := ctl("install", version); err != nil {
			return "", "", fmt.Errorf("install %s: %w", version, err)
		}
		path = r.binary(version)
		if path == "" && version == "latest" {
			versions, err := r.versions()
			if err != nil {
				return "", "", err
			}
			if len(versions) > 0 {
				version = versions[len(versions)-1]
				path = r.binary(version)
			}
		}
	}
	if path == "" {
		return "", "", fmt.Errorf("no executable for requested ClickHouse %s", version)
	}
	// The runner uses the explicit path even when no global default can be set.
	if _, err := exec.LookPath("clickhousectl"); err == nil {
		if err := ctl("use", version); err != nil {
			fmt.Fprintln(os.Stderr, "clickhousectl local use:", err)
		}
	}
	return version, path, nil
}

func Run(args []string) int {
	f := flag.NewFlagSet("bench ch-version", flag.ContinueOnError)
	version := f.String("version", "", "exact version or local-latest for newest installed")
	f.Usage = func() {
		fmt.Fprintln(f.Output(), "Usage: bench ch-version list|resolve [--version VERSION]")
		f.PrintDefaults()
	}
	if len(args) > 0 && (args[0] == "list" || args[0] == "resolve") {
		args = append(args[1:], args[0])
	}
	if err := f.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return 0
		}
		return 2
	}
	if f.NArg() != 1 || f.Arg(0) != "list" && f.Arg(0) != "resolve" {
		f.Usage()
		return 2
	}
	home, err := os.UserHomeDir()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	r := local(home)
	if f.Arg(0) == "list" {
		versions, err := r.versions()
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		if len(versions) == 0 {
			fmt.Println("No local ClickHouse versions.")
			return 0
		}
		fmt.Println("Local ClickHouse versions (clickhousectl):")
		for i, v := range versions {
			suffix := ""
			if i == len(versions)-1 {
				suffix = "  (newest local, default)"
			}
			fmt.Println("  " + v + suffix)
		}
		return 0
	}
	v, path, err := r.resolve(*version)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	fmt.Printf("%s\t%s\n", v, path)
	return 0
}
