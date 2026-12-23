package monitor

import (
	"archive/zip"
	"crypto/sha256"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"ch-vm-promql-bench/internal/report"
)

const plugin = "grafana-clickhouse-datasource"
const pluginVersion = "4.8.2"

var hashes = map[string]string{
	"amd64": "81e824a64b3b2881ca506de798dcc4ba56e11f5f1e3acc7c01faf4b69ac71649",
	"arm64": "c2f75ed9cfa0a1ecc2d7114f659f4c9c7124dbcec4d9273213128d5c34db713f",
}

func extract(f *zip.File, dir string) error {
	name := filepath.Clean(filepath.FromSlash(f.Name))
	if !strings.HasPrefix(name, plugin+string(filepath.Separator)) && name != plugin {
		return fmt.Errorf("invalid plugin file %q", f.Name)
	}
	path := filepath.Join(dir, name)
	if f.FileInfo().IsDir() {
		return os.MkdirAll(path, 0755)
	}
	if !f.Mode().IsRegular() {
		return fmt.Errorf("invalid plugin entry %s", name)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return err
	}
	src, err := f.Open()
	if err != nil {
		return err
	}
	defer src.Close()
	dst, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
	if err != nil {
		return err
	}
	_, err = io.Copy(dst, src)
	if e := dst.Close(); err == nil {
		err = e
	}
	return err
}

func checkPlugin(dir string) error {
	var meta struct {
		ID   string
		Info struct{ Version string }
	}
	if err := report.Read(filepath.Join(dir, "plugin.json"), &meta); err != nil {
		return err
	}
	if meta.ID != plugin || meta.Info.Version != pluginVersion {
		return fmt.Errorf("move the incompatible plugin out of %s before installing %s", dir, pluginVersion)
	}
	binary := "gpx_clickhouse_linux_" + runtime.GOARCH
	for _, name := range []string{binary, "MANIFEST.txt"} {
		info, err := os.Stat(filepath.Join(dir, name))
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("invalid plugin file %s", name)
		}
	}
	return os.Chmod(filepath.Join(dir, binary), 0755)
}

func install(args []string) error {
	fs := flag.NewFlagSet("plugin", flag.ContinueOnError)
	root := fs.String("dir", "docker/grafana/plugins", "plugin directory")
	archive := fs.String("archive", "", "offline archive")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("unexpected plugin arguments")
	}
	arch := runtime.GOARCH
	if hashes[arch] == "" {
		return fmt.Errorf("unsupported plugin architecture %s", arch)
	}
	dest := filepath.Join(*root, plugin)
	if _, err := os.Stat(dest); err == nil {
		return checkPlugin(dest)
	} else if !os.IsNotExist(err) {
		return err
	}
	if err := os.MkdirAll(*root, 0755); err != nil {
		return err
	}
	dir, err := os.MkdirTemp(*root, ".plugin-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	if *archive == "" {
		client := http.Client{Timeout: 90 * time.Second}
		res, err := client.Get(fmt.Sprintf("https://grafana.com/api/plugins/%s/versions/%s/download?os=linux&arch=%s", plugin, pluginVersion, arch))
		if err != nil {
			return err
		}
		defer res.Body.Close()
		if res.StatusCode != 200 {
			return fmt.Errorf("plugin download HTTP %d", res.StatusCode)
		}
		*archive = filepath.Join(dir, "plugin.zip")
		file, err := os.Create(*archive)
		if err != nil {
			return err
		}
		_, err = io.Copy(file, res.Body)
		if e := file.Close(); err == nil {
			err = e
		}
		if err != nil {
			return err
		}
	}
	file, err := os.Open(*archive)
	if err != nil {
		return err
	}
	defer file.Close()
	hash := sha256.New()
	size, err := io.Copy(hash, file)
	if err != nil {
		return err
	}
	if fmt.Sprintf("%x", hash.Sum(nil)) != hashes[arch] {
		return fmt.Errorf("bad SHA-256 for %s %s linux-%s", plugin, pluginVersion, arch)
	}
	z, err := zip.NewReader(file, size)
	if err != nil {
		return err
	}
	for _, entry := range z.File {
		if err = extract(entry, dir); err != nil {
			return err
		}
	}
	src := filepath.Join(dir, plugin)
	if err = checkPlugin(src); err != nil {
		return err
	}
	if err = os.Chmod(src, 0755); err != nil {
		return err
	}
	return os.Rename(src, dest)
}
