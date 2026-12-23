// Package grafana builds the provisioned dashboards from the panel catalogue.
// The same SQL and Grafana variable definitions are used for every run.
package grafana

import (
	"bytes"
	"embed"
	"encoding/json"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"text/template"
	"unicode/utf16"

	"ch-vm-promql-bench/internal/report"
)

//go:embed *.tmpl queries/*.sql
var sources embed.FS

type variable struct{ Name, Label, Query string }
type target struct{ Expr, Legend, Ref string }
type panel struct {
	ID, X, Y, W, H                 int
	Kind, Title, Description, Unit string
	SQL, Color                     string
	Decimals                       int
	Bars, Timeline                 bool
	Targets                        []target
	Overrides                      []override
}
type override struct {
	Matcher, Name, Property string
	Value                   any
	Steps                   []threshold
}
type threshold struct {
	Value any    `json:"value"`
	Color string `json:"color"`
}

type board struct {
	UID, Title, Refresh string
	Links               []link
	Variables           []variable
	Panels              []panel
}
type link struct{ Title, UID string }

func (b *board) add(p panel) {
	p.ID = len(b.Panels) + 1
	b.Panels = append(b.Panels, p)
}

func dashboards() ([]board, error) {
	boards := []board{
		{UID: "ch-vm-overview", Title: "Benchmark Overview"},
		{UID: "ch-vm-write", Title: "Write amplification"},
		{UID: "ch-vm-query-latency", Title: "Query latency & correctness"},
		{UID: "ch-vm-history", Title: "History · A/B"},
		{UID: "ch-vm-rollup", Title: "Rollup cache"},
		{UID: "ch-vm-resources", Title: "CPU & memory", Refresh: "5s"},
		{UID: "ch-memory", Title: "CH memory", Refresh: "5s"},
		{UID: "vm-memory", Title: "VM memory", Refresh: "5s"},
		{UID: "ch-async-insert", Title: "CH async insert", Refresh: "5s"},
	}
	for i := range boards {
		b := &boards[i]
		for _, other := range boards {
			if b.UID != other.UID {
				b.Links = append(b.Links, link{other.Title, other.UID})
			}
		}
		switch b.UID {
		case "ch-vm-resources":
			resources(b)
		case "ch-memory":
			memory(b, "clickhouse")
		case "vm-memory":
			memory(b, "victoriametrics")
		case "ch-async-insert":
			asyncInserts(b)
		default:
			if err := buildReport(b); err != nil {
				return nil, err
			}
		}
	}
	return boards, nil
}

func quote(x any) (string, error) {
	var buf bytes.Buffer
	e := json.NewEncoder(&buf)
	e.SetEscapeHTML(false)
	if err := e.Encode(x); err != nil {
		return "", err
	}
	return strings.TrimSpace(buf.String()), nil
}

// Keep the checked-in JSON stable, including ASCII escapes and the trailing newline.
func render(t *template.Template, b board) ([]byte, error) {
	var raw, pretty bytes.Buffer
	if err := t.ExecuteTemplate(&raw, "dashboard", b); err != nil {
		return nil, err
	}
	if err := json.Indent(&pretty, raw.Bytes(), "", "  "); err != nil {
		return nil, fmt.Errorf("%s: %w", b.UID, err)
	}
	var out bytes.Buffer
	for _, r := range strings.TrimSpace(pretty.String()) {
		if r < 127 {
			out.WriteByte(byte(r))
			continue
		}
		for _, u := range utf16.Encode([]rune{r}) {
			fmt.Fprintf(&out, "\\u%04x", u)
		}
	}
	out.WriteByte('\n')
	return out.Bytes(), nil
}

// Build writes only complete dashboard definitions to the provisioning directory.
func Build(dir string) error {
	boards, err := dashboards()
	if err != nil {
		return err
	}
	t, err := template.New("boards").Funcs(template.FuncMap{"json": quote}).ParseFS(sources, "*.tmpl")
	if err != nil {
		return err
	}
	for _, b := range boards {
		data, err := render(t, b)
		if err != nil {
			return err
		}
		dest := filepath.Join(dir, b.UID+".json")
		if err = report.Atomic(dest, func(w io.Writer) error { _, err := w.Write(data); return err }); err != nil {
			return err
		}
		fmt.Printf("wrote %s panels=%d uid=%s\n", dest, len(b.Panels), b.UID)
	}
	return nil
}
