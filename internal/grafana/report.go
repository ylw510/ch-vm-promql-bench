package grafana

import (
	"fmt"
	"strings"
	"text/template"
)

type spec struct {
	Query, Title, Description string
	Kind, Unit, Color         string
	Height                    int
	Timeline                  bool
	Overrides                 []override
}

func colors(name string, steps ...threshold) override {
	return override{Matcher: "byName", Name: name, Steps: steps}
}

func width(name string, n int) override {
	return override{Matcher: "byName", Name: name, Property: "custom.width", Value: n}
}

var (
	failures      = colors("failed", threshold{nil, "green"}, threshold{1, "red"})
	change        = colors("Change %", threshold{nil, "green"}, threshold{-5, "blue"}, threshold{5, "orange"}, threshold{20, "red"})
	ratio         = colors("CH / VM", threshold{nil, "green"}, threshold{0.8, "blue"}, threshold{1.2, "orange"}, threshold{2, "red"})
	rollupRatio   = colors("CH / VM", threshold{nil, "transparent"}, threshold{0, "green"}, threshold{0.8, "blue"}, threshold{1.2, "orange"}, threshold{2, "red"})
	tableDefaults = []override{
		{Matcher: "byRegexp", Name: "^(run|A|B)$", Property: "custom.width", Value: 264},
		{Matcher: "byRegexp", Name: "^(func|engine|scenario|status|reason|target)$", Property: "custom.width", Value: 164},
		{Matcher: "byRegexp", Name: "^(ch_promql|vm_promql|error|environment|dataset_id|timing)$", Property: "custom.width", Value: 390},
		{Matcher: "byRegexp", Name: "(_bytes|^memory_usage|^max_bytes)$", Property: "unit", Value: "bytes"},
		{Matcher: "byRegexp", Name: "_pct$|^Change %$", Property: "unit", Value: "percent"},
	}
	rollupWidths = []override{
		width("workload", 164), width("title", 190), width("validation", 160), width("promql", 410),
		width("vm_version", 410), width("CH_SHA256", 176), width("VM_SHA256", 176),
	}
)

func source(name string) string {
	return "file('bench/" + name + ".jsonl', JSONCompactEachRowWithNamesAndTypes)"
}

func runVariable(name string) variable {
	order := ""
	if name == "baseline" {
		order = "run = (SELECT max(run) FROM " + source("runs") + "), "
	}
	query := fmt.Sprintf(`SELECT run FROM (SELECT run FROM %[1]s
        UNION ALL SELECT 'No recorded runs' AS run WHERE NOT EXISTS (SELECT 1 FROM %[1]s))
        ORDER BY %[2]srun DESC`, source("runs"), order)
	return variable{name, strings.ToUpper(name[:1]) + name[1:], query}
}

const (
	familyOrder = "indexOf(['C','H','S','Z','K','E','R','P'],left(case_id,1))"
	caseOrder   = familyOrder + ", splitByChar('.',case_id)[1], indexOf(['rate','group','avg'],splitByChar('.',case_id)[2])"
	validation  = "if(ch_rejected>0 AND ch_overflow=0 AND vm_oversize=0,'write_rejected',status)"
)

// Each dropdown narrows the next one. The final predicate also filters the panels.
func (b *board) filters() string {
	switch b.UID {
	case "ch-vm-history":
		b.Variables = []variable{runVariable("baseline"), runVariable("candidate")}
		return ""
	case "ch-vm-rollup":
		from := source("rollup_*")
		b.Variables = append(b.Variables, variable{"run", "Run", fmt.Sprintf(`SELECT run FROM (SELECT DISTINCT run FROM %[1]s
        UNION ALL SELECT 'No completed runs' AS run WHERE NOT EXISTS (SELECT 1 FROM %[1]s))
        ORDER BY run DESC`, from)})
		where := "run=${run:sqlstring}"
		for _, v := range []struct{ name, label, column, order string }{
			{"scale", "Scale", "profile", "opt"},
			{"category", "Category", "family", "indexOf(['Cold','Full hit','Sliding','Zoom','Key change','Subexpressions','Live','Concurrency'],opt)"},
			{"test", "Case", "case_id", strings.ReplaceAll(caseOrder, "case_id", "opt")},
			{"clients", "Clients", "toString(toUInt32(workers))", "toUInt32OrZero(opt)"},
			{"validation", "Validation", validation, "opt"},
		} {
			query := fmt.Sprintf(`SELECT opt FROM (SELECT 'All' AS opt UNION ALL
            SELECT %s AS opt FROM %s WHERE %s) GROUP BY opt ORDER BY opt!='All', %s, opt`, v.column, from, where, v.order)
			b.Variables = append(b.Variables, variable{v.name, v.label, query})
			param := "${" + v.name + ":sqlstring}"
			where += " AND (" + param + "='All' OR " + v.column + "=" + param + ")"
		}
		return where
	}
	b.Variables = []variable{runVariable("run")}
	where := "run = ${run:sqlstring}"
	if b.UID == "ch-vm-query-latency" {
		for _, name := range []string{"family", "func", "status"} {
			query := fmt.Sprintf(`SELECT DISTINCT %[1]s FROM (SELECT 'All' AS %[1]s
            UNION ALL SELECT %[1]s FROM %[2]s WHERE %[3]s) ORDER BY %[1]s!='All', %[1]s`, name, source("cells"), where)
			b.Variables = append(b.Variables, variable{name, strings.ToUpper(name[:1]) + name[1:], query})
			param := "${" + name + ":sqlstring}"
			where += " AND (" + param + " = 'All' OR " + name + " = " + param + ")"
		}
	}
	return where
}

func buildReport(b *board) error {
	name := strings.TrimPrefix(b.UID, "ch-vm-")
	tmpl, err := template.New("sql").Option("missingkey=error").ParseFS(sources, "queries/"+name+".sql")
	if err != nil {
		return err
	}
	const sameData = "a.run != b.run AND a.dataset_id != '' AND a.dataset_id=b.dataset_id"
	params := map[string]string{
		"Runs": source("runs"), "Cells": source("cells"), "Ingest": source("ingest"), "Parts": source("parts"), "Resources": source("resources"),
		"Rollup": source("rollup_*"), "Traces": source("rolltrace_*"), "Queries": source("rollqueries_*"),
		"Filter": b.filters(), "Valid": "status = 'passed' AND ratio IS NOT NULL",
		"FamilyOrder": familyOrder, "Order": "profile, " + caseOrder + ", workers", "Validation": validation,
		"Key": "concat(profile, ' · ', case_id, if(workers=1,'',concat(' ×', toString(toUInt32(workers)))))",
		"Pair": fmt.Sprintf(`FROM (SELECT * FROM %[1]s WHERE run=${baseline:sqlstring}) AS a
        CROSS JOIN (SELECT * FROM %[1]s WHERE run=${candidate:sqlstring}) AS b`, source("runs")),
		"LoadMatch":  sameData + " AND a.load_id!='' AND a.load_id=b.load_id",
		"QueryMatch": sameData + " AND a.query_key!='' AND a.query_key=b.query_key",
	}
	x, y := 0, 0
	for _, s := range reports[name] {
		var query strings.Builder
		if err = tmpl.ExecuteTemplate(&query, s.Query, params); err != nil {
			return err
		}
		p := panel{Title: s.Title, Description: s.Description, SQL: strings.TrimSpace(query.String()), X: x, Y: y, H: s.Height, W: 24,
			Kind: s.Kind, Color: s.Color, Timeline: s.Timeline, Unit: s.Unit}
		if p.Unit == "" {
			p.Unit = "none"
		}
		switch s.Kind {
		case "":
			p.Kind = "table"
			p.Overrides = append(p.Overrides, s.Overrides...)
			p.Overrides = append(p.Overrides, tableDefaults...)
			if s.Query == "cacheTimings" {
				p.Overrides = append(p.Overrides, width("PromQL", 385))
			}
			if name == "rollup" {
				p.Overrides = append(p.Overrides, rollupWidths...)
			}
		case "stat":
			p.W = 4
			if p.Unit != "none" {
				p.Decimals = 2
			}
		case "barchart":
			if name == "rollup" {
				p.Bars = true
				for i, series := range []string{"CH on", "CH off", "VM on", "VM off"} {
					color := []string{"#F7CF50", "#B58035", "#40DBCC", "#417BA8"}[i]
					p.Overrides = append(p.Overrides, override{Matcher: "byName", Name: series, Property: "color", Value: color})
				}
			}
		default:
			return fmt.Errorf("unknown panel kind %q", s.Kind)
		}
		b.add(p)
		x += p.W
		if x == 24 {
			x = 0
			y += p.H
		}
	}
	return nil
}
