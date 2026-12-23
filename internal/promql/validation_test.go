package promql

import (
	"math"
	"testing"
)

func testSeries(id string, stamps ...int) series {
	row := series{Metric: map[string]string{"instance": id}, Values: []point{}}
	for _, t := range stamps {
		row.Values = append(row.Values, point{Stamp: t, Value: 1})
	}
	return row
}

func TestMatrixValidation(t *testing.T) {
	o, cases := setup(t, "--only", "sum_over_time", "--t0", "10", "--samples-per-series", "3")
	q := o.makeQuery(cases[0], 1, 2)
	good := testSeries("a", 10, 11, 12)
	check := func(q query, one, two []series, ok bool) {
		t.Helper()
		_, err := o.compare(q, [2][]series{one, two}, nil, &diagnostics{})
		if (err == nil) != ok {
			t.Errorf("%s %v, %v: %v", q.name, one, two, err)
		}
	}
	for _, bad := range [][]series{nil, {testSeries("a", 13, 14)}, {testSeries("a", 10, 12)}, {testSeries("a", 10, 11, 11, 12)}, {good, good}, {testSeries("b", 10, 11, 12)}} {
		check(q, []series{good}, bad, false)
	}
	for _, v := range []float64{math.NaN(), 2} {
		bad := testSeries("a", 10, 11, 12)
		bad.Values[0].Value = v
		check(q, []series{good}, []series{bad}, false)
	}
	check(q, nil, nil, false)
	check(q, []series{testSeries("a", 8, 9, 10, 11, 12)}, []series{good}, true)
	q.inputs = 2
	other := testSeries("b", 10, 11, 12)
	check(q, []series{good, other}, []series{other, good}, true)
	q.name = "topk"
	q.family = "aggregate"
	q.inputs = 4
	ranked := []series{good, other, testSeries("c", 10), testSeries("d", 11, 12)}
	check(q, ranked, ranked, true)
	check(q, ranked[1:], ranked[1:], false)
	q.name = "count"
	check(q, []series{good}, []series{good}, false)
	q.name = "absent_over_time"
	q.family = "legacy"
	check(q, []series{testSeries("a", 8)}, []series{}, true)
	check(q, []series{good}, []series{good}, false)
}

func TestThreeWayEvidence(t *testing.T) {
	o, _ := setup(t, "--t0", "0")
	a, b := math.Tan(98.96007919009847), math.Tan(98.96007919)
	for _, tc := range []struct {
		fn      string
		x, y, z float64
		named   bool
		want    string
	}{
		{"ceil", 1, 1, 1, true, "label_diff"}, {"ceil", 1, 2, 1, true, ""}, {"abs", 1, 1, 1, true, ""},
		{"abs", 2, 2, 1, false, ""}, {"abs", 1, 1, 1, false, "passed"}, {"tan", a, b, a, false, "precision_diff"},
		{"tan", a, a + 2, a, false, ""}, {"sin", a, b, a, false, ""}, {"rate", 0.5, 1, 0.5, false, "semantic_diff"},
		{"rate", 0.5, 1.2, 0.5, false, ""}, {"resets", 0, 1, 0, false, "semantic_diff"}, {"resets", 0, 2, 0, false, ""},
	} {
		t.Run(tc.fn, func(t *testing.T) {
			stamp := 1
			if tc.fn == "resets" {
				stamp = 10008
			}
			q := query{function: function{name: tc.fn}, inputs: 1, compareStart: stamp, end: stamp, step: 1, window: 2}
			makeRow := func(x float64) []series { s := testSeries("i-0", stamp); s.Values[0].Value = x; return []series{s} }
			x, y := makeRow(tc.x), makeRow(tc.y)
			if tc.named {
				y[0].Metric["__name__"] = gaugeMetric
			}
			ref, err := normalize(makeRow(tc.z), q, false)
			if err != nil {
				t.Fatal(err)
			}
			d := diagnostics{}
			status, err := o.compare(q, [2][]series{x, y}, ref, &d)
			if tc.want == "" {
				if err == nil {
					t.Errorf("unexpected %s", status)
				}
				return
			}
			if err != nil || status != tc.want {
				t.Fatalf("%s %v %+v", status, err, d)
			}
			if tc.named && (d.vmRef != "labels" || !d.labelDiff || d.valueBad != 0) {
				t.Fatal(d)
			}
			if tc.fn == "rate" && (d.earlyBad != 1 || d.fullBad != 0) {
				t.Fatal(d)
			}
		})
	}
}

func TestTwoSampleGrid(t *testing.T) {
	o, cases := setup(t, "--t0", "10", "--step-sec", "20", "--samples-per-series", "3", "--only", "predict_linear,irate")
	q := o.makeQuery(cases[0], 15, 60)
	q.end = 55
	a := []series{testSeries("a", 40, 55)}
	ref, _ := normalize(a, q, false)
	if _, err := o.compare(q, [2][]series{a, a}, ref, &diagnostics{}); err != nil {
		t.Fatal(err)
	}
	if _, err := o.compare(q, [2][]series{a, {testSeries("a", 55)}}, ref, &diagnostics{}); err == nil {
		t.Fatal("incomplete grid")
	}
	q = o.makeQuery(cases[1], 15, 26)
	valid := []series{testSeries("a", 55)}
	if _, err := o.compare(q, [2][]series{valid, valid}, nil, &diagnostics{}); err != nil {
		t.Fatal(err)
	}
	if _, err := o.compare(q, [2][]series{a, a}, nil, &diagnostics{}); err == nil {
		t.Fatal("left boundary included")
	}
	q.kind = "invalid_counter"
	if status, err := o.compare(q, [2][]series{valid, valid}, nil, &diagnostics{}); err != nil || status != "invalid_input" {
		t.Fatal(status, err)
	}
}
