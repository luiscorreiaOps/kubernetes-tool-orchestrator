package main

import (
	"bytes"
	"fmt"
	"io"
	"testing"
)

type seriesWriter string

func (s seriesWriter) WriteMetrics(w io.Writer) { _, _ = fmt.Fprintln(w, string(s)) }

func TestMetricWritersCombineComponentsThatExposeSeries(t *testing.T) {
	if metricWriters(struct{}{}, nil) != nil {
		t.Fatal("writer without series")
	}
	var out bytes.Buffer
	metricWriters(seriesWriter("controller 1"), struct{}{}, seriesWriter("catalog 2"))(&out)
	if out.String() != "controller 1\ncatalog 2\n" {
		t.Fatal(out.String())
	}
}

func TestCombineMetricsAndStrictConfiguration(t *testing.T) {
	var out bytes.Buffer
	combineMetrics(nil, seriesWriter("inbox 1").WriteMetrics)(&out)
	combineMetrics(seriesWriter("executor 1").WriteMetrics, seriesWriter("inbox 2").WriteMetrics)(&out)
	if out.String() != "inbox 1\nexecutor 1\ninbox 2\n" {
		t.Fatal(out.String())
	}
	var v struct {
		Mode string `json:"mode"`
	}
	for raw, ok := range map[string]bool{`{"mode":"tool-api"}`: true, `{"mode":"tool-api","concurency":9}`: false, `{"mode":"tool-api"} {}`: false, `{`: false} {
		if (strictUnmarshal([]byte(raw), &v) == nil) != ok {
			t.Fatal(raw)
		}
	}
}
