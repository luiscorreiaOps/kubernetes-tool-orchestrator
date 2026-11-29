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
