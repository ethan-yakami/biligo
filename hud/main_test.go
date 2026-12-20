package main

import (
	"testing"
	"time"
)

func TestParseBatchNodes(t *testing.T) {
	raw := `
# comment line
127.0.0.1:18084 | 本地1号
139.224.174.25:18080 | 阿里云上海-1 | secret123
http://192.168.1.20:8080
127.0.0.1:18084 | duplicate ignored
`
	nodes := ParseBatchNodes(raw)
	if len(nodes) != 3 {
		t.Fatalf("got %d nodes, want 3", len(nodes))
	}
	if nodes[0].URL != "http://127.0.0.1:18084" || nodes[0].Label != "本地1号" {
		t.Fatalf("unexpected node 0: %#v", nodes[0])
	}
	if nodes[1].URL != "http://139.224.174.25:18080" || nodes[1].Label != "阿里云上海-1" || nodes[1].Password != "secret123" {
		t.Fatalf("unexpected node 1: %#v", nodes[1])
	}
	if nodes[2].URL != "http://192.168.1.20:8080" || nodes[2].Label != "192.168.1.20:8080" {
		t.Fatalf("unexpected node 2: %#v", nodes[2])
	}
}

func TestRushSilenceWindow(t *testing.T) {
	sale := time.Date(2026, 12, 19, 19, 0, 0, 0, time.Local)
	saleStr := sale.Format("2006-01-02 15:04:05")

	if isTimeWithinRushSilence(saleStr, sale.Add(-20*time.Second)) {
		t.Fatal("T-20s should not be in rush silence")
	}
	if !isTimeWithinRushSilence(saleStr, sale.Add(-10*time.Second)) {
		t.Fatal("T-10s must be in rush silence")
	}
	if !isTimeWithinRushSilence(saleStr, sale.Add(20*time.Second)) {
		t.Fatal("T+20s must be in rush silence")
	}
	if isTimeWithinRushSilence(saleStr, sale.Add(60*time.Second)) {
		t.Fatal("T+60s should exit rush silence")
	}
}

func TestParsePortRange(t *testing.T) {
	ports := parsePortRange("18084-18086, 8080, 18085")
	if len(ports) != 4 {
		t.Fatalf("got %v, want 4 unique ports", ports)
	}
}
