package main

import (
	"testing"
	"time"
)

func TestParseBatchNodes(t *testing.T) {
	raw := `
# comment line
127.0.0.1:9000 | 本地1号
139.224.174.25:18080 | 节点-2
http://192.168.1.20:8080
127.0.0.1:9000 | duplicate ignored
`
	nodes := ParseBatchNodes(raw)
	if len(nodes) != 3 {
		t.Fatalf("got %d nodes, want 3", len(nodes))
	}
	if nodes[0].URL != "http://127.0.0.1:9000" || nodes[0].Label != "本地1号" {
		t.Fatalf("unexpected node 0: %#v", nodes[0])
	}
	if nodes[1].URL != "http://139.224.174.25:18080" || nodes[1].Label != "节点-2" {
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

func TestParseProcNetTCP(t *testing.T) {
	sample := `  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode
   0: 0100007F:2328 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 12345
   1: 00000000:1F92 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 12346
   2: 0100007F:D431 0100007F:1F90 01 00000000:00000000 00:00000000 00000000  1000        0 12347
`
	ports := parseProcNetTCP(sample)
	if len(ports) != 2 || ports[0] != 9000 || ports[1] != 8082 {
		t.Fatalf("parseProcNetTCP = %v, want [9000 8082]", ports)
	}
}

func TestParseNetstatWindows(t *testing.T) {
	sample := `
Active Connections

  Proto  Local Address          Foreign Address        State           PID
  TCP    0.0.0.0:9000           0.0.0.0:0              LISTENING       1234
  TCP    127.0.0.1:54321        0.0.0.0:0              LISTENING       5678
  TCP    [::]:18084             [::]:0                 LISTENING       9012
  TCP    127.0.0.1:9000         127.0.0.1:50001        ESTABLISHED     1234
`
	ports := parseNetstatWindows(sample)
	if len(ports) != 3 || ports[0] != 9000 || ports[1] != 54321 || ports[2] != 18084 {
		t.Fatalf("parseNetstatWindows = %v, want [9000 54321 18084]", ports)
	}
}
