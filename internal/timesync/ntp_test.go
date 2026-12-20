package timesync

import (
	"context"
	"net"
	"testing"
	"time"
)

func TestSyncNTPMultiServerRFC5905(t *testing.T) {
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenPacket: %v", err)
	}
	defer pc.Close()

	const simulatedOffset = 45 * time.Millisecond
	go func() {
		buf := make([]byte, ntpPacketSize)
		for {
			n, addr, err := pc.ReadFrom(buf)
			if err != nil || n < ntpPacketSize {
				return
			}
			recvTime := time.Now().Add(simulatedOffset)
			resp := make([]byte, ntpPacketSize)
			resp[0] = 0x24 // LI=0, VN=4, Mode=4 (server)
			resp[1] = 2    // Stratum 2
			timeToNTPBytes(recvTime, resp[32:40])
			timeToNTPBytes(recvTime.Add(2*time.Millisecond), resp[40:48])
			_, _ = pc.WriteTo(resp, addr)
		}
	}()

	res, err := syncNTPMultiServer(context.Background(), []string{pc.LocalAddr().String()})
	if err != nil {
		t.Fatalf("syncNTPMultiServer: %v", err)
	}
	if res.TotalSampleCount != 3 || res.AveragedSampleCount != 3 {
		t.Fatalf("sample counts = %d/%d, want 3/3", res.AveragedSampleCount, res.TotalSampleCount)
	}
	diff := res.OffsetMillis - simulatedOffset.Milliseconds()
	if diff < -10 || diff > 10 {
		t.Fatalf("OffsetMillis = %d, want ~%d (±10ms)", res.OffsetMillis, simulatedOffset.Milliseconds())
	}
}
