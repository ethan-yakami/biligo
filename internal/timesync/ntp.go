package timesync

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"net"
	"sort"
	"sync"
	"time"
)

const (
	// NTP epoch starts at 1900-01-01 00:00:00 UTC; Unix epoch starts at 1970-01-01.
	ntpEpochOffset    = 2208988800
	ntpPacketSize     = 48
	ntpQueryTimeout   = 900 * time.Millisecond
	ntpMinValidSample = 3
)

var defaultNTPServers = []string{
	"ntp.aliyun.com:123",
	"time.pool.aliyun.com:123",
	"ntp.tencent.com:123",
	"cn.ntp.org.cn:123",
}

// queryNTPSample executes one RFC 5905 SNTP v4 four-timestamp exchange:
//
//	offset = ((T2 - T1) + (T3 - T4)) / 2
//	delay  = (T4 - T1) - (T3 - T2)
//
// Subtracting (T3 - T2) eliminates server-side processing latency.
func queryNTPSample(ctx context.Context, server string) (Sample, error) {
	dialer := net.Dialer{Timeout: ntpQueryTimeout}
	conn, err := dialer.DialContext(ctx, "udp", server)
	if err != nil {
		return Sample{}, err
	}
	defer conn.Close()

	deadline := time.Now().Add(ntpQueryTimeout)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	if err := conn.SetDeadline(deadline); err != nil {
		return Sample{}, err
	}

	req := make([]byte, ntpPacketSize)
	// LI=0 (no warning), VN=4 (NTPv4), Mode=3 (client) => 0x23
	req[0] = 0x23

	t1 := time.Now()
	if _, err := conn.Write(req); err != nil {
		return Sample{}, err
	}

	resp := make([]byte, ntpPacketSize)
	n, err := conn.Read(resp)
	t4 := time.Now()
	if err != nil {
		return Sample{}, err
	}
	if n < ntpPacketSize {
		return Sample{}, fmt.Errorf("short ntp response: %d bytes", n)
	}
	// Stratum 0 is KoD / unsynchronized.
	if resp[1] == 0 {
		return Sample{}, errors.New("ntp server unsynchronized (stratum 0)")
	}

	t2 := ntpBytesToTime(resp[32:40])
	t3 := ntpBytesToTime(resp[40:48])
	if t2.IsZero() || t3.IsZero() {
		return Sample{}, errors.New("ntp server returned zero timestamp")
	}

	// RFC 5905 4-timestamp offset & round-trip delay
	offset := (t2.Sub(t1) + t3.Sub(t4)) / 2
	delay := t4.Sub(t1) - t3.Sub(t2)
	if delay < 0 {
		delay = t4.Sub(t1)
	}

	return Sample{
		ServerUnixMillis: t4.Add(offset).UnixMilli(),
		RTTMillis:        int64(math.Round(float64(delay) / float64(time.Millisecond))),
		OffsetMillis:     int64(math.Round(float64(offset) / float64(time.Millisecond))),
	}, nil
}

func ntpBytesToTime(b []byte) time.Time {
	secs := binary.BigEndian.Uint32(b[0:4])
	frac := binary.BigEndian.Uint32(b[4:8])
	if secs == 0 && frac == 0 {
		return time.Time{}
	}
	unixSecs := int64(secs) - ntpEpochOffset
	nanos := (int64(frac) * 1e9) >> 32
	return time.Unix(unixSecs, nanos)
}

func timeToNTPBytes(t time.Time, dst []byte) {
	secs := uint32(t.Unix() + ntpEpochOffset)
	frac := uint32((uint64(t.Nanosecond()) << 32) / 1e9)
	binary.BigEndian.PutUint32(dst[0:4], secs)
	binary.BigEndian.PutUint32(dst[4:8], frac)
}

// syncNTPMultiServer queries authoritative NTP servers concurrently (3 rounds
// per server, up to 12 samples) and applies RFC 5905 minimum-delay filtering.
func syncNTPMultiServer(ctx context.Context, servers []string) (Result, error) {
	if len(servers) == 0 {
		return Result{}, errors.New("no ntp servers configured")
	}
	var (
		mu      sync.Mutex
		samples []Sample
		wg      sync.WaitGroup
	)

	const roundsPerServer = 3
	for _, srv := range servers {
		srv := srv
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < roundsPerServer; i++ {
				if ctx.Err() != nil {
					return
				}
				sample, err := queryNTPSample(ctx, srv)
				if err != nil {
					if i == 0 {
						// Server unreachable or UDP blocked; skip remaining rounds for this host.
						return
					}
					continue
				}
				mu.Lock()
				samples = append(samples, sample)
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	if len(samples) < ntpMinValidSample {
		return Result{}, fmt.Errorf("NTP 有效采样不足（%d/%d）", len(samples), ntpMinValidSample)
	}
	return AggregateNTPMinDelay(samples)
}

// AggregateNTPMinDelay implements the RFC 5905 clock filter: selects the lowest-RTT
// samples (up to 3) and averages their offsets so asymmetric network jitter is excluded.
func AggregateNTPMinDelay(samples []Sample) (Result, error) {
	if len(samples) < ntpMinValidSample {
		return Result{}, fmt.Errorf("NTP 至少需要 %d 次采样，实际 %d 次", ntpMinValidSample, len(samples))
	}

	ordered := append([]Sample(nil), samples...)
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].RTTMillis == ordered[j].RTTMillis {
			return ordered[i].OffsetMillis < ordered[j].OffsetMillis
		}
		return ordered[i].RTTMillis < ordered[j].RTTMillis
	})

	keep := 3
	if len(ordered) < keep {
		keep = len(ordered)
	}
	trimmed := ordered[:keep]

	var offsetTotal int64
	var rttTotal int64
	offsets := make([]int64, 0, len(trimmed))
	for _, s := range trimmed {
		offsetTotal += s.OffsetMillis
		rttTotal += s.RTTMillis
		offsets = append(offsets, s.OffsetMillis)
	}

	return Result{
		OffsetMillis:          roundDiv(offsetTotal, int64(len(trimmed))),
		MinRTTMillis:          ordered[0].RTTMillis,
		AverageRTTMillis:      roundDiv(rttTotal, int64(len(trimmed))),
		TotalSampleCount:      len(samples),
		AveragedSampleCount:   len(trimmed),
		Source:                "ntp",
		SyncedAt:              time.Now(),
		Samples:               samples,
		AveragedSampleOffsets: offsets,
	}, nil
}
