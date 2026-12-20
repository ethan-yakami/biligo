package main

import (
	"bufio"
	"context"
	"net"
	"os"
	"os/exec"
	"runtime"
	"sort"
	"strconv"
	"strings"
)

// discoverLocalListeningPorts inspects the OS kernel TCP listening socket table
// to return every open TCP LISTEN port across the full 1~65535 range in <5ms,
// completely replacing brute-force port-range scanning.
func discoverLocalListeningPorts(ctx context.Context, excludePort int) []int {
	var ports []int
	switch runtime.GOOS {
	case "linux":
		ports = discoverLinuxListeningPorts()
	case "windows":
		ports = discoverWindowsListeningPorts(ctx)
	case "darwin":
		ports = discoverDarwinListeningPorts(ctx)
	default:
		ports = discoverLinuxListeningPorts()
	}

	if len(ports) == 0 {
		return nil
	}
	seen := make(map[int]struct{}, len(ports))
	out := make([]int, 0, len(ports))
	for _, p := range ports {
		if p < 1 || p > 65535 || p == excludePort {
			continue
		}
		if _, ok := seen[p]; ok {
			continue
		}
		seen[p] = struct{}{}
		out = append(out, p)
	}
	sort.Ints(out)
	return out
}

func discoverLinuxListeningPorts() []int {
	var ports []int
	for _, path := range []string{"/proc/net/tcp", "/proc/net/tcp6"} {
		raw, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		ports = append(ports, parseProcNetTCP(string(raw))...)
	}
	return ports
}

// parseProcNetTCP parses /proc/net/tcp or /proc/net/tcp6 and extracts all
// local ports whose socket state is 0A (TCP_LISTEN).
func parseProcNetTCP(raw string) []int {
	var ports []int
	scanner := bufio.NewScanner(strings.NewReader(raw))
	first := true
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if first {
			first = false
			continue
		}
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 4 {
			continue
		}
		// Field 3 is socket state; 0A = TCP_LISTEN
		if !strings.EqualFold(fields[3], "0A") {
			continue
		}
		// Field 1 is local_address in HEX_IP:HEX_PORT format
		idx := strings.LastIndex(fields[1], ":")
		if idx < 0 || idx+1 >= len(fields[1]) {
			continue
		}
		port64, err := strconv.ParseInt(fields[1][idx+1:], 16, 32)
		if err != nil || port64 < 1 || port64 > 65535 {
			continue
		}
		ports = append(ports, int(port64))
	}
	return ports
}

func discoverWindowsListeningPorts(ctx context.Context) []int {
	var ports []int
	for _, proto := range []string{"tcp", "tcpv6"} {
		cmd := exec.CommandContext(ctx, "netstat", "-ano", "-p", proto)
		out, err := cmd.Output()
		if err != nil {
			continue
		}
		ports = append(ports, parseNetstatWindows(string(out))...)
	}
	return ports
}

// parseNetstatWindows extracts LISTENING TCP ports from `netstat -ano -p tcp`.
func parseNetstatWindows(raw string) []int {
	var ports []int
	scanner := bufio.NewScanner(strings.NewReader(raw))
	for scanner.Scan() {
		fields := strings.Fields(strings.TrimSpace(scanner.Text()))
		if len(fields) < 4 {
			continue
		}
		if !strings.EqualFold(fields[0], "TCP") {
			continue
		}
		if !strings.EqualFold(fields[3], "LISTENING") {
			continue
		}
		host, portStr, err := net.SplitHostPort(fields[1])
		if err != nil {
			continue
		}
		// Only probe loopback or wildcard listeners reachable via 127.0.0.1
		if host != "0.0.0.0" && host != "127.0.0.1" && host != "::" && host != "::1" && host != "" {
			continue
		}
		p, err := strconv.Atoi(portStr)
		if err != nil || p < 1 || p > 65535 {
			continue
		}
		ports = append(ports, p)
	}
	return ports
}

func discoverDarwinListeningPorts(ctx context.Context) []int {
	cmd := exec.CommandContext(ctx, "lsof", "-nP", "-iTCP", "-sTCP:LISTEN")
	out, err := cmd.Output()
	if err == nil {
		return parseLsofDarwin(string(out))
	}
	return nil
}

// parseLsofDarwin extracts TCP LISTEN ports from `lsof -nP -iTCP -sTCP:LISTEN`.
func parseLsofDarwin(raw string) []int {
	var ports []int
	scanner := bufio.NewScanner(strings.NewReader(raw))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if !strings.Contains(line, "(LISTEN)") {
			continue
		}
		fields := strings.Fields(line)
		for i := len(fields) - 1; i >= 0; i-- {
			tok := fields[i]
			if tok == "(LISTEN)" {
				continue
			}
			idx := strings.LastIndex(tok, ":")
			if idx >= 0 && idx+1 < len(tok) {
				if p, err := strconv.Atoi(tok[idx+1:]); err == nil && p >= 1 && p <= 65535 {
					ports = append(ports, p)
				}
				break
			}
		}
	}
	return ports
}

func listenAddrPort(addr string) int {
	_, portStr, err := net.SplitHostPort(strings.TrimSpace(addr))
	if err != nil {
		return 0
	}
	p, err := strconv.Atoi(portStr)
	if err != nil {
		return 0
	}
	return p
}
