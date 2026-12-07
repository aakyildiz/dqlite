// log-forward copies stdin to stdout, and sends each line containing one of
// the substrings in LOG_FORWARD_MATCH to the Unix datagram socket at
// LOG_FORWARD_SOCKET, as {"container","boot","seq","line"}. Lines containing
// one of the substrings in LOG_FORWARD_QUIET are forwarded but not echoed, to
// keep the container's output small. When the receiver's queue is full, a send
// is retried for up to sendPatience; a line that still can't be sent (or a
// receiver that isn't there) leaves a gap in seq.
package main

import (
	"bufio"
	"encoding/json"
	"net"
	"os"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"
)

const (
	maxDatagram  = 16 * 1024
	maxLine      = 15 * 1024
	sendPatience = 2 * time.Second
)

func splitList(v string) []string {
	var out []string
	for _, m := range strings.Split(v, ",") {
		if m != "" {
			out = append(out, m)
		}
	}
	return out
}

func containsAny(s string, subs []string) bool {
	for _, m := range subs {
		if strings.Contains(s, m) {
			return true
		}
	}
	return false
}

// send retries while the receiver's queue is full (EAGAIN), so a burst from
// several containers doesn't drop lines; it gives up on any other error.
func send(fd int, b []byte, addr *syscall.SockaddrUnix) {
	deadline := time.Now().Add(sendPatience)
	for {
		err := syscall.Sendto(fd, b, syscall.MSG_DONTWAIT, addr)
		if err != syscall.EAGAIN && err != syscall.ENOBUFS {
			return
		}
		if time.Now().After(deadline) {
			return
		}
		time.Sleep(time.Millisecond)
	}
}

func main() {
	container, _ := os.Hostname()
	if h := os.Getenv("HOSTNAME"); h != "" {
		container = h
	}
	boot := time.Now().UnixNano()
	matches := splitList(os.Getenv("LOG_FORWARD_MATCH"))
	quiet := splitList(os.Getenv("LOG_FORWARD_QUIET"))
	sockPath := os.Getenv("LOG_FORWARD_SOCKET")
	fd := -1
	if sockPath != "" && len(matches) > 0 {
		if s, err := syscall.Socket(syscall.AF_UNIX, syscall.SOCK_DGRAM|syscall.SOCK_NONBLOCK|syscall.SOCK_CLOEXEC, 0); err == nil {
			fd = s
		}
	}
	addr := &syscall.SockaddrUnix{Name: sockPath}
	_ = net.IPv4len // keep net imported for static netgo builds

	r := bufio.NewReaderSize(os.Stdin, 64*1024)
	w := bufio.NewWriter(os.Stdout)
	var seq uint64
	for {
		line, err := r.ReadString('\n')
		if len(line) > 0 {
			text := strings.TrimRight(line, "\n")
			if !containsAny(text, quiet) {
				w.WriteString(line)
				w.Flush()
			}
			if containsAny(text, matches) {
				n := seq
				seq++
				if fd >= 0 {
					if len(text) > maxLine {
						cut := maxLine
						for cut > 0 && !utf8.RuneStart(text[cut]) {
							cut--
						}
						text = text[:cut]
					}
					b, jerr := json.Marshal(map[string]any{
						"container": container, "boot": boot, "seq": n, "line": text,
					})
					if jerr == nil && len(b) <= maxDatagram {
						send(fd, b, addr)
					}
				}
			}
		}
		if err != nil {
			return
		}
	}
}
