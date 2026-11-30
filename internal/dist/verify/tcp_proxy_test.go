package verify

import (
	"bufio"
	"io"
	"net"
	"sync"
	"testing"
	"time"
)

// startEchoTCPServer starts a simple line-oriented TCP server that records
// every received line and replies "ACK:<line>".
func startEchoTCPServer(t *testing.T) (addr string, received func() []string, closeFn func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var lines []string
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Add(1)
			go func(conn net.Conn) {
				defer wg.Done()
				defer conn.Close()
				sc := bufio.NewScanner(conn)
				for sc.Scan() {
					line := sc.Text()
					mu.Lock()
					lines = append(lines, line)
					mu.Unlock()
					_, _ = conn.Write([]byte("ACK:" + line + "\n"))
				}
			}(c)
		}
	}()
	return ln.Addr().String(), func() []string {
			mu.Lock()
			defer mu.Unlock()
			out := make([]string, len(lines))
			copy(out, lines)
			return out
		}, func() {
			_ = ln.Close()
			wg.Wait()
		}
}

func TestTCPFaultProxyAllModes(t *testing.T) {
	targetAddr, received, closeServer := startEchoTCPServer(t)
	defer closeServer()

	proxy, err := NewTCPFaultProxy(targetAddr)
	if err != nil {
		t.Fatal(err)
	}
	defer proxy.Close()

	// 1. Normal forwarding + latency
	conn, err := net.DialTimeout("tcp", proxy.Addr(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	r := bufio.NewReader(conn)

	proxy.SetLatency(40*time.Millisecond, 0)
	start := time.Now()
	if _, err := conn.Write([]byte("hello\n")); err != nil {
		t.Fatal(err)
	}
	line, err := r.ReadString('\n')
	if err != nil || line != "ACK:hello\n" {
		t.Fatalf("normal echo failed: %q err=%v", line, err)
	}
	// Latency applies in both directions (~80ms total).
	if elapsed := time.Since(start); elapsed < 70*time.Millisecond {
		t.Fatalf("expected injected latency >= 70ms, got %s", elapsed)
	}
	proxy.Restore()

	// 2. Unidirectional CutServerToClient (blackhole): client write reaches server,
	// server ACK is blackholed so client hits read deadline timeout!
	proxy.CutServerToClient(true)
	if _, err := conn.Write([]byte("commit-without-ack\n")); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	if _, err := r.ReadString('\n'); err == nil {
		t.Fatalf("expected read timeout under CutServerToClient blackhole")
	}
	_ = conn.SetReadDeadline(time.Time{})

	// Verify server ACTUALLY received the write despite client missing ACK!
	deadline := time.Now().Add(500 * time.Millisecond)
	found := false
	for time.Now().Before(deadline) {
		for _, l := range received() {
			if l == "commit-without-ack" {
				found = true
				break
			}
		}
		if found {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !found {
		t.Fatalf("expected server to receive write during CutServerToClient, got %v", received())
	}

	// 3. Unidirectional CutServerToClient (half-close DirDrop): client sees EOF immediately.
	proxy.Restore()
	conn2, err := net.DialTimeout("tcp", proxy.Addr(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn2.Close()
	r2 := bufio.NewReader(conn2)
	// Confirm tunnel established first.
	_, _ = conn2.Write([]byte("warmup\n"))
	if got, err := r2.ReadString('\n'); err != nil || got != "ACK:warmup\n" {
		t.Fatalf("warmup failed: %q err=%v", got, err)
	}
	proxy.CutServerToClient(false)
	_ = conn2.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	_, err = r2.ReadString('\n')
	if err != io.EOF {
		t.Fatalf("expected io.EOF on CutServerToClient DirDrop, got %v", err)
	}

	// 3b. Unidirectional CutClientToServer (blackhole): client writes are dropped,
	// server->client direction remains intact.
	proxy.Restore()
	conn2b, err := net.DialTimeout("tcp", proxy.Addr(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn2b.Close()
	r2b := bufio.NewReader(conn2b)
	_, _ = conn2b.Write([]byte("before-c2s-cut\n"))
	if got, err := r2b.ReadString('\n'); err != nil || got != "ACK:before-c2s-cut\n" {
		t.Fatalf("warmup c2s failed: %q err=%v", got, err)
	}
	beforeC2S := len(received())
	proxy.CutClientToServer(true)
	_, _ = conn2b.Write([]byte("dropped-c2s\n"))
	_ = conn2b.SetReadDeadline(time.Now().Add(80 * time.Millisecond))
	if _, err := r2b.ReadString('\n'); err == nil {
		t.Fatalf("expected timeout under CutClientToServer blackhole")
	}
	if len(received()) != beforeC2S {
		t.Fatalf("server should not receive bytes under CutClientToServer, got %v", received())
	}

	// 4. Full Blackhole (both directions dropped, socket stays open -> read timeout).
	proxy.Restore()
	conn3, err := net.DialTimeout("tcp", proxy.Addr(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn3.Close()
	r3 := bufio.NewReader(conn3)
	_, _ = conn3.Write([]byte("pre-blackhole\n"))
	if _, err := r3.ReadString('\n'); err != nil {
		t.Fatal(err)
	}
	beforeCount := len(received())
	proxy.Blackhole()
	_, _ = conn3.Write([]byte("dropped-in-blackhole\n"))
	_ = conn3.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	if _, err := r3.ReadString('\n'); err == nil {
		t.Fatalf("expected timeout under Blackhole")
	}
	time.Sleep(30 * time.Millisecond)
	if len(received()) != beforeCount {
		t.Fatalf("expected server not to receive blackholed bytes, got %v", received())
	}

	// 5. FullDisconnect closes active conns and rejects new dials; Restore recovers.
	proxy.FullDisconnect()
	cRejected, dialErr := net.DialTimeout("tcp", proxy.Addr(), 200*time.Millisecond)
	if dialErr == nil {
		// Listener accepted then immediately closed -> first read must hit EOF/reset.
		_ = cRejected.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
		buf := make([]byte, 1)
		if _, err := cRejected.Read(buf); err == nil {
			t.Fatalf("expected rejected connection to be closed immediately")
		}
		_ = cRejected.Close()
	}

	proxy.Restore()
	conn4, err := net.DialTimeout("tcp", proxy.Addr(), time.Second)
	if err != nil {
		t.Fatalf("dial after Restore failed: %v", err)
	}
	defer conn4.Close()
	_, _ = conn4.Write([]byte("after-restore\n"))
	if got, err := bufio.NewReader(conn4).ReadString('\n'); err != nil || got != "ACK:after-restore\n" {
		t.Fatalf("echo after Restore failed: %q err=%v", got, err)
	}
}
