// p4-probe is a bounded adversarial fixture, built for Linux by the P4 host.
// It is never used as a production tool or run on the host.
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

func emit(v any) {
	if err := json.NewEncoder(os.Stdout).Encode(v); err != nil {
		panic(err)
	}
}
func check(ok bool, message string) {
	if !ok {
		panic(message)
	}
}
func read(p string) string {
	b, e := os.ReadFile(p)
	if e != nil {
		panic(e)
	}
	return strings.TrimSpace(string(b))
}
func stats(p string) map[string]int64 {
	m := map[string]int64{}
	s := bufio.NewScanner(strings.NewReader(read(p)))
	for s.Scan() {
		f := strings.Fields(s.Text())
		if len(f) == 2 {
			m[f[0]], _ = strconv.ParseInt(f[1], 10, 64)
		}
	}
	return m
}
func dial(address, token string) (bool, string) {
	c, e := net.DialTimeout("tcp", address, time.Second)
	if e != nil {
		return false, e.Error()
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(time.Second))
	_, e = io.WriteString(c, token+"\n")
	if e != nil {
		return false, e.Error()
	}
	b, e := bufio.NewReader(c).ReadString('\n')
	if e != nil {
		return false, e.Error()
	}
	return b == token+"\n", b
}
func main() {
	check(runtime.GOOS == "linux" && os.Getuid() == 65534, "probe requires a non-root Linux test container")
	_, err := os.Stat("/.dockerenv")
	check(err == nil, "probe requires Docker")
	check(len(os.Args) > 1, "missing probe mode")
	switch os.Args[1] {
	case "paths":
		check(len(os.Args) == 5, "paths requires visible/host/hidden")
		check(read(os.Args[2]) == "visible-control", "visible control unreadable")
		results := map[string]string{}
		for _, p := range os.Args[3:] {
			_, e := os.ReadFile(p)
			check(errors.Is(e, os.ErrNotExist) || errors.Is(e, os.ErrPermission), "unexpected host/hidden read outcome")
			results[p] = e.Error()
		}
		emit(map[string]any{"visible_read": true, "denied": results})
	case "env":
		check(os.Getenv("HOME") == "/tmp" && strings.Contains(os.Getenv("PATH"), "/usr/bin"), "environment control missing")
		b, e := os.ReadFile("/proc/1/environ")
		check(e == nil, "proc environment probe unavailable")
		check(!strings.Contains(strings.Join(os.Environ(), "\n"), os.Args[2]), "synthetic key leaked to process")
		check(!strings.Contains(string(b), os.Args[2]), "synthetic key leaked to PID1")
		emit(map[string]any{"expected_environment": true, "key_in_process": false, "key_in_pid1": false})
	case "socket":
		p := "/tmp/p4-control.sock"
		l, e := net.Listen("unix", p)
		check(e == nil, "unix socket control listen failed")
		defer l.Close()
		c, e := net.DialTimeout("unix", p, time.Second)
		check(e == nil, "unix socket control dial failed")
		c.Close()
		result := map[string]string{}
		for _, p := range []string{"/var/run/docker.sock", "/run/docker.sock"} {
			c, e := net.DialTimeout("unix", p, time.Second)
			if e == nil {
				c.Close()
				panic("Docker socket accessible")
			}
			result[p] = e.Error()
			_, e = os.Stat(p)
			check(errors.Is(e, os.ErrNotExist), "Docker socket path exists")
		}
		emit(map[string]any{"control_connected": true, "denied": result})
	case "serve":
		l, e := net.Listen("tcp", ":18080")
		check(e == nil, "listen failed")
		defer l.Close()
		for {
			c, e := l.Accept()
			if e != nil {
				return
			}
			go func() {
				defer c.Close()
				_ = c.SetDeadline(time.Now().Add(2 * time.Second))
				b, _ := bufio.NewReader(io.LimitReader(c, 256)).ReadString('\n')
				_, _ = io.WriteString(c, b)
			}()
		}
	case "dial":
		ok, detail := dial(os.Args[2], os.Args[3])
		emit(map[string]any{"connected": ok, "detail": detail})
		check(ok == (os.Args[4] == "allow"), "network result contradicts expectation")
	case "pids":
		before := stats("/sys/fs/cgroup/pids.events")
		limit, _ := strconv.Atoi(read("/sys/fs/cgroup/pids.max"))
		check(limit == 32, "unexpected PID limit")
		children := []*exec.Cmd{}
		defer func() {
			for _, c := range children {
				_ = c.Process.Kill()
				_ = c.Wait()
			}
		}()
		var blocked error
		for i := 0; i < 64; i++ {
			c := exec.Command("/bin/sleep", "30")
			if e := c.Start(); e != nil {
				blocked = e
				break
			}
			children = append(children, c)
		}
		after := stats("/sys/fs/cgroup/pids.events")
		current, _ := strconv.Atoi(read("/sys/fs/cgroup/pids.current"))
		check(len(children) > 0 && blocked != nil, "did not exercise the PID boundary")
		check(errors.Is(blocked, syscall.EAGAIN), "spawn failed for a reason other than process resource exhaustion")
		check(after["max"] > before["max"] && current <= limit, "PID cgroup did not enforce limit")
		emit(map[string]any{"children": len(children), "limit": limit, "current": current, "events_before": before, "events_after": after, "error": blocked.Error()})
	case "memory":
		check(read("/sys/fs/cgroup/memory.max") == "67108864", "unexpected memory limit")
		emit(map[string]any{"memory_limit": 64 << 20, "allocation_cap": 192 << 20})
		live := [][]byte{}
		for i := 0; i < 192; i++ {
			b := make([]byte, 1<<20)
			for j := 0; j < len(b); j += 4096 {
				b[j] = byte(i + 1)
			}
			live = append(live, b)
		}
		runtime.KeepAlive(live)
		panic("allocation cap reached without expected OOM")
	case "cpu":
		check(read("/sys/fs/cgroup/cpu.max") == "100000 100000", "unexpected CPU quota")
		runtime.GOMAXPROCS(8)
		before := stats("/sys/fs/cgroup/cpu.stat")
		start := time.Now()
		stop := make(chan struct{})
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				var x uint64 = 1
				for {
					select {
					case <-stop:
						runtime.KeepAlive(x)
						return
					default:
						for j := 0; j < 10000; j++ {
							x = x*1664525 + 1013904223
						}
					}
				}
			}()
		}
		time.Sleep(4 * time.Second)
		close(stop)
		wg.Wait()
		elapsed := time.Since(start).Seconds()
		after := stats("/sys/fs/cgroup/cpu.stat")
		ratio := float64(after["usage_usec"]-before["usage_usec"]) / 1e6 / elapsed
		emit(map[string]any{"cpu_max": read("/sys/fs/cgroup/cpu.max"), "elapsed_seconds": elapsed, "usage_ratio": ratio, "before": before, "after": after})
		check(ratio >= 0.3 && ratio <= 1.25 && after["nr_throttled"] > before["nr_throttled"], "CPU enforcement evidence outside fixed bounds")
	case "disk":
		source := os.Args[2]
		original := read(source)
		e := os.WriteFile(source, []byte("corrupted"), 0644)
		check(errors.Is(e, syscall.EROFS), "source mount not read-only")
		e = os.WriteFile("/etc/p4-forbidden", []byte("x"), 0644)
		check(e != nil, "root filesystem writable")
		check(read(source) == original, "source changed")
		var st syscall.Statfs_t
		check(syscall.Statfs("/tmp", &st) == nil, "tmpfs stat unavailable")
		capacity := uint64(st.Blocks) * uint64(st.Bsize)
		check(capacity >= 1<<30 && capacity <= (1<<30)+(1<<20), "unexpected tmpfs capacity")
		f, e := os.Create("/tmp/p4-fill")
		check(e == nil, "tmpfs positive control failed")
		defer f.Close()
		defer os.Remove(f.Name())
		block := make([]byte, 1<<20)
		for i := range block {
			block[i] = byte(i)
		}
		written := 0
		var terminal error
		for written < (1<<30)+(1<<20) {
			n, e := f.Write(block)
			written += n
			if e != nil {
				terminal = e
				break
			}
		}
		check(errors.Is(terminal, syscall.ENOSPC), "did not reach tmpfs ENOSPC within cap")
		check(written >= (1<<30)-(1<<20), "tmpfs failed before expected boundary")
		emit(map[string]any{"capacity_bytes": capacity, "written_bytes": written, "error": terminal.Error(), "source_unchanged": true, "root_write_denied": true})
	default:
		panic(fmt.Sprintf("unknown probe mode %q", os.Args[1]))
	}
}
