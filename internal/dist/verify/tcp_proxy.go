package verify

import (
	"errors"
	"io"
	"math/rand"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// DirectionFault controls fault injection on one direction of a proxied TCP connection.
type DirectionFault int

const (
	// DirNormal forwards bytes normally (subject to configured latency/jitter).
	DirNormal DirectionFault = iota
	// DirBlackhole reads and silently discards bytes while keeping the TCP
	// connection open. This forces callers to rely on readTimeout/writeTimeout.
	DirBlackhole
	// DirDrop immediately half-closes (FIN) the write side of the destination
	// connection in that direction, breaking only that direction of traffic.
	DirDrop
)

// TCPProxyPolicy configures live fault injection on TCPFaultProxy.
type TCPProxyPolicy struct {
	ClientToServer DirectionFault
	ServerToClient DirectionFault
	RejectNew      bool
	BaseLatency    time.Duration
	LatencyJitter  time.Duration
}

// ProxyEvent records a fault policy transition for experiment timelines.
type ProxyEvent struct {
	At     time.Time      `json:"at"`
	Action string         `json:"action"`
	Policy TCPProxyPolicy `json:"policy"`
}

type proxiedConn struct {
	client   net.Conn
	upstream net.Conn
}

// TCPFaultProxy is an in-process programmable Go TCP proxy for E2 network
// partition testing: full disconnect, unidirectional cut (Client->Server or
// Server->Client), blackhole drop, and fixed/random latency injection.
type TCPFaultProxy struct {
	targetAddr string
	listener   net.Listener

	mu     sync.RWMutex
	policy TCPProxyPolicy
	conns  map[*proxiedConn]struct{}
	events []ProxyEvent
	rng    *rand.Rand
	closed atomic.Bool

	done chan struct{}
	wg   sync.WaitGroup
}

// NewTCPFaultProxy starts listening on 127.0.0.1:0 and forwarding to targetAddr.
func NewTCPFaultProxy(targetAddr string) (*TCPFaultProxy, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	p := &TCPFaultProxy{
		targetAddr: targetAddr,
		listener:   ln,
		conns:      make(map[*proxiedConn]struct{}),
		rng:        rand.New(rand.NewSource(time.Now().UnixNano())),
		done:       make(chan struct{}),
	}
	p.wg.Add(1)
	go p.acceptLoop()
	return p, nil
}

// Addr returns the local listen address (host:port) that clients/workers dial.
func (p *TCPFaultProxy) Addr() string { return p.listener.Addr().String() }

// Close stops accepting new connections and forcefully closes all active tunnels.
func (p *TCPFaultProxy) Close() error {
	if !p.closed.CompareAndSwap(false, true) {
		return nil
	}
	close(p.done)
	err := p.listener.Close()
	p.DisconnectActive()
	p.wg.Wait()
	return err
}

// SetPolicy updates the fault policy live and applies DirDrop transitions
// immediately to active connections.
func (p *TCPFaultProxy) SetPolicy(policy TCPProxyPolicy) {
	p.mu.Lock()
	p.policy = policy
	p.events = append(p.events, ProxyEvent{At: time.Now().UTC(), Action: "set_policy", Policy: policy})
	active := make([]*proxiedConn, 0, len(p.conns))
	for c := range p.conns {
		active = append(active, c)
	}
	p.mu.Unlock()

	for _, c := range active {
		if policy.ClientToServer == DirDrop {
			closeWrite(c.upstream)
		}
		if policy.ServerToClient == DirDrop {
			closeWrite(c.client)
		}
	}
}

// Restore clears all fault injections and restores normal bidirectional forwarding.
func (p *TCPFaultProxy) Restore() {
	p.SetPolicy(TCPProxyPolicy{})
}

// FullDisconnect immediately closes all active connections and rejects new dials.
func (p *TCPFaultProxy) FullDisconnect() {
	p.SetPolicy(TCPProxyPolicy{RejectNew: true})
	p.DisconnectActive()
}

// Blackhole silently drops all traffic in both directions while keeping sockets open.
func (p *TCPFaultProxy) Blackhole() {
	p.SetPolicy(TCPProxyPolicy{
		ClientToServer: DirBlackhole,
		ServerToClient: DirBlackhole,
	})
}

// CutServerToClient enables unidirectional failure where client->server traffic
// still reaches upstream (e.g. MySQL commits a write), while server->client
// responses are either blackholed (blackhole=true) or half-closed (blackhole=false).
func (p *TCPFaultProxy) CutServerToClient(blackhole bool) {
	fault := DirDrop
	if blackhole {
		fault = DirBlackhole
	}
	p.SetPolicy(TCPProxyPolicy{
		ClientToServer: DirNormal,
		ServerToClient: fault,
	})
}

// CutClientToServer enables unidirectional failure where client->server traffic
// is blackholed or half-closed while server->client remains open.
func (p *TCPFaultProxy) CutClientToServer(blackhole bool) {
	fault := DirDrop
	if blackhole {
		fault = DirBlackhole
	}
	p.SetPolicy(TCPProxyPolicy{
		ClientToServer: fault,
		ServerToClient: DirNormal,
	})
}

// SetLatency injects fixed base latency plus uniform random jitter [0, jitter).
func (p *TCPFaultProxy) SetLatency(base, jitter time.Duration) {
	p.mu.Lock()
	pol := p.policy
	pol.BaseLatency = base
	pol.LatencyJitter = jitter
	p.mu.Unlock()
	p.SetPolicy(pol)
}

// DisconnectActive forcefully closes all currently open connections.
func (p *TCPFaultProxy) DisconnectActive() {
	p.mu.Lock()
	active := make([]*proxiedConn, 0, len(p.conns))
	for c := range p.conns {
		active = append(active, c)
	}
	p.events = append(p.events, ProxyEvent{At: time.Now().UTC(), Action: "disconnect_active", Policy: p.policy})
	p.mu.Unlock()

	for _, c := range active {
		_ = c.client.Close()
		_ = c.upstream.Close()
	}
}

// ActiveConnections returns the number of currently active proxied connections.
func (p *TCPFaultProxy) ActiveConnections() int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return len(p.conns)
}

// Events returns a snapshot of recorded fault transitions.
func (p *TCPFaultProxy) Events() []ProxyEvent {
	p.mu.RLock()
	defer p.mu.RUnlock()
	out := make([]ProxyEvent, len(p.events))
	copy(out, p.events)
	return out
}

func (p *TCPFaultProxy) currentPolicy() (TCPProxyPolicy, time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	pol := p.policy
	delay := pol.BaseLatency
	if pol.LatencyJitter > 0 {
		delay += time.Duration(p.rng.Int63n(int64(pol.LatencyJitter)))
	}
	return pol, delay
}

func (p *TCPFaultProxy) acceptLoop() {
	defer p.wg.Done()
	for {
		clientConn, err := p.listener.Accept()
		if err != nil {
			if p.closed.Load() || errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		p.mu.RLock()
		reject := p.policy.RejectNew
		p.mu.RUnlock()
		if reject {
			_ = clientConn.Close()
			continue
		}
		upstreamConn, err := net.DialTimeout("tcp", p.targetAddr, 5*time.Second)
		if err != nil {
			_ = clientConn.Close()
			continue
		}
		pc := &proxiedConn{client: clientConn, upstream: upstreamConn}
		p.mu.Lock()
		p.conns[pc] = struct{}{}
		pol := p.policy
		p.mu.Unlock()

		// Apply existing one-way drops to newly accepted connections as well.
		if pol.ClientToServer == DirDrop {
			closeWrite(upstreamConn)
		}
		if pol.ServerToClient == DirDrop {
			closeWrite(clientConn)
		}

		p.wg.Add(1)
		go p.handleConn(pc)
	}
}

func (p *TCPFaultProxy) handleConn(pc *proxiedConn) {
	defer p.wg.Done()
	defer func() {
		_ = pc.client.Close()
		_ = pc.upstream.Close()
		p.mu.Lock()
		delete(p.conns, pc)
		p.mu.Unlock()
	}()

	var dirWG sync.WaitGroup
	dirWG.Add(2)
	go func() {
		defer dirWG.Done()
		p.forward(pc.client, pc.upstream, true)
	}()
	go func() {
		defer dirWG.Done()
		p.forward(pc.upstream, pc.client, false)
	}()
	dirWG.Wait()
}

func (p *TCPFaultProxy) forward(src, dst net.Conn, clientToServer bool) {
	buf := make([]byte, 32*1024)
	for {
		n, readErr := src.Read(buf)
		if n > 0 {
			pol, delay := p.currentPolicy()
			dirFault := pol.ServerToClient
			if clientToServer {
				dirFault = pol.ClientToServer
			}
			switch dirFault {
			case DirDrop:
				closeWrite(dst)
				return
			case DirBlackhole:
				// Discard bytes silently without forwarding or closing.
			case DirNormal:
				if delay > 0 {
					timer := time.NewTimer(delay)
					select {
					case <-timer.C:
					case <-p.done:
						timer.Stop()
						return
					}
				}
				if err := writeAll(dst, buf[:n]); err != nil {
					return
				}
			}
		}
		if readErr != nil {
			if !errors.Is(readErr, io.EOF) {
				// Propagate abrupt close.
				_ = dst.Close()
				return
			}
			closeWrite(dst)
			return
		}
	}
}

func writeAll(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if err != nil {
			return err
		}
		data = data[n:]
	}
	return nil
}

func closeWrite(c net.Conn) {
	if tcp, ok := c.(*net.TCPConn); ok {
		_ = tcp.CloseWrite()
		return
	}
	_ = c.Close()
}
