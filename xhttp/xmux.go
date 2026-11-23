package xhttp

import (
	cryptoRand "crypto/rand"
	"math"
	"math/big"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// xmuxConn is a single pooled HTTP transport. It is the unit the XmuxManager
// hands out: when picked, all of a session's GET + POSTs go through this
// transport's RoundTripper, which is backed by its own TCP/TLS session(s).
type xmuxConn struct {
	transport http.RoundTripper
	closed    atomic.Bool
}

// IsClosed reports whether this xmuxConn has been retired. A retired conn
// is dropped from the pool on the next Pick.
func (x *xmuxConn) IsClosed() bool { return x.closed.Load() }

// Close marks the conn retired and calls CloseIdleConnections on the
// underlying transport (releasing any pooled sockets).
func (x *xmuxConn) Close() {
	if x.closed.Swap(true) {
		return
	}
	x.closeIdle()
}

func (x *xmuxConn) closeIdle() {
	if ci, ok := x.transport.(interface{ CloseIdleConnections() }); ok {
		ci.CloseIdleConnections()
	}
}

// xmuxClient wraps a pooled conn with the bookkeeping needed for the
// concurrency / reuse / time / request-count limits.
type xmuxClient struct {
	conn         *xmuxConn
	openUsage    atomic.Int32 // currently-in-flight sessions
	leftUsage    int32        // remaining Pick() returns; -1 = unlimited (protected by manager mu)
	leftRequests atomic.Int32 // remaining sessions before retirement; MaxInt32 = unlimited
	unreusableAt time.Time    // zero = never expire
}

func (x *xmuxClient) release() {
	if x.openUsage.Add(-1) == 0 && x.conn.IsClosed() {
		x.conn.closeIdle()
	}
}

// packetXmuxUsage owns one session reference to each distinct transport it is
// using. The download stays on its original connection when the upload rotates.
// Close can race with rotation, so the handoff and final release share a lock.
type packetXmuxUsage struct {
	mu       sync.Mutex
	up, down *xmuxClient
	closed   bool
}

func (u *packetXmuxUsage) upload() *xmuxClient {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		return nil
	}
	return u.up
}

func (u *packetXmuxUsage) rotate(manager *xmuxManager) *xmuxClient {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		return nil
	}
	next := manager.Pick()
	if next != u.up && next != u.down {
		next.openUsage.Add(1)
	}
	if u.up != next && u.up != u.down {
		u.up.release()
	}
	u.up = next
	return next
}

func (u *packetXmuxUsage) close() {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		return
	}
	u.closed = true
	u.up.release()
	if u.down != u.up {
		u.down.release()
	}
}

// xmuxManager picks an xmuxClient per session, creating new connections up
// to MaxConnections and retiring them when their limits are exhausted.
type xmuxManager struct {
	mu          sync.Mutex
	config      XmuxConfig
	concurrency int32 // realized from config.MaxConcurrency for this manager's lifetime
	connections int32 // realized from config.MaxConnections
	newConn     func() *xmuxConn
	clients     []*xmuxClient
}

func newXmuxManager(cfg XmuxConfig, newConn func() *xmuxConn) *xmuxManager {
	return &xmuxManager{
		config:      cfg,
		concurrency: rangeRand(orZero(cfg.MaxConcurrency)),
		connections: rangeRand(orZero(cfg.MaxConnections)),
		newConn:     newConn,
		clients:     make([]*xmuxClient, 0),
	}
}

func orZero(r *Range) Range {
	if r == nil {
		return Range{}
	}
	return *r
}

func (m *xmuxManager) newClient() *xmuxClient {
	c := &xmuxClient{
		conn:      m.newConn(),
		leftUsage: -1,
	}
	if x := rangeRand(orZero(m.config.CMaxReuseTimes)); x > 0 {
		c.leftUsage = x - 1
	}
	c.leftRequests.Store(math.MaxInt32)
	if x := rangeRand(orZero(m.config.HMaxRequestTimes)); x > 0 {
		c.leftRequests.Store(x)
	}
	if x := rangeRand(orZero(m.config.HMaxReusableSecs)); x > 0 {
		c.unreusableAt = time.Now().Add(time.Duration(x) * time.Second)
	}
	m.clients = append(m.clients, c)
	return c
}

// Pick returns the xmuxClient that should serve the next session. Caller must
// .openUsage.Add(1) before use and .openUsage.Add(-1) when done; the caller
// is also responsible for decrementing .leftRequests once per session.
func (m *xmuxManager) Pick() *xmuxClient {
	m.mu.Lock()
	defer m.mu.Unlock()

	// Sweep dead clients.
	for i := 0; i < len(m.clients); {
		c := m.clients[i]
		retired := c.conn.IsClosed() ||
			c.leftUsage == 0 ||
			c.leftRequests.Load() <= 0 ||
			(!c.unreusableAt.IsZero() && time.Now().After(c.unreusableAt))
		if retired {
			c.conn.Close()
			m.clients = append(m.clients[:i], m.clients[i+1:]...)
			continue
		}
		i++
	}

	// Empty pool: spawn one.
	if len(m.clients) == 0 {
		return m.newClient()
	}
	// Below cap: spawn another.
	if m.connections > 0 && len(m.clients) < int(m.connections) {
		return m.newClient()
	}

	// Filter by concurrency budget.
	var candidates []*xmuxClient
	if m.concurrency > 0 {
		for _, c := range m.clients {
			if c.openUsage.Load() < m.concurrency {
				candidates = append(candidates, c)
			}
		}
	} else {
		candidates = m.clients
	}

	// All saturated: spawn a fresh client even past MaxConnections.
	if len(candidates) == 0 {
		return m.newClient()
	}

	idx := randIndex(len(candidates))
	picked := candidates[idx]
	if picked.leftUsage > 0 {
		picked.leftUsage--
	}
	return picked
}

// Close retires all pooled connections.
func (m *xmuxManager) Close() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, c := range m.clients {
		c.conn.Close()
	}
	m.clients = nil
}

func randIndex(n int) int {
	if n <= 1 {
		return 0
	}
	v, err := cryptoRand.Int(cryptoRand.Reader, big.NewInt(int64(n)))
	if err != nil {
		return 0
	}
	return int(v.Int64())
}
