package xhttp

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
)

// H1Conn wraps a raw net.Conn for HTTP/1.1 request/response cycling.
// It buffers the reader side for http.ReadResponse. The pool returns a socket
// to its idle list only after its response has been completely consumed.
//
// This mirrors Xray's splithttp/h1_conn.go: Go's net/http client buffers
// chunked request bodies and has buggy KeepAlive behavior with custom dial
// contexts, so for HTTP/1.1 we serialize the entire request and write it
// raw, then read the response with http.ReadResponse.
type H1Conn struct {
	UnreadedResponsesCount int
	RespBufReader          *bufio.Reader
	conn                   net.Conn
	writeMu                sync.Mutex
}

func NewH1Conn(conn net.Conn) *H1Conn {
	return &H1Conn{
		RespBufReader: bufio.NewReader(conn),
		conn:          conn,
	}
}

func (c *H1Conn) Write(b []byte) (int, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return c.conn.Write(b)
}

func (c *H1Conn) Read(b []byte) (int, error) {
	return c.RespBufReader.Read(b)
}

func (c *H1Conn) Close() error {
	return c.conn.Close()
}

// h1ConnPool manages a pool of H1Conn for HTTP/1.1 uploads.
type h1ConnPool struct {
	mu     sync.Mutex
	idle   []*H1Conn
	conns  map[*H1Conn]struct{}
	closed bool
	ctx    context.Context
	cancel context.CancelFunc
	dial   func(context.Context) (net.Conn, error)
}

func newH1ConnPool(dial func(context.Context) (net.Conn, error)) *h1ConnPool {
	ctx, cancel := context.WithCancel(context.Background())
	return &h1ConnPool{
		dial:   dial,
		conns:  make(map[*H1Conn]struct{}),
		ctx:    ctx,
		cancel: cancel,
	}
}

// sendH1Request serializes req, writes it over a pooled or fresh H1Conn,
// reads the response, and returns the connection to the pool.
func (p *h1ConnPool) sendH1Request(ctx context.Context, req *http.Request) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	p.mu.Lock()
	poolCtx, closed := p.ctx, p.closed
	p.mu.Unlock()
	if closed {
		return net.ErrClosed
	}
	callerCtx := ctx
	ctx, cancel := context.WithCancel(ctx)
	stopPool := context.AfterFunc(poolCtx, cancel)
	defer stopPool()
	defer cancel()
	buf := &bytes.Buffer{}
	buf.Grow(512 + int(req.ContentLength))
	if err := req.Write(buf); err != nil {
		return err
	}
	reqBytes := buf.Bytes()

	for {
		hc, isNew, err := p.get(ctx)
		if err != nil {
			return err
		}

		// Raw socket I/O does not observe Request.Context. Interrupt both a
		// blocked write and a pending response, and join the callback before
		// making this socket available to another request.
		cancelled := make(chan struct{})
		stop := context.AfterFunc(ctx, func() {
			_ = hc.Close()
			close(cancelled)
		})
		reusable, err := hc.exchange(req, reqBytes)
		if !stop() {
			<-cancelled
		}
		if callerCtx.Err() != nil {
			err = callerCtx.Err()
		} else if poolCtx.Err() != nil {
			err = net.ErrClosed
		}
		p.put(hc, reusable && err == nil)
		var statusErr *h1StatusError
		if err == nil || isNew || ctx.Err() != nil || poolCtx.Err() != nil || errors.As(err, &statusErr) {
			return err
		}
		// A server may have closed an idle keep-alive socket. Retry the same
		// sequence on a new connection; the peer discards duplicate sequences.
	}
}

type h1StatusError struct{ code int }

func (e *h1StatusError) Error() string { return fmt.Sprintf("got non-200 response: %d", e.code) }

func (c *H1Conn) exchange(req *http.Request, data []byte) (bool, error) {
	if err := writeAll(c, data); err != nil {
		return false, err
	}
	c.UnreadedResponsesCount++
	resp, err := http.ReadResponse(c.RespBufReader, req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_ = c.Close()
		return false, &h1StatusError{resp.StatusCode}
	}
	if _, err = io.Copy(io.Discard, resp.Body); err != nil {
		return false, err
	}
	c.UnreadedResponsesCount--
	return !resp.Close, nil
}

func (p *h1ConnPool) get(ctx context.Context) (*H1Conn, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, false, net.ErrClosed
	}
	if n := len(p.idle); n > 0 {
		conn := p.idle[n-1]
		p.idle[n-1] = nil
		p.idle = p.idle[:n-1]
		p.mu.Unlock()
		return conn, false, nil
	}
	p.mu.Unlock()

	// sendH1Request's context also observes pool shutdown/reset, including
	// dials that have not returned a socket yet.
	conn, err := p.dial(ctx)
	if err != nil {
		return nil, true, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || ctx.Err() != nil {
		_ = conn.Close()
		if err := ctx.Err(); err != nil {
			return nil, true, err
		}
		return nil, true, net.ErrClosed
	}
	hc := NewH1Conn(conn)
	p.conns[hc] = struct{}{}
	return hc, true, nil
}

func (p *h1ConnPool) put(conn *H1Conn, reusable bool) {
	p.mu.Lock()
	// Reset can run after the request's cancellation check but before put.
	// An old lease must never enter the new generation's idle list.
	_, tracked := p.conns[conn]
	if !p.closed && tracked && reusable {
		p.idle = append(p.idle, conn)
		p.mu.Unlock()
		return
	}
	delete(p.conns, conn)
	p.mu.Unlock()
	_ = conn.Close()
}

func (p *h1ConnPool) close() {
	p.resetOrClose(true)
}

func (p *h1ConnPool) reset() {
	p.resetOrClose(false)
}

func (p *h1ConnPool) resetOrClose(closePool bool) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = closePool
	p.cancel()
	if !closePool {
		p.ctx, p.cancel = context.WithCancel(context.Background())
	}
	conns := p.conns
	p.conns = make(map[*H1Conn]struct{})
	p.idle = nil
	p.mu.Unlock()
	for conn := range conns {
		_ = conn.Close()
	}
}
