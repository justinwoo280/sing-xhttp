package xhttp

import (
	"bytes"
	"context"
	stdtls "crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"
	aTLS "github.com/sagernet/sing/common/tls"
)

type h1TLSConfig struct {
	config  *stdtls.Config
	timeout time.Duration
}

func (c *h1TLSConfig) ServerName() string                  { return c.config.ServerName }
func (c *h1TLSConfig) SetServerName(name string)           { c.config.ServerName = name }
func (c *h1TLSConfig) NextProtos() []string                { return c.config.NextProtos }
func (c *h1TLSConfig) SetNextProtos(protos []string)       { c.config.NextProtos = protos }
func (c *h1TLSConfig) HandshakeTimeout() time.Duration     { return c.timeout }
func (c *h1TLSConfig) SetHandshakeTimeout(d time.Duration) { c.timeout = d }
func (c *h1TLSConfig) STDConfig() (*stdtls.Config, error)  { return c.config.Clone(), nil }
func (c *h1TLSConfig) Client(conn net.Conn) (aTLS.Conn, error) {
	return stdtls.Client(conn, c.config.Clone()), nil
}
func (c *h1TLSConfig) Clone() aTLS.Config {
	return &h1TLSConfig{config: c.config.Clone(), timeout: c.timeout}
}

type h1TrackedConn struct {
	net.Conn
	mu     sync.Mutex
	prefix []byte
	closed atomic.Bool
}

func (c *h1TrackedConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	if len(c.prefix) == 0 && len(p) > 0 {
		c.prefix = bytes.Clone(p[:min(5, len(p))])
	}
	c.mu.Unlock()
	return c.Conn.Write(p)
}

func (c *h1TrackedConn) Close() error {
	c.closed.Store(true)
	return c.Conn.Close()
}

type h1TrackingDialer struct {
	mu    sync.Mutex
	conns []*h1TrackedConn
}

func (d *h1TrackingDialer) DialContext(ctx context.Context, network string, addr M.Socksaddr) (net.Conn, error) {
	conn, err := (&net.Dialer{}).DialContext(ctx, network, addr.String())
	if err != nil {
		return nil, err
	}
	tracked := &h1TrackedConn{Conn: conn}
	d.mu.Lock()
	d.conns = append(d.conns, tracked)
	d.mu.Unlock()
	return tracked, nil
}

func (*h1TrackingDialer) ListenPacket(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return nil, errors.New("unexpected UDP dial")
}

func (d *h1TrackingDialer) snapshot() []*h1TrackedConn {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]*h1TrackedConn(nil), d.conns...)
}

func (d *h1TrackingDialer) close() {
	for _, conn := range d.snapshot() {
		_ = conn.Close()
	}
}

// Exercise the actual download transport and upload pool independently so a
// download failure cannot hide an upload connection that skips TLS.
func h1Request(ctx context.Context, client *Client, upload bool) error {
	method, path := http.MethodGet, "/download"
	if upload {
		method, path = http.MethodPost, "/upload"
	}
	u := client.up.requestURL
	u.Path = path
	req, err := http.NewRequestWithContext(ctx, method, u.String(), strings.NewReader("payload"))
	if err != nil {
		return err
	}
	req.Host = "front.test"
	if upload {
		return client.up.h1Pool.sendH1Request(ctx, req)
	}
	transport := client.down.xmux.Pick().conn.transport
	resp, err := transport.RoundTrip(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, err = io.Copy(io.Discard, resp.Body)
	if err == nil && resp.StatusCode != http.StatusOK {
		err = fmt.Errorf("download status: %s", resp.Status)
	}
	return err
}

func TestHTTP1TLSAndPlaintext(t *testing.T) {
	for _, version := range []uint16{0, stdtls.VersionTLS12, stdtls.VersionTLS13} {
		t.Run(fmt.Sprintf("TLS_%x", version), func(t *testing.T) {
			var downloads, uploads atomic.Int32
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Proto != "HTTP/1.1" || r.Host != "front.test" {
					t.Errorf("request protocol/authority = %s / %s", r.Proto, r.Host)
				}
				if version != 0 {
					if r.TLS == nil || r.TLS.Version != version || r.TLS.ServerName != "example.com" || r.TLS.NegotiatedProtocol != "http/1.1" {
						t.Errorf("unexpected TLS state: %+v", r.TLS)
					}
				} else if r.TLS != nil {
					t.Error("plaintext endpoint received TLS")
				}
				if r.Method == http.MethodPost {
					uploads.Add(1)
				} else {
					downloads.Add(1)
				}
				data, err := io.ReadAll(r.Body)
				if err != nil || string(data) != "payload" {
					t.Errorf("body = %q, %v", data, err)
				}
				_, _ = io.WriteString(w, "ok")
			}))
			var config aTLS.Config
			if version == 0 {
				server.Start()
			} else {
				server.TLS = &stdtls.Config{MinVersion: version, MaxVersion: version, NextProtos: []string{"http/1.1"}}
				server.StartTLS()
				cfg := server.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
				cfg.ServerName, cfg.NextProtos = "example.com", []string{"http/1.1"}
				config = &h1TLSConfig{config: cfg}
			}
			defer server.Close()
			dialer := &h1TrackingDialer{}
			defer dialer.close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			client, err := NewClient(ctx, dialer, M.SocksaddrFromNet(server.Listener.Addr()), Options{Mode: ModePacketUp}, config)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			for _, upload := range []bool{false, true, true} {
				if err := h1Request(ctx, client, upload); err != nil {
					t.Fatalf("upload=%v: %v", upload, err)
				}
			}
			if downloads.Load() != 1 || uploads.Load() != 2 {
				t.Fatalf("downloads=%d uploads=%d", downloads.Load(), uploads.Load())
			}
			for _, conn := range dialer.snapshot() {
				conn.mu.Lock()
				prefix := bytes.Clone(conn.prefix)
				conn.mu.Unlock()
				if version != 0 && (len(prefix) < 3 || prefix[0] != 0x16 || prefix[1] != 0x03) {
					t.Fatalf("HTTP sent before TLS: %x", prefix)
				}
				if version == 0 && !bytes.HasPrefix(prefix, []byte("GET ")) && !bytes.HasPrefix(prefix, []byte("POST ")) {
					t.Fatalf("unexpected plaintext prefix: %x", prefix)
				}
			}
		})
	}
}

func TestHTTP1TLSCertificateFailureClosesConnection(t *testing.T) {
	for _, upload := range []bool{false, true} {
		for _, failure := range []string{"untrusted", "hostname"} {
			t.Run(fmt.Sprintf("upload=%v/%s", upload, failure), func(t *testing.T) {
				var requests atomic.Int32
				server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					requests.Add(1)
					w.WriteHeader(http.StatusOK)
				}))
				defer server.Close()
				cfg := server.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
				cfg.ServerName, cfg.NextProtos = "example.com", []string{"http/1.1"}
				if failure == "hostname" {
					cfg.ServerName = "wrong.example"
				} else {
					cfg.RootCAs = x509.NewCertPool()
				}
				dialer := &h1TrackingDialer{}
				defer dialer.close()
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				client, err := NewClient(ctx, dialer, M.SocksaddrFromNet(server.Listener.Addr()), Options{Mode: ModePacketUp}, &h1TLSConfig{config: cfg})
				if err != nil {
					t.Fatal(err)
				}
				defer client.Close()
				err = h1Request(ctx, client, upload)
				var certErr *stdtls.CertificateVerificationError
				if !errors.As(err, &certErr) {
					t.Fatalf("expected certificate verification failure, got %v", err)
				}
				if requests.Load() != 0 {
					t.Fatal("HTTP request reached server after failed certificate verification")
				}
				conns := dialer.snapshot()
				if len(conns) != 1 || !conns[0].closed.Load() {
					t.Fatal("failed handshake did not close the dialed connection")
				}
			})
		}
	}
}

func TestHTTP1TLSHandshakeTimeout(t *testing.T) {
	for _, upload := range []bool{false, true} {
		t.Run(fmt.Sprintf("upload=%v", upload), func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			closed := make(chan struct{})
			go func() {
				defer close(closed)
				conn, err := listener.Accept()
				if err == nil {
					defer conn.Close()
					_, _ = io.Copy(io.Discard, conn) // Never send a ServerHello.
				}
			}()
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			dialer := &h1TrackingDialer{}
			defer dialer.close()
			config := &h1TLSConfig{config: &stdtls.Config{ServerName: "example.com", NextProtos: []string{"http/1.1"}}, timeout: 50 * time.Millisecond}
			client, err := NewClient(ctx, dialer, M.SocksaddrFromNet(listener.Addr()), Options{Mode: ModePacketUp}, config)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			done := make(chan error, 1)
			go func() { done <- h1Request(ctx, client, upload) }()
			select {
			case err = <-done:
			case <-ctx.Done():
				dialer.close()
				t.Fatal("TLS handshake timeout was not respected")
			}
			if !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
				t.Fatalf("TLS handshake timeout was not respected: %v (outer context: %v)", err, ctx.Err())
			}
			select {
			case <-closed:
			case <-ctx.Done():
				t.Fatal("timed-out handshake connection remained open")
			}
			conns := dialer.snapshot()
			if len(conns) != 1 || !conns[0].closed.Load() {
				t.Fatal("timed-out handshake connection was not closed")
			}
		})
	}
}
