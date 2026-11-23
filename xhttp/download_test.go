package xhttp

import (
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/sagernet/quic-go/http3"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	aTLS "github.com/sagernet/sing/common/tls"
)

// Check the destination before connecting: a Host-routing regression must not
// perform DNS queries for the synthetic HTTP authorities used by these tests.
type destinationDialer struct{ address M.Socksaddr }

func (d destinationDialer) DialContext(ctx context.Context, network string, address M.Socksaddr) (net.Conn, error) {
	if address != d.address {
		return nil, fmt.Errorf("dial destination %s, want %s", address, d.address)
	}
	return N.SystemDialer.DialContext(ctx, network, address)
}

func (d destinationDialer) ListenPacket(ctx context.Context, address M.Socksaddr) (net.PacketConn, error) {
	return N.SystemDialer.ListenPacket(ctx, address)
}

func newHTTPTestEndpoint(t *testing.T, protocol string, handler http.Handler) (M.Socksaddr, aTLS.Config) {
	t.Helper()
	s := httptest.NewUnstartedServer(handler)
	if protocol == "http" {
		s.Start()
		t.Cleanup(s.Close)
		return M.SocksaddrFromNet(s.Listener.Addr()), nil
	}
	s.EnableHTTP2 = protocol == "h2"
	s.StartTLS()
	cfg := s.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	cfg.ServerName = "example.com"
	cfg.NextProtos = []string{protocol}
	if protocol != "h3" {
		t.Cleanup(s.Close)
		return M.SocksaddrFromNet(s.Listener.Addr()), &h1TLSConfig{config: cfg}
	}
	certificates := s.TLS.Certificates
	s.Close()
	listener, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &http3.Server{Handler: handler, TLSConfig: &tls.Config{Certificates: certificates}}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = server.Serve(listener)
	}()
	t.Cleanup(func() {
		_ = server.Close()
		_ = listener.Close()
		<-done
	})
	return M.SocksaddrFromNet(listener.LocalAddr()), &h1TLSConfig{config: cfg}
}

// Use independently routed endpoints, not a same-options sing-xhttp echo. The
// peer checks path, query, authority and session association on both legs.
func TestSeparateDownloadRoutes(t *testing.T) {
	for _, protocol := range []string{"http", "http/1.1", "h2", "h3"} {
		modes := []string{ModePacketUp, ModeStreamDown}
		if protocol == "h2" || protocol == "h3" {
			modes = append(modes, ModeStreamUp)
		}
		for _, mode := range modes {
			for _, separate := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/separate=%v", protocol, mode, separate), func(t *testing.T) {
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					payload := []byte("independent upload and download routes")
					type packet struct {
						session string
						data    []byte
					}
					upload := make(chan packet, 1)
					handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						path, query, host := "/upload/", "up=1", "up.test"
						if r.Method == http.MethodGet {
							path, query, host = "/download/", "down=1", "down.test"
						}
						if !strings.HasPrefix(r.URL.Path, path) || r.URL.RawQuery != query || r.Host != host {
							t.Errorf("misrouted %s %s host=%s", r.Method, r.RequestURI, r.Host)
							http.NotFound(w, r)
							return
						}
						if protocol != "http" && (r.TLS == nil || r.TLS.ServerName != "example.com" || r.TLS.NegotiatedProtocol != protocol) {
							t.Errorf("TLS state = %+v", r.TLS)
						}
						session := strings.TrimPrefix(r.URL.Path, path)
						if r.Method == http.MethodGet {
							select {
							case packet := <-upload:
								if packet.session != session {
									t.Errorf("GET session %q, upload %q", session, packet.session)
								}
								_, _ = w.Write(packet.data)
							case <-r.Context().Done():
							}
							return
						}
						if mode != ModeStreamUp {
							if !strings.HasSuffix(session, "/0") {
								t.Errorf("upload sequence: %s", session)
							}
							session = strings.TrimSuffix(session, "/0")
						}
						data := make([]byte, len(payload))
						if _, err := io.ReadFull(r.Body, data); err != nil {
							t.Errorf("upload: %v", err)
							return
						}
						upload <- packet{session, data}
						w.WriteHeader(http.StatusOK)
					})
					address, tlsConfig := newHTTPTestEndpoint(t, protocol, handler)
					dialer := destinationDialer{address}
					options := Options{Mode: mode, Host: "up.test", Path: "/upload?up=1", DownloadSettings: &DownloadConfig{Host: "down.test", Path: "/download?down=1"}}
					var client *Client
					var err error
					if separate {
						downloadAddress, downloadTLS := newHTTPTestEndpoint(t, protocol, handler)
						client, err = NewClientWithDownload(ctx, dialer, address, options, tlsConfig, destinationDialer{downloadAddress}, downloadAddress, downloadTLS)
					} else {
						client, err = NewClient(ctx, dialer, address, options, tlsConfig)
					}
					if err != nil {
						t.Fatal(err)
					}
					defer client.Close()
					conn, err := client.DialContext(ctx)
					if err != nil {
						t.Fatal(err)
					}
					defer conn.Close()
					if _, err = conn.Write(payload); err != nil {
						t.Fatal(err)
					}
					got := make([]byte, len(payload))
					if _, err = io.ReadFull(conn, got); err != nil || !bytes.Equal(got, payload) {
						t.Fatalf("download %q: %v", got, err)
					}
				})
			}
		}
	}
}

func TestCloseCancelsPendingDownload(t *testing.T) {
	for _, mode := range []string{ModePacketUp, ModeStreamDown, ModeStreamUp} {
		t.Run(mode, func(t *testing.T) {
			started, ended := make(chan struct{}), make(chan struct{})
			address, tlsConfig := newHTTPTestEndpoint(t, "h2", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					close(started)
					<-r.Context().Done()
					close(ended)
				} else {
					<-r.Context().Done()
				}
			}))
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			client, err := NewClient(ctx, N.SystemDialer, address, Options{Mode: mode}, tlsConfig)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			conn, err := client.DialContext(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal("no GET")
			}
			_ = conn.Close()
			select {
			case <-ended:
			case <-time.After(time.Second):
				t.Fatal("Close did not cancel GET before response headers")
			}
		})
	}
}
