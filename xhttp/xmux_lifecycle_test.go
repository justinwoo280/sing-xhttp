package xhttp

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	N "github.com/sagernet/sing/common/network"
)

func TestPacketXMUXRotationReleasesUsage(t *testing.T) {
	for _, separate := range []bool{false, true} {
		t.Run(fmt.Sprintf("separate=%v", separate), func(t *testing.T) {
			posts := make(chan struct{}, 4)
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					w.WriteHeader(http.StatusOK)
					w.(http.Flusher).Flush()
					<-r.Context().Done()
					return
				}
				_, _ = io.Copy(io.Discard, r.Body)
				w.WriteHeader(http.StatusOK)
				posts <- struct{}{}
			})
			address, tlsConfig := newHTTPTestEndpoint(t, "h2", handler)
			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
			defer cancel()
			opts := Options{Mode: ModePacketUp, Path: "/xhttp", Xmux: &XmuxConfig{HMaxRequestTimes: &Range{From: 1, To: 1}, MaxConcurrency: &Range{From: 1, To: 1}}}
			var client *Client
			var err error
			if separate {
				dlAddress, dlTLS := newHTTPTestEndpoint(t, "h2", handler)
				client, err = NewClientWithDownload(ctx, N.SystemDialer, address, opts, tlsConfig, N.SystemDialer, dlAddress, dlTLS)
			} else {
				client, err = NewClient(ctx, N.SystemDialer, address, opts, tlsConfig)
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
			all := make(map[*xmuxClient]bool)
			collect := func() {
				for _, manager := range []*xmuxManager{client.up.xmux, client.down.xmux} {
					manager.mu.Lock()
					for _, xc := range manager.clients {
						all[xc] = true
					}
					manager.mu.Unlock()
				}
			}
			collect()
			client.down.xmux.mu.Lock()
			down := client.down.xmux.clients[0]
			client.down.xmux.mu.Unlock()
			for range 3 {
				if _, err = conn.Write([]byte("rotate")); err != nil {
					t.Fatal(err)
				}
				select {
				case <-posts:
				case <-ctx.Done():
					t.Fatal("no upload")
				}
				collect()
				if down.openUsage.Load() != 1 {
					t.Fatalf("download reference lost during upload rotation: %d", down.openUsage.Load())
				}
			}
			_ = conn.Close()
			for xc := range all {
				if got := xc.openUsage.Load(); got != 0 {
					t.Errorf("unreleased/negative usage: %d", got)
				}
			}
		})
	}
}

func TestPacketXMUXCloseRacesRotation(t *testing.T) {
	for range 100 {
		manager := newXmuxManager(XmuxConfig{CMaxReuseTimes: &Range{From: 1, To: 1}}, func() *xmuxConn {
			return &xmuxConn{transport: http.DefaultTransport}
		})
		first := manager.Pick()
		first.openUsage.Add(1)
		usage := &packetXmuxUsage{up: first, down: first}
		var rotated *xmuxClient
		var wg sync.WaitGroup
		wg.Go(func() { rotated = usage.rotate(manager) })
		wg.Go(usage.close)
		wg.Wait()
		usage.close()
		if first.openUsage.Load() != 0 || rotated != nil && rotated.openUsage.Load() != 0 {
			t.Fatal("reference leaked during concurrent rotation/close")
		}
		manager.Close()
	}
}
