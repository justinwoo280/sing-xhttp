package xhttp

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"
)

func TestHTTP1PendingUploadStops(t *testing.T) {
	for _, action := range []string{"cancel", "close", "reset"} {
		t.Run(action, func(t *testing.T) {
			started, release := make(chan struct{}), make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				close(started)
				<-release
			}))
			defer server.Close()
			defer close(release)
			dialer := &h1TrackingDialer{}
			defer dialer.close()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			client, err := NewClient(ctx, dialer, M.SocksaddrFromNet(server.Listener.Addr()), Options{Mode: ModePacketUp}, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			request, err := client.up.newRequest(ctx, http.MethodPost, "session", "0", strings.NewReader("payload"))
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- client.up.h1Pool.sendH1Request(ctx, request) }()
			select {
			case <-started:
			case <-time.After(time.Second):
				t.Fatal("no upload")
			}
			switch action {
			case "cancel":
				cancel()
			case "close":
				_ = client.Close()
			case "reset":
				_ = client.Reset()
			}
			select {
			case err := <-done:
				if err == nil {
					t.Fatal("pending upload succeeded after shutdown")
				}
				if action == "cancel" && !errors.Is(err, context.Canceled) {
					t.Fatalf("cancellation error: %v", err)
				}
			case <-time.After(time.Second):
				t.Fatal("raw upload I/O did not stop")
			}
			for _, conn := range dialer.snapshot() {
				if !conn.closed.Load() {
					t.Fatal("pending socket was not closed")
				}
			}
		})
	}
}

func TestHTTP1PoolResetAndClose(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	dialer := &h1TrackingDialer{}
	defer dialer.close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	client, err := NewClient(ctx, dialer, M.SocksaddrFromNet(server.Listener.Addr()), Options{Mode: ModePacketUp}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	send := func() {
		t.Helper()
		request, err := client.up.newRequest(ctx, http.MethodPost, "session", "0", strings.NewReader("payload"))
		if err != nil {
			t.Fatal(err)
		}
		if err = client.up.h1Pool.sendH1Request(ctx, request); err != nil {
			t.Fatal(err)
		}
	}
	send()
	send()
	if len(dialer.snapshot()) != 1 {
		t.Fatal("idle connection not reused")
	}
	if err := client.Reset(); err != nil {
		t.Fatal(err)
	}
	if !dialer.snapshot()[0].closed.Load() {
		t.Fatal("Reset left old socket open")
	}
	send()
	if len(dialer.snapshot()) != 2 {
		t.Fatal("Reset did not create a fresh upload connection")
	}
	_ = client.Close()
	for _, conn := range dialer.snapshot() {
		if !conn.closed.Load() {
			t.Fatal("Close left idle socket open")
		}
	}
	if _, err := client.DialContext(ctx); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Dial after Close: %v", err)
	}
}

func TestHTTP1PoolCloseCancelsDial(t *testing.T) {
	started := make(chan struct{})
	pool := newH1ConnPool(func(ctx context.Context) (net.Conn, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	defer pool.close()
	request, _ := http.NewRequest(http.MethodPost, "http://front.test/xhttp/session/0", strings.NewReader("payload"))
	done := make(chan error, 1)
	go func() { done <- pool.sendH1Request(context.Background(), request) }()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("no dial")
	}
	pool.close()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("dial succeeded after Close")
		}
	case <-time.After(time.Second):
		t.Fatal("Close did not cancel pending dial")
	}
}

func TestHTTP1ResetDoesNotRecycleOldLease(t *testing.T) {
	var peers []net.Conn
	pool := newH1ConnPool(func(context.Context) (net.Conn, error) {
		client, peer := net.Pipe()
		peers = append(peers, peer)
		return client, nil
	})
	defer pool.close()
	defer func() {
		for _, peer := range peers {
			_ = peer.Close()
		}
	}()
	old, _, err := pool.get(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	pool.reset()
	// Simulate a response finishing just before reset, with its successful
	// lease return delayed until after reset has discarded the old pool.
	pool.put(old, true)
	next, fresh, err := pool.get(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if next == old || !fresh || len(peers) != 2 {
		t.Fatal("old socket re-entered the reset pool")
	}
	pool.put(next, true)
}
