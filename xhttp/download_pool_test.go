package xhttp

import (
	"context"
	"crypto/tls"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/sagernet/sing/common/json/badoption"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"

	"golang.org/x/net/http2"
)

func TestDownloadXMUXOverride(t *testing.T) {
	address := M.ParseSocksaddr("127.0.0.1:443")
	for _, test := range []struct {
		name         string
		download     *DownloadConfig
		separate     bool
		concurrency  int32
		pingInterval time.Duration
	}{
		{"omitted", nil, false, 2, 7 * time.Second},
		{"path only", &DownloadConfig{Path: "/download"}, false, 2, 7 * time.Second},
		{"headers only", &DownloadConfig{Headers: badoption.HTTPHeader{}}, false, 2, 7 * time.Second},
		{"explicit reset", &DownloadConfig{Xmux: &XmuxConfig{}}, true, 0, 30 * time.Second},
		{"override", &DownloadConfig{Xmux: &XmuxConfig{MaxConcurrency: &Range{1, 1}, HKeepAlivePeriod: -1}}, true, 1, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			config := &h1TLSConfig{config: &tls.Config{ServerName: "example.test", NextProtos: []string{"h2"}}}
			client, err := NewClient(context.Background(), N.SystemDialer, address, Options{
				Xmux:             &XmuxConfig{MaxConcurrency: &Range{2, 2}, HKeepAlivePeriod: 7},
				DownloadSettings: test.download,
			}, config)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			if (client.down.xmux != client.up.xmux) != test.separate {
				t.Fatal("unexpected download pool sharing")
			}
			if client.down.xmux.concurrency != test.concurrency || client.up.xmux.concurrency != 2 {
				t.Fatalf("incorrect realized concurrency: up=%d down=%d", client.up.xmux.concurrency, client.down.xmux.concurrency)
			}
			up, down := client.up.xmux.Pick(), client.down.xmux.Pick()
			if got := up.conn.transport.(*http2.Transport).ReadIdleTimeout; got != 7*time.Second {
				t.Fatalf("upload ping interval = %v", got)
			}
			if got := down.conn.transport.(*http2.Transport).ReadIdleTimeout; got != test.pingInterval {
				t.Fatalf("download ping interval = %v, want %v", got, test.pingInterval)
			}
		})
	}
}

func TestDownloadDefaultsUnchanged(t *testing.T) {
	address := M.ParseSocksaddr("127.0.0.1:80")
	client, err := NewClient(context.Background(), N.SystemDialer, address, Options{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if client.up != client.down || client.opts.Mode != ModePacketUp || client.method != http.MethodPost {
		t.Fatal("omitted options changed default mode, method or transport sharing")
	}
	session := client.up.codec.generateSessionID()
	req, err := client.down.newRequest(context.Background(), http.MethodGet, session, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	ref, err := url.Parse(req.Referer())
	if err != nil {
		t.Fatal(err)
	}
	padding := ref.Query().Get("x_padding")
	if len(session) != 36 || req.URL.Path != "/"+session || ref.Path != req.URL.Path ||
		len(padding) < 100 || len(padding) > 1000 || strings.Trim(padding, "X") != "" {
		t.Fatal("default XHTTP session placement or padding changed")
	}
}
