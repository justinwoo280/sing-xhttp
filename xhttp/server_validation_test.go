package xhttp

import (
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

type validationHandler func(net.Conn)

func (f validationHandler) NewConnectionEx(_ context.Context, conn net.Conn, _, _ M.Socksaddr, _ N.CloseHandlerFunc) {
	f(conn)
}

func testPacketServer(t *testing.T, placement string) *Server {
	t.Helper()
	s, err := NewServer(context.Background(), logger.NOP(), Options{Mode: ModePacketUp, Path: "/xhttp", UplinkDataPlacement: placement, UplinkDataKey: "payload", ScMaxEachPostBytes: &Range{From: 8, To: 8}}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		s.sessionsMu.Lock()
		defer s.sessionsMu.Unlock()
		for _, session := range s.sessions {
			_ = session.Close()
		}
	})
	return s
}

func paddedRequest(method, path string, body io.Reader) *http.Request {
	r := httptest.NewRequest(method, "http://front.test"+path, body)
	r.Header.Set("Referer", "http://front.test/?x_padding="+strings.Repeat("X", 100))
	return r
}

func TestMissingSessionRejected(t *testing.T) {
	for _, mode := range []string{ModePacketUp, ModeStreamDown, ModeStreamUp} {
		t.Run(mode, func(t *testing.T) {
			called := false
			s, err := NewServer(context.Background(), logger.NOP(), Options{Mode: mode, Path: "/xhttp"}, nil, validationHandler(func(c net.Conn) {
				called = true
				_ = c.Close()
			}))
			if err != nil {
				t.Fatal(err)
			}
			w := httptest.NewRecorder()
			s.ServeHTTP(w, paddedRequest(http.MethodGet, "/xhttp/", nil))
			if w.Code != http.StatusBadRequest || called {
				t.Fatalf("status=%d application called=%v", w.Code, called)
			}
		})
	}
}

func TestUnknownLengthUpload(t *testing.T) {
	for _, placement := range []string{PlacementBody, PlacementAuto} {
		for _, payload := range []string{"payload", "too much payload"} {
			t.Run(fmt.Sprintf("%s/%d", placement, len(payload)), func(t *testing.T) {
				s := testPacketServer(t, placement)
				r := paddedRequest(http.MethodPost, "/xhttp/session/0", io.NopCloser(strings.NewReader(payload)))
				if r.ContentLength != -1 {
					t.Fatalf("expected unknown length, got %d", r.ContentLength)
				}
				w := httptest.NewRecorder()
				s.ServeHTTP(w, r)
				if len(payload) > 8 {
					if w.Code != http.StatusRequestEntityTooLarge || len(s.sessions) != 0 {
						t.Fatalf("oversized upload: status=%d sessions=%d", w.Code, len(s.sessions))
					}
					return
				}
				if w.Code != http.StatusOK {
					t.Fatal(w.Code)
				}
				packet := <-s.sessions["session"].queue.pushed
				if string(packet.payload) != payload {
					t.Fatalf("accepted payload=%q, want %q", packet.payload, payload)
				}
			})
		}
	}
}

func TestMalformedUplinkRejectedBeforeEnqueue(t *testing.T) {
	for _, placement := range []string{PlacementHeader, PlacementCookie, PlacementAuto} {
		for _, wire := range []string{PlacementHeader, PlacementCookie} {
			if placement != PlacementAuto && wire != placement {
				continue
			}
			t.Run(placement+"/"+wire, func(t *testing.T) {
				s := testPacketServer(t, placement)
				for _, valid := range []bool{false, true} {
					r := paddedRequest(http.MethodPost, "/xhttp/session/0", nil)
					encoded := "%%%"
					if valid {
						encoded = base64.RawURLEncoding.EncodeToString([]byte("payload"))
					}
					if wire == PlacementHeader {
						r.Header.Set("payload-0", encoded)
					} else {
						r.AddCookie(&http.Cookie{Name: "payload_0", Value: encoded})
					}
					w := httptest.NewRecorder()
					s.ServeHTTP(w, r)
					if !valid {
						if w.Code != http.StatusBadRequest || len(s.sessions) != 0 {
							t.Fatalf("invalid payload: status=%d sessions=%d", w.Code, len(s.sessions))
						}
					} else {
						if w.Code != http.StatusOK {
							t.Fatal(w.Code)
						}
						p := <-s.sessions["session"].queue.pushed
						if p.seq != 0 || string(p.payload) != "payload" {
							t.Fatalf("retry packet=%+v", p)
						}
					}
				}
			})
		}
	}
}
