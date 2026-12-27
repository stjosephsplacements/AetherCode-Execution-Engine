package gateway

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"

	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/eventlog"
	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/queue"
	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/sandbox"
)

// wsOriginHandler builds a handler whose WebSocket handshake accepts the
// browser origins in AC_CORS_ALLOWED_ORIGINS, exactly as main wires it.
func wsOriginHandler(t *testing.T, allowedOrigins string) *Handler {
	t.Helper()
	_, rdb := newTestRedis(t)
	h := NewHandler(nil,
		queue.NewStream(rdb, "ac:submissions:submit", "workers"),
		queue.NewStream(rdb, "ac:submissions:run", "workers"),
		queue.NewPubSub(rdb),
		sandbox.NewClient("http://127.0.0.1:1", "t"),
		rdb, nil, nil, 5000, 1, nil,
	)
	h.SetWSCrossOriginPatterns(NewCORS(allowedOrigins).OriginPatterns())
	return h
}

// TestCORSOriginPatterns pins the pattern form the WebSocket handshake needs:
// scheme://host[:port], with unusable entries dropped.
func TestCORSOriginPatterns(t *testing.T) {
	cases := []struct {
		name    string
		origins string
		want    []string
	}{
		{"empty config allows no cross origin", "", nil},
		{"scheme kept", "https://app.example.com", []string{"https://app.example.com"}},
		{"port kept", "http://localhost:3000", []string{"http://localhost:3000"}},
		{"sorted and trimmed", " https://b.example.com , https://a.example.com ", []string{"https://a.example.com", "https://b.example.com"}},
		{"bare wildcard is not an origin", "*", nil},
		{"wildcard host is not a pattern", "https://*,https://*.example.com", nil},
		{"host without scheme is not an origin", "app.example.com", nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := NewCORS(c.origins).OriginPatterns()
			if len(got) != len(c.want) {
				t.Fatalf("OriginPatterns(%q) = %v, want %v", c.origins, got, c.want)
			}
			for i := range got {
				if got[i] != c.want[i] {
					t.Fatalf("OriginPatterns(%q) = %v, want %v", c.origins, got, c.want)
				}
			}
		})
	}
}

// TestHandleWS_AcceptsCorsAllowedOrigin is the regression test for a browser app
// on an origin AC_CORS_ALLOWED_ORIGINS allows: the HTTP routes answer it, so the
// WebSocket upgrade must not refuse it.
func TestHandleWS_AcceptsCorsAllowedOrigin(t *testing.T) {
	h := wsOriginHandler(t, "https://app.example.com")

	ctx := context.Background()
	jobID := uuid.New().String()
	token, err := newStreamToken(ctx, h.rdb, jobID)
	if err != nil {
		t.Fatalf("stream token: %v", err)
	}
	verdict := eventlog.New(jobID, eventlog.EventVerdict, map[string]any{"verdict": "accepted"})
	if err := h.pubsub.PublishEvent(ctx, verdict); err != nil {
		t.Fatalf("publish: %v", err)
	}

	srv := httptest.NewServer(NewCORS("https://app.example.com").Wrap(http.HandlerFunc(h.HandleWS)))
	t.Cleanup(srv.Close)

	wsURL := strings.Replace(srv.URL, "http://", "ws://", 1) + "?job_id=" + jobID + "&stream_token=" + token
	dialCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	conn, resp, err := websocket.Dial(dialCtx, wsURL, &websocket.DialOptions{ //nolint:bodyclose // the library closes it
		HTTPHeader: http.Header{"Origin": []string{"https://app.example.com"}},
	})
	if err != nil {
		t.Fatalf("dial from an allowed origin: %v", err)
	}
	defer conn.Close(websocket.StatusNormalClosure, "") //nolint:errcheck // best-effort: test teardown
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("upgrade status=%d want 101", resp.StatusCode)
	}

	readCtx, readCancel := context.WithTimeout(ctx, 5*time.Second)
	defer readCancel()
	_, data, err := conn.Read(readCtx)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if !strings.Contains(string(data), `"VERDICT"`) {
		t.Fatalf("payload=%s want the replayed VERDICT", data)
	}
}

// TestHandleWS_RejectsOtherScheme: the pattern keeps the configured scheme, so an
// origin that differs only in scheme is refused here exactly as HTTP CORS refuses
// it. Dropping the scheme would let http:// through where https:// is configured.
func TestHandleWS_RejectsOtherScheme(t *testing.T) {
	h := wsOriginHandler(t, "https://app.example.com")

	ctx := context.Background()
	jobID := uuid.New().String()
	token, err := newStreamToken(ctx, h.rdb, jobID)
	if err != nil {
		t.Fatalf("stream token: %v", err)
	}

	srv := httptest.NewServer(NewCORS("https://app.example.com").Wrap(http.HandlerFunc(h.HandleWS)))
	t.Cleanup(srv.Close)

	wsURL := strings.Replace(srv.URL, "http://", "ws://", 1) + "?job_id=" + jobID + "&stream_token=" + token
	dialCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	conn, resp, err := websocket.Dial(dialCtx, wsURL, &websocket.DialOptions{ //nolint:bodyclose // the library closes it
		HTTPHeader: http.Header{"Origin": []string{"http://app.example.com"}},
	})
	if err == nil {
		_ = conn.Close(websocket.StatusNormalClosure, "") //nolint:errcheck // best-effort: test teardown
		t.Fatal("handshake from the same host on another scheme must fail")
	}
	if resp == nil || resp.StatusCode != http.StatusForbidden {
		t.Fatalf("status=%v want 403", resp)
	}
}

// TestHandleWS_RejectsUnlistedOrigin: opening the handshake to the configured
// web apps must not open it to every origin, which is a CSRF hole.
func TestHandleWS_RejectsUnlistedOrigin(t *testing.T) {
	h := wsOriginHandler(t, "https://app.example.com")

	ctx := context.Background()
	jobID := uuid.New().String()
	token, err := newStreamToken(ctx, h.rdb, jobID)
	if err != nil {
		t.Fatalf("stream token: %v", err)
	}

	srv := httptest.NewServer(NewCORS("https://app.example.com").Wrap(http.HandlerFunc(h.HandleWS)))
	t.Cleanup(srv.Close)

	wsURL := strings.Replace(srv.URL, "http://", "ws://", 1) + "?job_id=" + jobID + "&stream_token=" + token
	dialCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	conn, resp, err := websocket.Dial(dialCtx, wsURL, &websocket.DialOptions{ //nolint:bodyclose // the library closes it
		HTTPHeader: http.Header{"Origin": []string{"https://evil.example.com"}},
	})
	if err == nil {
		_ = conn.Close(websocket.StatusNormalClosure, "") //nolint:errcheck // best-effort: test teardown
		t.Fatal("handshake from an unlisted origin must fail")
	}
	if resp == nil || resp.StatusCode != http.StatusForbidden {
		t.Fatalf("status=%v want 403", resp)
	}
}

// TestHandleWS_CrossOriginClosedWithoutCORS keeps the default: with no CORS
// config the handshake stays same-origin only.
func TestHandleWS_CrossOriginClosedWithoutCORS(t *testing.T) {
	h := wsOriginHandler(t, "")

	ctx := context.Background()
	jobID := uuid.New().String()
	token, err := newStreamToken(ctx, h.rdb, jobID)
	if err != nil {
		t.Fatalf("stream token: %v", err)
	}

	srv := httptest.NewServer(http.HandlerFunc(h.HandleWS))
	t.Cleanup(srv.Close)

	wsURL := strings.Replace(srv.URL, "http://", "ws://", 1) + "?job_id=" + jobID + "&stream_token=" + token
	dialCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	conn, resp, err := websocket.Dial(dialCtx, wsURL, &websocket.DialOptions{ //nolint:bodyclose // the library closes it
		HTTPHeader: http.Header{"Origin": []string{"https://app.example.com"}},
	})
	if err == nil {
		_ = conn.Close(websocket.StatusNormalClosure, "") //nolint:errcheck // best-effort: test teardown
		t.Fatal("handshake from another origin must fail while CORS is unset")
	}
	if resp == nil || resp.StatusCode != http.StatusForbidden {
		t.Fatalf("status=%v want 403", resp)
	}
}
