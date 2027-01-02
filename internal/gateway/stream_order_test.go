package gateway

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"

	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/db"
	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/eventlog"
	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/model"
	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/queue"
)

// An event ID starts with a per-process epoch, so the QUEUED
// event of a newer gateway sorts after everything an older worker publishes.
// Delivery must not depend on that order.

type orderStack struct {
	ps     *queue.PubSub
	jobID  string
	server *httptest.Server
}

func newOrderStack(t *testing.T, handler func(*Handler) http.HandlerFunc) orderStack {
	t.Helper()
	_, rdb := newTestRedis(t)
	ps := queue.NewPubSub(rdb)
	jobID := uuid.NewString()
	if err := rdb.Set(context.Background(), streamTokenKeyPrefix+jobID, "token", time.Minute).Err(); err != nil {
		t.Fatalf("store stream token: %v", err)
	}
	h := &Handler{rdb: rdb, pubsub: ps}
	server := httptest.NewServer(handler(h))
	t.Cleanup(server.Close)
	return orderStack{ps: ps, jobID: jobID, server: server}
}

func (s orderStack) publish(t *testing.T, suffix string, typ eventlog.EventType) {
	t.Helper()
	evt := eventlog.Event{ID: s.jobID + ":" + suffix, JobID: s.jobID, Type: typ}
	if err := s.ps.PublishEvent(context.Background(), evt); err != nil {
		t.Fatalf("publish %s: %v", typ, err)
	}
}

func (s orderStack) url() string { return s.server.URL + "?job_id=" + s.jobID + "&stream_token=token" }

func TestStreamDeadlineLeavesPendingJobOpenForItsCommittedVerdict(t *testing.T) {
	ctx := t.Context()
	pool := newFakePGPool(t)
	_, rdb := newTestRedis(t)
	h := &Handler{pool: pool, pubsub: queue.NewPubSub(rdb)}
	id := uuid.New()
	if err := db.InsertSubmission(ctx, pool, &model.Submission{
		ID: id, TenantID: model.DefaultTenantID, Language: "python", Status: model.StatusRunning,
	}); err != nil {
		t.Fatal(err)
	}

	func TestHandleStreamDeadlineEmitsCommittedVerdict(t *testing.T) {
		oldLifetime := sseMaxLifetime
		sseMaxLifetime = 20 * time.Millisecond
		t.Cleanup(func() { sseMaxLifetime = oldLifetime })

		ctx := t.Context()
		pool := newFakePGPool(t)
		_, rdb := newTestRedis(t)
		ps := queue.NewPubSub(rdb)
		h := &Handler{pool: pool, rdb: rdb, pubsub: ps}
		id := uuid.New()
		if err := db.InsertSubmission(ctx, pool, &model.Submission{
			ID: id, TenantID: model.DefaultTenantID, Language: "python", Status: model.StatusRunning,
		}); err != nil {
			t.Fatal(err)
		}
		if err := rdb.Set(ctx, streamTokenKeyPrefix+id.String(), "token", time.Minute).Err(); err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(http.HandlerFunc(h.HandleStream))
		t.Cleanup(srv.Close)

		go func() {
			time.Sleep(5 * time.Millisecond)
			_ = db.UpdateSubmissionVerdict(ctx, pool, id, model.StatusCompleted, model.VerdictAccepted, "", 0, 0, 1, 1)
		}()

		reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet,
			srv.URL+"?job_id="+id.String()+"&stream_token=token", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		scanner := bufio.NewScanner(resp.Body)
		for scanner.Scan() {
			line := scanner.Text()
			if strings.Contains(line, "event: VERDICT") {
				return
			}
		}
		t.Fatalf("deadline handler did not emit VERDICT: %v", scanner.Err())
	}
	if event, ok := h.terminalEvent(ctx, id, delivered{}); ok {
		t.Fatalf("pending job produced a terminal event: %+v", event)
	}
	if err := db.UpdateSubmissionVerdict(ctx, pool, id, model.StatusCompleted, model.VerdictAccepted, "", 0, 0, 1, 1); err != nil {
		t.Fatal(err)
	}
	event, ok := h.terminalEvent(ctx, id, delivered{})
	data, _ := event.Data.(map[string]any)
	if !ok || !event.IsTerminal() || data["verdict"] != model.VerdictAccepted {
		t.Fatalf("expected committed verdict, got %+v", event)
	}
	if events, err := h.pubsub.GetEventLog(ctx, id.String()); err != nil || len(events) != 0 {
		t.Fatalf("deadline changed the shared event log: %v, %v", events, err)
	}
}

func (s orderStack) sse(ctx context.Context, t *testing.T, lastEventID string) <-chan eventlog.Event {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.url(), nil)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	if lastEventID != "" {
		req.Header.Set("Last-Event-ID", lastEventID)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET stream: %v", err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET stream status = %d, want 200", resp.StatusCode)
	}
	events := make(chan eventlog.Event, 16)
	go readSSE(ctx, resp.Body, events)
	return events
}

func nextType(ctx context.Context, t *testing.T, events <-chan eventlog.Event) eventlog.EventType {
	t.Helper()
	select {
	case evt, ok := <-events:
		if !ok {
			t.Fatal("stream closed early")
		}
		return evt.Type
	case <-ctx.Done():
		t.Fatal("no event arrived")
	}
	return ""
}

func TestHandleStream_DeliversEventsFromAnOlderProcess(t *testing.T) {
	s := newOrderStack(t, func(h *Handler) http.HandlerFunc { return h.HandleStream })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	s.publish(t, "200-1", eventlog.EventQueued)
	events := s.sse(ctx, t, "")
	if got := nextType(ctx, t, events); got != eventlog.EventQueued {
		t.Fatalf("first event = %s, want QUEUED", got)
	}
	s.publish(t, "100-1", eventlog.EventRunning)
	s.publish(t, "100-2", eventlog.EventVerdict)
	for _, want := range []eventlog.EventType{eventlog.EventRunning, eventlog.EventVerdict} {
		if got := nextType(ctx, t, events); got != want {
			t.Fatalf("event = %s, want %s", got, want)
		}
	}
}

func TestHandleStream_ResumesByLogPosition(t *testing.T) {
	s := newOrderStack(t, func(h *Handler) http.HandlerFunc { return h.HandleStream })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	s.publish(t, "200-1", eventlog.EventQueued)
	s.publish(t, "100-1", eventlog.EventRunning)
	s.publish(t, "100-2", eventlog.EventVerdict)
	events := s.sse(ctx, t, s.jobID+":200-1")
	for _, want := range []eventlog.EventType{eventlog.EventRunning, eventlog.EventVerdict} {
		if got := nextType(ctx, t, events); got != want {
			t.Fatalf("event = %s, want %s", got, want)
		}
	}
}

func expectEnd(ctx context.Context, t *testing.T, events <-chan eventlog.Event) {
	t.Helper()
	select {
	case evt, ok := <-events:
		if ok {
			t.Fatalf("unexpected %s after the verdict", evt.Type)
		}
		// The channel also closes when the test gives up on an open stream.
		if ctx.Err() != nil {
			t.Fatal("stream stayed open")
		}
	case <-ctx.Done():
		t.Fatal("stream stayed open")
	}
}

func TestHandleStream_ReplayEndsAtTheVerdict(t *testing.T) {
	s := newOrderStack(t, func(h *Handler) http.HandlerFunc { return h.HandleStream })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	s.publish(t, "100-1", eventlog.EventVerdict)
	s.publish(t, "100-2", eventlog.EventRunning)
	events := s.sse(ctx, t, "")
	if got := nextType(ctx, t, events); got != eventlog.EventVerdict {
		t.Fatalf("event = %s, want VERDICT", got)
	}
	expectEnd(ctx, t, events)
}

func TestHandleStream_ClosesWhenTheClientHasTheVerdict(t *testing.T) {
	s := newOrderStack(t, func(h *Handler) http.HandlerFunc { return h.HandleStream })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	s.publish(t, "200-1", eventlog.EventQueued)
	s.publish(t, "100-1", eventlog.EventVerdict)
	expectEnd(ctx, t, s.sse(ctx, t, s.jobID+":100-1"))
}

func TestHandleWS_DeliversEventsFromAnOlderProcess(t *testing.T) {
	s := newOrderStack(t, func(h *Handler) http.HandlerFunc { return h.HandleWS })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	s.publish(t, "200-1", eventlog.EventQueued)
	conn, resp, err := websocket.Dial(ctx, strings.Replace(s.url(), "http://", "ws://", 1), nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if resp != nil && resp.Body != nil {
		defer resp.Body.Close() //nolint:errcheck // best-effort: test response body
	}
	defer conn.Close(websocket.StatusNormalClosure, "") //nolint:errcheck // best-effort: test teardown

	read := func() eventlog.EventType {
		_, payload, err := conn.Read(ctx)
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		var evt eventlog.Event
		if err := json.Unmarshal(payload, &evt); err != nil {
			t.Fatalf("decode: %v", err)
		}
		return evt.Type
	}
	if got := read(); got != eventlog.EventQueued {
		t.Fatalf("first event = %s, want QUEUED", got)
	}
	s.publish(t, "100-2", eventlog.EventVerdict)
	if got := read(); got != eventlog.EventVerdict {
		t.Fatalf("event = %s, want VERDICT", got)
	}
}
