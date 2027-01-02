package gateway

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"

	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/auth"
	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/eventlog"
)

const wsPingEvery = sseHeartbeatEvery

func (h *Handler) HandleWS(w http.ResponseWriter, r *http.Request) {
	jobID := r.URL.Query().Get("job_id")
	if jobID == "" {
		http.Error(w, `{"error":"job_id is required"}`, http.StatusBadRequest)
		return
	}
	parsedJobID, err := uuid.Parse(jobID)
	if err != nil {
		http.Error(w, `{"error":"invalid job_id"}`, http.StatusBadRequest)
		return
	}
	safeJobID := parsedJobID.String()

	identity, hasAuth := auth.GetIdentity(r.Context())
	if !hasAuth {
		streamToken := r.URL.Query().Get("stream_token")
		tokenCtx, tokenCancel := context.WithTimeout(context.Background(), 2*time.Second)
		valid := h.verifyJobToken(tokenCtx, parsedJobID, streamToken)
		tokenCancel()
		if !valid {
			http.Error(w, `{"error":"invalid or missing stream_token"}`, http.StatusUnauthorized)
			return
		}
	} else {
		ownerCheckCtx, ownerCheckCancel := context.WithTimeout(context.Background(), 3*time.Second)
		sub, err := h.publicSubmission(ownerCheckCtx, parsedJobID, identity, hasAuth)
		ownerCheckCancel()
		if err != nil {
			http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
			return
		}
		if sub.TenantID != identity.TenantID || (sub.UserID == nil || *sub.UserID != identity.UserID) {
			http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
			return
		}
	}

	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		CompressionMode: websocket.CompressionDisabled,
		OriginPatterns:  h.wsOriginPatterns,
	})
	if err != nil {
		slog.Warn("ws: accept failed", "job_id", safeJobID, "err", err)
		return
	}
	defer func() { _ = conn.Close(websocket.StatusNormalClosure, "") }()

	ctx := conn.CloseRead(r.Context())
	lastEventID := r.Header.Get("Last-Event-ID")

	go wsPingLoop(ctx, conn)

	eventCh := h.pubsub.Subscribe(ctx, safeJobID)

	events, err := h.pubsub.GetEventLog(ctx, safeJobID)
	if err != nil {
		slog.Error("ws: get event log failed", "job_id", safeJobID, "err", err)
	}

	seen, replay, hasTerminal := resume(events, lastEventID)
	if hasTerminal {
		replay = nil
	}
	for _, evt := range replay {
		if !seen.admit(evt.ID) {
			continue
		}
		if !wsSendEvent(ctx, conn, evt) {
			return
		}
		// The stream contract ends at the first VERDICT.
		if evt.IsTerminal() {
			hasTerminal = true
			break
		}
	}
	if hasTerminal {
		return
	}

	deadline := time.NewTimer(sseMaxLifetime)
	defer deadline.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-deadline.C:
			if event, ok := h.terminalEvent(ctx, parsedJobID, seen); ok {
				wsSendEvent(ctx, conn, event)
			}
			return
		case evt, ok := <-eventCh:
			if !ok {
				return
			}
			if !seen.admit(evt.ID) {
				continue
			}
			if !wsSendEvent(ctx, conn, evt) {
				return
			}
			if evt.IsTerminal() {
				return
			}
		drainLoop:
			for {
				select {
				case nextEvt, ok := <-eventCh:
					if !ok {
						break drainLoop
					}
					if !seen.admit(nextEvt.ID) {
						continue
					}
					if !wsSendEvent(ctx, conn, nextEvt) {
						return
					}
					if nextEvt.IsTerminal() {
						return
					}
				default:
					break drainLoop
				}
			}
		}
	}
}

func wsPingLoop(ctx context.Context, conn *websocket.Conn) {
	ticker := time.NewTicker(wsPingEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := conn.Ping(pingCtx)
			cancel()
			if err != nil {
				return
			}
		}
	}
}

func wsSendEvent(ctx context.Context, conn *websocket.Conn, evt eventlog.Event) bool {
	payload, err := json.Marshal(evt)
	if err != nil {
		slog.Warn("ws: marshal event", "event_id", evt.ID, "err", err)
		return true
	}
	writeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := conn.Write(writeCtx, websocket.MessageText, payload); err != nil {
		return false
	}
	return true
}
