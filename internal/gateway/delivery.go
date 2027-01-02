package gateway

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/db"
	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/eventlog"
	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/model"
)

// delivered is the set of event IDs one stream client already has.
//
// Event IDs carry the publishing process's start time, so they do not order
// events from different processes: a newer gateway's QUEUED sorts after an
// older worker's VERDICT. The job's event log is the only order there is, and
// an event is a repeat only when its exact ID has been seen.
type delivered map[string]struct{}

// resume splits a job's log at the client's Last-Event-ID: what comes up to and
// including it the client has, the rest is returned to be replayed. An ID that
// is not in the log (trimmed or expired) replays the whole log. finished means
// the client already has the VERDICT, so there is nothing left to stream.
func resume(log []eventlog.Event, lastEventID string) (seen delivered, replay []eventlog.Event, finished bool) {
	seen = delivered{}
	if lastEventID == "" {
		return seen, log, false
	}
	seen.admit(lastEventID)
	for i, evt := range log {
		finished = finished || evt.IsTerminal()
		if evt.ID == lastEventID {
			for _, earlier := range log[:i] {
				seen.admit(earlier.ID)
			}
			return seen, log[i+1:], finished
		}
	}
	return seen, log, false
}

// admit records id and reports whether it still has to be sent.
func (seen delivered) admit(id string) bool {
	if _, ok := seen[id]; ok {
		return false
	}
	seen[id] = struct{}{}
	return true
}

// terminalEvent checks for a committed verdict before a stream connection expires.
func (h *Handler) terminalEvent(ctx context.Context, id uuid.UUID, seen delivered) (eventlog.Event, bool) {
	jobID := id.String()
	checkCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	latest, _ := h.pubsub.GetEventLog(checkCtx, jobID)
	cancel()
	for _, event := range latest {
		if event.IsTerminal() {
			return event, seen.admit(event.ID)
		}
	}

	dbCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	sub, err := db.GetSubmission(dbCtx, h.pool, id)
	if err != nil || (sub.Status != model.StatusCompleted && sub.Status != model.StatusFailed) {
		return eventlog.Event{}, false
	}
	ev := eventlog.New(jobID, eventlog.EventVerdict, map[string]any{
		"verdict":      sub.Verdict,
		"tests_passed": sub.TestsPassed,
		"test_count":   sub.TestCount,
	})
	return ev, seen.admit(ev.ID)
}
