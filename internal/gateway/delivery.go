package gateway

import "github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/eventlog"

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
