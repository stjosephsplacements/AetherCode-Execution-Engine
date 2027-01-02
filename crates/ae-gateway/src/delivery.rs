//! Which events a stream client already has (port of `internal/gateway/delivery.go`).
//!
//! Event IDs carry the publishing process's start time, so they do not order events from
//! different processes: a newer gateway's QUEUED sorts after an older worker's VERDICT.
//! The job's event log is the only order there is, and an event is a repeat only when its
//! exact ID has been seen.

use crate::handlers::AppState;
use crate::sse::LOOKUP_TIMEOUT;
use ae_core::eventlog::{Event, EventType};
use std::collections::HashSet;

/// The event IDs one stream client already has.
#[derive(Debug, Default)]
pub(crate) struct Delivered(HashSet<String>);

impl Delivered {
    /// Splits a job's log at the client's `Last-Event-ID`: what comes up to and including
    /// it the client has, the rest is returned to be replayed. An ID that is not in the
    /// log (trimmed or expired) replays the whole log. The flag means the client already
    /// has the VERDICT, so there is nothing left to stream.
    pub(crate) fn resume<'a>(log: &'a [Event], last_event_id: &str) -> (Self, &'a [Event], bool) {
        let mut seen = Self::default();
        if last_event_id.is_empty() {
            return (seen, log, false);
        }
        seen.admit(last_event_id);
        let Some(at) = log.iter().position(|e| e.id == last_event_id) else {
            return (seen, log, false);
        };
        let (had, rest) = log.split_at(at + 1);
        for ev in had {
            seen.admit(&ev.id);
        }
        (seen, rest, had.iter().any(Event::is_terminal))
    }

    /// Records `id` and reports whether it still has to be sent.
    pub(crate) fn admit(&mut self, id: &str) -> bool {
        self.0.insert(id.to_owned())
    }
}

pub(crate) async fn terminal_event(
    st: &AppState,
    job_id: &str,
    seen: &mut Delivered,
) -> Option<Event> {
    let q = &st.queue;
    let latest = tokio::time::timeout(LOOKUP_TIMEOUT, q.replay(job_id))
        .await
        .ok()
        .and_then(Result::ok)
        .unwrap_or_default();
    if let Some(ev) = latest.iter().find(|e| e.is_terminal()) {
        // `None` when the client already has it.
        return seen.admit(&ev.id).then(|| ev.clone());
    }
    if let Ok(Ok(Some(sub))) =
        tokio::time::timeout(LOOKUP_TIMEOUT, st.db.get_submission(job_id)).await
        && matches!(
            sub.status,
            ae_core::model::Status::Completed | ae_core::model::Status::Failed
        )
    {
        let verdict = sub
            .verdict
            .map(crate::metrics::verdict_label)
            .unwrap_or_default();
        let ev = Event::new(
            job_id,
            EventType::Verdict,
            Some(serde_json::json!({
                "verdict": verdict,
                "tests_passed": sub.tests_passed,
                "test_count": sub.test_count,
            })),
        );
        return seen.admit(&ev.id).then(|| ev);
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn log(ids: &[&str]) -> Vec<Event> {
        ids.iter()
            .map(|id| {
                let mut ev = Event::new("j", EventType::Running, None);
                ev.id = (*id).to_owned();
                ev
            })
            .collect()
    }

    #[test]
    fn an_older_process_is_not_a_repeat() {
        let mut seen = Delivered::default();
        assert!(seen.admit("j:200-1"));
        assert!(seen.admit("j:100-2"));
        assert!(!seen.admit("j:200-1"));
    }

    #[test]
    fn resumes_from_the_place_in_the_log() {
        let events = log(&["j:200-1", "j:100-1", "j:100-2"]);
        let (mut seen, rest, finished) = Delivered::resume(&events, "j:100-1");
        assert!(!finished);
        assert_eq!(rest.len(), 1);
        assert_eq!(rest[0].id, "j:100-2");
        assert!(!seen.admit("j:200-1"));
        assert!(seen.admit("j:100-2"));
    }

    #[test]
    fn a_client_holding_the_verdict_is_finished() {
        let mut events = log(&["j:200-1", "j:100-1"]);
        events[1].kind = EventType::Verdict;
        let (_, rest, finished) = Delivered::resume(&events, "j:100-1");
        assert!(finished);
        assert!(rest.is_empty());
    }

    #[test]
    fn an_unknown_id_replays_the_whole_log() {
        let events = log(&["j:200-1", "j:100-1"]);
        let (mut seen, rest, _) = Delivered::resume(&events, "j:1-1");
        assert_eq!(rest.len(), 2);
        assert!(!seen.admit("j:1-1"));
    }
}
