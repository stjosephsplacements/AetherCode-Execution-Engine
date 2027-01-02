package queue

import (
	"context"
	"testing"
	"time"

	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/eventlog"
)

func recv(t *testing.T, ch <-chan eventlog.Event) eventlog.Event {
	t.Helper()
	select {
	case evt, ok := <-ch:
		if !ok {
			t.Fatal("channel closed, want an event")
		}
		return evt
	case <-time.After(3 * time.Second):
		t.Fatal("no event within 3s")
	}
	return eventlog.Event{}
}

func TestHub_OneRedisSubscriptionServesEveryClient(t *testing.T) {
	mr, rdb := newTestRedis(t)
	ps := NewPubSub(rdb)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	a1 := ps.Subscribe(ctx, "job-a")
	a2 := ps.Subscribe(ctx, "job-a")
	b := ps.Subscribe(ctx, "job-b")
	// All three clients share one pattern subscription.
	if n := mr.PubSubNumPat(); n != 1 {
		t.Fatalf("pattern subscriptions = %d, want exactly 1", n)
	}

	if err := ps.PublishEvent(ctx, eventlog.New("job-a", eventlog.EventRunning, nil)); err != nil {
		t.Fatal(err)
	}
	if got := recv(t, a1); got.JobID != "job-a" {
		t.Errorf("a1 got %q", got.JobID)
	}
	if got := recv(t, a2); got.JobID != "job-a" {
		t.Errorf("a2 got %q", got.JobID)
	}
	select {
	case evt := <-b:
		t.Fatalf("job-b received job-a's event: %+v", evt)
	case <-time.After(150 * time.Millisecond):
	}
}

func TestHub_CancelledClientIsRemovedAndItsChannelClosed(t *testing.T) {
	_, rdb := newTestRedis(t)
	ps := NewPubSub(rdb)
	ctx, cancel := context.WithCancel(context.Background())
	ch := ps.Subscribe(ctx, "job-c")
	cancel()
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("got an event after cancel, want a closed channel")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("channel not closed after cancel")
	}
	ps.hubMu.Lock()
	defer ps.hubMu.Unlock()
	ps.hub.mu.Lock()
	defer ps.hub.mu.Unlock()
	if len(ps.hub.subs["job-c"]) != 0 {
		t.Fatal("cancelled client still registered")
	}
}

func TestHub_AClientThatFallsBehindIsClosedSoItReplays(t *testing.T) {
	_, rdb := newTestRedis(t)
	ps := NewPubSub(rdb)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	slow := ps.Subscribe(ctx, "job-d")
	fast := ps.Subscribe(ctx, "job-e")
	// The hub subscribes to Redis in the background: wait until it is live, or
	// early events are lost and the buffer never overflows.
	if err := ps.PublishEvent(ctx, eventlog.New("job-e", eventlog.EventRunning, nil)); err != nil {
		t.Fatal(err)
	}
	recv(t, fast)
	// Prove job-d is live too before the burst. Waiting on job-e only proves the hub's
	// Redis subscription exists, not that it has registered this job, and under load the
	// burst can otherwise arrive before job-d is registered and never overflow the buffer.
	if err := ps.PublishEvent(ctx, eventlog.New("job-d", eventlog.EventRunning, nil)); err != nil {
		t.Fatal(err)
	}
	recv(t, slow)

	for i := 0; i < subscriberBuffer+5; i++ {
		if err := ps.PublishEvent(ctx, eventlog.New("job-d", eventlog.EventRunning, nil)); err != nil {
			t.Fatal(err)
		}
	}
	// The hub drops a client whose buffer fills, and the drop is what the reconnect
	// depends on. Wait for the drop itself rather than racing the drain against delivery:
	// if the reader keeps up with the publisher the buffer never overflows, and this test
	// then failed on a healthy hub.
	dropBy := time.Now().Add(10 * time.Second)
	for {
		ps.hubMu.Lock()
		ps.hub.mu.Lock()
		remaining := len(ps.hub.subs["job-d"])
		ps.hub.mu.Unlock()
		ps.hubMu.Unlock()
		if remaining == 0 {
			break
		}
		if time.Now().After(dropBy) {
			t.Fatal("slow client was never dropped")
		}
		time.Sleep(10 * time.Millisecond)
	}
	// Dropped means closed: drain what was buffered and require the close.
	closedBy := time.After(5 * time.Second)
	for open := true; open; {
		select {
		case _, ok := <-slow:
			open = ok
		case <-closedBy:
			t.Fatal("dropped client's channel was not closed")
		}
	}
	// Other jobs are unaffected.
	if err := ps.PublishEvent(ctx, eventlog.New("job-e", eventlog.EventRunning, nil)); err != nil {
		t.Fatal(err)
	}
	recv(t, fast)
}

func TestHub_WaitStopsTheSharedSubscription(t *testing.T) {
	_, rdb := newTestRedis(t)
	ps := NewPubSub(rdb)
	ctx, cancel := context.WithCancel(context.Background())
	ch := ps.Subscribe(ctx, "job-f")
	done := make(chan struct{})
	go func() { ps.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Wait did not return")
	}
	cancel()
	if _, ok := <-ch; ok {
		t.Fatal("channel delivered an event after the hub stopped")
	}
}
