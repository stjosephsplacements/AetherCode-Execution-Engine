package main

import (
	"context"
	"fmt"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"

	"github.com/stjosephsplacements/AetherCode-Execution-Engine/internal/metrics"
)

func newTestRedis(t *testing.T) (*miniredis.Miniredis, *redis.Client) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return mr, rdb
}

func addStreamEntries(t *testing.T, ctx context.Context, rdb *redis.Client, stream string, count int) {
	t.Helper()
	for i := range count {
		if err := rdb.XAdd(ctx, &redis.XAddArgs{
			Stream: stream,
			Values: map[string]any{"submission_id": fmt.Sprintf("sub-%d", i)},
		}).Err(); err != nil {
			t.Fatalf("XAdd(%q): %v", stream, err)
		}
	}
}

func resetDepthMetrics() {
	metrics.QueueDepth.Reset()
	metrics.DLQPoisonStreamDepth.Set(0)
}

func TestSampleQueueDepth(t *testing.T) {
	t.Run("sets both gauges from streams", func(t *testing.T) {
		resetDepthMetrics()
		_, rdb := newTestRedis(t)
		ctx := context.Background()

		addStreamEntries(t, ctx, rdb, "ac:test:submit", 2)
		addStreamEntries(t, ctx, rdb, "ac:test:run", 1)
		addStreamEntries(t, ctx, rdb, "ac:dlq:poison", 3)

		sampleQueueDepth(ctx, rdb, "ac:test:submit", "ac:test:run")

		if got := testutil.ToFloat64(metrics.QueueDepth.WithLabelValues("ac:test:submit")); got != 2 {
			t.Errorf("ac_queue_depth{stream=ac:test:submit} = %v, want 2", got)
		}
		if got := testutil.ToFloat64(metrics.QueueDepth.WithLabelValues("ac:test:run")); got != 1 {
			t.Errorf("ac_queue_depth{stream=ac:test:run} = %v, want 1", got)
		}
		if got := testutil.ToFloat64(metrics.DLQPoisonStreamDepth); got != 3 {
			t.Errorf("ac_dlq_poison_stream_depth = %v, want 3", got)
		}
	})

	t.Run("drained stream returns gauge to 0", func(t *testing.T) {
		resetDepthMetrics()
		_, rdb := newTestRedis(t)
		ctx := context.Background()

		addStreamEntries(t, ctx, rdb, "ac:test:drain", 2)
		addStreamEntries(t, ctx, rdb, "ac:dlq:poison", 2)
		sampleQueueDepth(ctx, rdb, "ac:test:drain")

		if got := testutil.ToFloat64(metrics.QueueDepth.WithLabelValues("ac:test:drain")); got != 2 {
			t.Fatalf("initial ac_queue_depth = %v, want 2", got)
		}
		if got := testutil.ToFloat64(metrics.DLQPoisonStreamDepth); got != 2 {
			t.Fatalf("initial ac_dlq_poison_stream_depth = %v, want 2", got)
		}

		if err := rdb.XTrimMaxLen(ctx, "ac:test:drain", 0).Err(); err != nil {
			t.Fatalf("XTrimMaxLen(ac:test:drain): %v", err)
		}
		if err := rdb.XTrimMaxLen(ctx, "ac:dlq:poison", 0).Err(); err != nil {
			t.Fatalf("XTrimMaxLen(ac:dlq:poison): %v", err)
		}

		sampleQueueDepth(ctx, rdb, "ac:test:drain")

		if got := testutil.ToFloat64(metrics.QueueDepth.WithLabelValues("ac:test:drain")); got != 0 {
			t.Errorf("drained ac_queue_depth = %v, want 0", got)
		}
		if got := testutil.ToFloat64(metrics.DLQPoisonStreamDepth); got != 0 {
			t.Errorf("drained ac_dlq_poison_stream_depth = %v, want 0", got)
		}
	})

	t.Run("failed XLEN keeps last good reading", func(t *testing.T) {
		resetDepthMetrics()
		_, rdb := newTestRedis(t)
		ctx := context.Background()

		addStreamEntries(t, ctx, rdb, "ac:test:keep", 3)
		addStreamEntries(t, ctx, rdb, "ac:dlq:poison", 4)
		sampleQueueDepth(ctx, rdb, "ac:test:keep")

		// Replace both stream keys with plain strings so XLEN fails with WRONGTYPE.
		for _, key := range []string{"ac:test:keep", "ac:dlq:poison"} {
			if err := rdb.Del(ctx, key).Err(); err != nil {
				t.Fatalf("Del(%q): %v", key, err)
			}
			if err := rdb.Set(ctx, key, "not-a-stream", 0).Err(); err != nil {
				t.Fatalf("Set(%q): %v", key, err)
			}
		}

		sampleQueueDepth(ctx, rdb, "ac:test:keep")

		if got := testutil.ToFloat64(metrics.QueueDepth.WithLabelValues("ac:test:keep")); got != 3 {
			t.Errorf("ac_queue_depth after failed XLEN = %v, want 3", got)
		}
		if got := testutil.ToFloat64(metrics.DLQPoisonStreamDepth); got != 4 {
			t.Errorf("ac_dlq_poison_stream_depth after failed XLEN = %v, want 4", got)
		}
	})

	t.Run("empty stream name creates no series", func(t *testing.T) {
		resetDepthMetrics()
		_, rdb := newTestRedis(t)
		ctx := context.Background()

		addStreamEntries(t, ctx, rdb, "ac:test:valid", 1)
		sampleQueueDepth(ctx, rdb, "", "ac:test:valid", "")

		if got := testutil.CollectAndCount(metrics.QueueDepth); got != 1 {
			t.Fatalf("CollectAndCount(QueueDepth) = %d, want 1", got)
		}

		families, err := prometheus.DefaultGatherer.Gather()
		if err != nil {
			t.Fatalf("Gather: %v", err)
		}
		for _, fam := range families {
			if fam.GetName() != "ac_queue_depth" {
				continue
			}
			for _, m := range fam.GetMetric() {
				for _, lp := range m.GetLabel() {
					if lp.GetName() == "stream" && lp.GetValue() == "" {
						t.Errorf("unexpected ac_queue_depth series with empty stream label")
					}
				}
			}
		}
	})
}
