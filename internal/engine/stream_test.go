package engine_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sian-io/datagen/internal/chaos"
	"github.com/sian-io/datagen/internal/config"
	"github.com/sian-io/datagen/internal/engine"
	"github.com/sian-io/datagen/internal/preset"
	"github.com/sian-io/datagen/internal/preset/iot"
)

type countingSink struct {
	count   atomic.Int64
	flushes atomic.Int64
	closes  atomic.Int64
}

func (c *countingSink) Write(preset.Event) error {
	c.count.Add(1)
	return nil
}

func (c *countingSink) Flush() error {
	c.flushes.Add(1)
	return nil
}

func (c *countingSink) Close() error {
	c.closes.Add(1)
	return nil
}

func TestStreamRunner_RateAccuracyWithin5Percent(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Mode = "stream"
	cfg.Rate = 500
	cfg.Duration = time.Second
	cfg.Seed = 42
	cfg.SeedSet = true
	cfg.Output.Sink = "stdout"
	cfg.ResolveDefaults()

	cs := &countingSink{}
	sr := engine.NewStreamRunner(
		cfg,
		func(uint64) preset.Generator { return iot.New(20, cfg.Seed) },
		func(uint64) *chaos.Pipeline { return chaos.NewPipeline() },
		cs,
		engine.NewMetrics(0, time.Now()),
	)
	if err := sr.Run(context.Background()); err != nil {
		t.Fatalf("StreamRunner.Run: %v", err)
	}
	got := cs.count.Load()
	if got < 475 || got > 525 {
		t.Fatalf("expected emitted count in [475, 525], got %d", got)
	}
}

func TestStreamRunner_ScheduledAndManualSpike(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Mode = "stream"
	cfg.Rate = 100
	cfg.Duration = 600 * time.Millisecond
	cfg.Chaos.SpikeEvery = 300 * time.Millisecond
	cfg.Chaos.SpikeMult = 4
	cfg.Chaos.SpikeDur = 150 * time.Millisecond
	cfg.Seed = 42
	cfg.SeedSet = true
	cfg.Output.Sink = "stdout"
	cfg.ResolveDefaults()

	cs := &countingSink{}
	sr := engine.NewStreamRunner(
		cfg,
		func(uint64) preset.Generator { return iot.New(10, cfg.Seed) },
		func(uint64) *chaos.Pipeline { return chaos.NewPipeline() },
		cs,
		engine.NewMetrics(0, time.Now()),
	)
	if err := sr.Run(context.Background()); err != nil {
		t.Fatalf("scheduled spike run: %v", err)
	}
	// Baseline for 600ms at 100/s is ~60; with 150ms at 4x it should be ~105.
	if got := cs.count.Load(); got <= 80 {
		t.Fatalf("expected scheduled spike count > 80, got %d", got)
	}

	// Manual spike check.
	cfg2 := config.DefaultConfig()
	cfg2.Mode = "stream"
	cfg2.Rate = 100
	cfg2.Duration = 250 * time.Millisecond
	cfg2.Seed = 42
	cfg2.SeedSet = true
	cfg2.Output.Sink = "stdout"
	cfg2.ResolveDefaults()

	cs2 := &countingSink{}
	sr2 := engine.NewStreamRunner(
		cfg2,
		func(uint64) preset.Generator { return iot.New(10, cfg2.Seed) },
		func(uint64) *chaos.Pipeline { return chaos.NewPipeline() },
		cs2,
		engine.NewMetrics(0, time.Now()),
	)
	sr2.TriggerSpike(200 * time.Millisecond)
	if !sr2.InSpike() {
		t.Fatal("expected InSpike() == true after TriggerSpike")
	}
	if err := sr2.Run(context.Background()); err != nil {
		t.Fatalf("manual spike run: %v", err)
	}
	// Baseline for 250ms at 100/s is ~25; manual spike uses default 3x so ~65.
	if got := cs2.count.Load(); got <= 40 {
		t.Fatalf("expected manual spike count > 40, got %d", got)
	}
}

func TestStreamRunner_PauseAndResume(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Mode = "stream"
	cfg.Rate = 200
	cfg.Seed = 42
	cfg.SeedSet = true
	cfg.Output.Sink = "stdout"
	cfg.ResolveDefaults()

	cs := &countingSink{}
	sr := engine.NewStreamRunner(
		cfg,
		func(uint64) preset.Generator { return iot.New(10, cfg.Seed) },
		func(uint64) *chaos.Pipeline { return chaos.NewPipeline() },
		cs,
		engine.NewMetrics(0, time.Now()),
	)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- sr.Run(ctx) }()

	time.Sleep(100 * time.Millisecond)
	if paused := sr.TogglePause(); !paused || !sr.IsPaused() {
		t.Fatal("expected paused=true after first TogglePause")
	}
	time.Sleep(40 * time.Millisecond)
	before := cs.count.Load()
	time.Sleep(120 * time.Millisecond)
	after := cs.count.Load()
	if after != before {
		t.Fatalf("expected no events while paused, before=%d after=%d", before, after)
	}

	if paused := sr.TogglePause(); paused || sr.IsPaused() {
		t.Fatal("expected paused=false after second TogglePause")
	}
	time.Sleep(120 * time.Millisecond)
	resumed := cs.count.Load()
	if resumed <= after {
		t.Fatalf("expected events to resume, after=%d resumed=%d", after, resumed)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("expected nil error on graceful shutdown, got %v", err)
	}
}

func TestStreamRunner_GracefulShutdownFlushesSink(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Mode = "stream"
	cfg.Rate = 100
	cfg.Seed = 42
	cfg.SeedSet = true
	cfg.Output.Sink = "stdout"
	cfg.ResolveDefaults()

	cs := &countingSink{}
	sr := engine.NewStreamRunner(
		cfg,
		func(uint64) preset.Generator { return iot.New(10, cfg.Seed) },
		func(uint64) *chaos.Pipeline { return chaos.NewPipeline() },
		cs,
		engine.NewMetrics(0, time.Now()),
	)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- sr.Run(ctx) }()

	time.Sleep(60 * time.Millisecond)
	cancel()

	if err := <-done; err != nil {
		t.Fatalf("expected nil error on cancel, got %v", err)
	}
	if cs.flushes.Load() != 1 || cs.closes.Load() != 1 {
		t.Fatalf("expected Flush=1 Close=1, got Flush=%d Close=%d", cs.flushes.Load(), cs.closes.Load())
	}
}

type recordingStreamSink struct {
	mu       sync.Mutex
	events   []preset.Event
	writeErr error
	flushErr error
	closeErr error
	flushes  int
	closes   int
}

func (r *recordingStreamSink) Write(ev preset.Event) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.writeErr != nil {
		return r.writeErr
	}
	r.events = append(r.events, ev.Clone())
	return nil
}

func (r *recordingStreamSink) Flush() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.flushes++
	return r.flushErr
}

func (r *recordingStreamSink) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closes++
	return r.closeErr
}

func TestStreamRunner_HonorsExplicitStartTime(t *testing.T) {
	anchor := time.Date(2024, 6, 15, 12, 0, 0, 0, time.UTC)
	cfg := config.DefaultConfig()
	cfg.Mode = "stream"
	cfg.Rate = 100
	cfg.Duration = 100 * time.Millisecond
	cfg.StartTime = anchor
	cfg.StartTimeSet = true
	cfg.Seed = 42
	cfg.SeedSet = true
	cfg.Output.Sink = "stdout"
	cfg.ResolveDefaults()

	rs := &recordingStreamSink{}
	sr := engine.NewStreamRunner(
		cfg,
		func(uint64) preset.Generator { return iot.New(5, cfg.Seed) },
		func(uint64) *chaos.Pipeline { return chaos.NewPipeline() },
		rs,
		engine.NewMetrics(0, time.Now()),
	)
	if err := sr.Run(context.Background()); err != nil {
		t.Fatalf("StreamRunner.Run: %v", err)
	}
	if len(rs.events) == 0 {
		t.Fatal("expected emitted events")
	}
	maxTS := anchor.Add(5 * time.Second)
	for i, ev := range rs.events {
		if ev.EventTime.Before(anchor) || ev.EventTime.After(maxTS) {
			t.Fatalf("event %d EventTime=%v outside [%v, %v]", i, ev.EventTime, anchor, maxTS)
		}
		if ev.IngestedAt.Before(anchor) || ev.IngestedAt.After(maxTS) {
			t.Fatalf("event %d IngestedAt=%v outside [%v, %v]", i, ev.IngestedAt, anchor, maxTS)
		}
	}
}

func TestStreamRunner_PropagatesWriteFlushCloseErrors(t *testing.T) {
	newCfg := func() config.Config {
		cfg := config.DefaultConfig()
		cfg.Mode = "stream"
		cfg.Rate = 200
		cfg.Duration = 50 * time.Millisecond
		cfg.Seed = 42
		cfg.SeedSet = true
		cfg.Output.Sink = "stdout"
		cfg.ResolveDefaults()
		return cfg
	}

	writeErr := errors.New("write failed")
	flushErr := errors.New("flush failed")
	closeErr := errors.New("close failed")

	for _, tc := range []struct {
		name    string
		sink    *recordingStreamSink
		wantErr error
	}{
		{"write error", &recordingStreamSink{writeErr: writeErr}, writeErr},
		{"flush error", &recordingStreamSink{flushErr: flushErr}, flushErr},
		{"close error", &recordingStreamSink{closeErr: closeErr}, closeErr},
		{"write takes precedence", &recordingStreamSink{writeErr: writeErr, flushErr: flushErr, closeErr: closeErr}, writeErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sr := engine.NewStreamRunner(
				newCfg(),
				func(uint64) preset.Generator { return iot.New(5, 42) },
				func(uint64) *chaos.Pipeline { return chaos.NewPipeline() },
				tc.sink,
				engine.NewMetrics(0, time.Now()),
			)
			if err := sr.Run(context.Background()); !errors.Is(err, tc.wantErr) {
				t.Fatalf("expected %v, got %v", tc.wantErr, err)
			}
			if tc.sink.flushes != 1 || tc.sink.closes != 1 {
				t.Fatalf("expected Flush=1 Close=1, got Flush=%d Close=%d", tc.sink.flushes, tc.sink.closes)
			}
		})
	}
}
