package engine_test

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sian-io/datagen/internal/chaos"
	"github.com/sian-io/datagen/internal/config"
	"github.com/sian-io/datagen/internal/engine"
	"github.com/sian-io/datagen/internal/preset"
	"github.com/sian-io/datagen/internal/preset/iot"
	"github.com/sian-io/datagen/internal/sink/file"
)

type memSink struct {
	events   []preset.Event
	failAt   int
	failErr  error
	flushErr error
	closeErr error
	bytes    atomic.Int64
	flushed  atomic.Bool
	closed   atomic.Bool
}

type abortingMemSink struct {
	memSink
	aborted atomic.Bool
}

func (a *abortingMemSink) Abort() error {
	a.aborted.Store(true)
	return nil
}

func (m *memSink) Write(ev preset.Event) error {
	if m.failErr != nil && len(m.events) >= m.failAt {
		return m.failErr
	}
	m.events = append(m.events, ev.Clone())
	return nil
}

func (m *memSink) Flush() error {
	m.flushed.Store(true)
	m.bytes.Store(int64(len(m.events) * 100))
	return m.flushErr
}

func (m *memSink) Close() error {
	m.closed.Store(true)
	return m.closeErr
}

func (m *memSink) BytesWritten() int64 {
	return m.bytes.Load()
}

type discardSink struct{}

func (discardSink) Write(preset.Event) error { return nil }
func (discardSink) Flush() error             { return nil }
func (discardSink) Close() error             { return nil }

func hashEvents(t *testing.T, events []preset.Event, sort bool) [32]byte {
	t.Helper()
	items := make([][]byte, len(events))
	type keyed struct {
		block uint64
		seq   uint64
		data  []byte
	}
	keyedItems := make([]keyed, len(events))
	for i, ev := range events {
		b, err := json.Marshal(ev.FlatMap(), json.Deterministic(true))
		if err != nil {
			t.Fatalf("json.Marshal: %v", err)
		}
		keyedItems[i] = keyed{block: ev.BlockID, seq: ev.Seq, data: b}
	}
	if sort {
		slices.SortStableFunc(keyedItems, func(a, b keyed) int {
			if c := cmp.Compare(a.block, b.block); c != 0 {
				return c
			}
			if c := cmp.Compare(a.seq, b.seq); c != 0 {
				return c
			}
			return bytes.Compare(a.data, b.data)
		})
	}
	h := sha256.New()
	for i, k := range keyedItems {
		items[i] = k.data
		h.Write(k.data)
		h.Write([]byte{'\n'})
	}
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum
}

func runBatch(t *testing.T, rows int64, workers int, chaosCfg config.ChaosConfig) ([]preset.Event, *engine.Metrics) {
	t.Helper()
	cfg := config.DefaultConfig()
	cfg.Rows = rows
	cfg.Workers = workers
	cfg.Seed = 42
	cfg.SeedSet = true
	cfg.Chaos = chaosCfg
	cfg.ResolveDefaults()

	ms := &memSink{}
	metrics := engine.NewMetrics(rows, time.Now())
	genFactory := func(blockID uint64) preset.Generator {
		return iot.New(cfg.IoTDevices, cfg.Seed)
	}
	chaosFactory := func(blockID uint64) *chaos.Pipeline {
		return chaos.NewFromConfig(cfg.Chaos, iot.New(1, cfg.Seed).CriticalFields())
	}

	r := engine.NewBatchRunner(cfg, genFactory, chaosFactory, ms, metrics)
	if err := r.Run(context.Background()); err != nil {
		t.Fatalf("BatchRunner.Run: %v", err)
	}
	if !ms.flushed.Load() || !ms.closed.Load() {
		t.Fatal("expected Flush and Close to be called")
	}
	return ms.events, metrics
}

func TestBatchRunner_DeterminismWorkers1Vs4(t *testing.T) {
	cc := config.ChaosConfig{DuplicateRate: 0.03, NullRate: 0.01}
	ev1, m1 := runBatch(t, 25_000, 1, cc)
	ev4, m4 := runBatch(t, 25_000, 4, cc)

	if len(ev1) != len(ev4) {
		t.Fatalf("event count mismatch: w1=%d w4=%d", len(ev1), len(ev4))
	}
	if hashEvents(t, ev1, false) != hashEvents(t, ev4, false) {
		t.Fatal("raw order SHA-256 mismatch between workers=1 and workers=4")
	}
	if hashEvents(t, ev1, true) != hashEvents(t, ev4, true) {
		t.Fatal("sorted SHA-256 mismatch between workers=1 and workers=4")
	}
	s1 := m1.Snapshot(time.Now())
	s4 := m4.Snapshot(time.Now())
	if s1.Duplicates != s4.Duplicates || s1.Nulls != s4.Nulls {
		t.Fatalf("chaos counter mismatch: %+v vs %+v", s1, s4)
	}
}

func TestBatchRunner_EdgeRowCounts(t *testing.T) {
	for _, rows := range []int64{1, 10_001} {
		ev1, _ := runBatch(t, rows, 1, config.ChaosConfig{})
		ev8, _ := runBatch(t, rows, 8, config.ChaosConfig{})
		if int64(len(ev1)) != rows || int64(len(ev8)) != rows {
			t.Fatalf("rows=%d: got w1=%d w8=%d", rows, len(ev1), len(ev8))
		}
		if hashEvents(t, ev1, true) != hashEvents(t, ev8, true) {
			t.Fatalf("rows=%d: SHA-256 mismatch between workers=1 and workers=8", rows)
		}
	}
}

func TestBatchRunner_CancellationAndSinkError(t *testing.T) {
	t.Run("context canceled", func(t *testing.T) {
		cfg := config.DefaultConfig()
		cfg.Rows = 500_000
		cfg.Workers = 4
		cfg.Seed = 42
		cfg.SeedSet = true
		cfg.ResolveDefaults()

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		ms := &memSink{}
		r := engine.NewBatchRunner(
			cfg,
			func(uint64) preset.Generator { return iot.New(50, cfg.Seed) },
			func(uint64) *chaos.Pipeline { return chaos.NewPipeline() },
			ms,
			engine.NewMetrics(cfg.Rows, time.Now()),
		)
		err := r.Run(ctx)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		if !ms.flushed.Load() || !ms.closed.Load() {
			t.Fatal("expected Flush and Close on cancellation")
		}
	})

	t.Run("sink write error", func(t *testing.T) {
		cfg := config.DefaultConfig()
		cfg.Rows = 50_000
		cfg.Workers = 4
		cfg.Seed = 42
		cfg.SeedSet = true
		cfg.ResolveDefaults()

		sentinel := errors.New("disk full")
		ms := &memSink{failAt: 5, failErr: sentinel}
		r := engine.NewBatchRunner(
			cfg,
			func(uint64) preset.Generator { return iot.New(50, cfg.Seed) },
			func(uint64) *chaos.Pipeline { return chaos.NewPipeline() },
			ms,
			engine.NewMetrics(cfg.Rows, time.Now()),
		)
		err := r.Run(context.Background())
		if !errors.Is(err, sentinel) {
			t.Fatalf("expected %v, got %v", sentinel, err)
		}
		if !ms.flushed.Load() || !ms.closed.Load() {
			t.Fatal("expected Flush and Close on sink error")
		}
	})
}

func TestBatchRunner_AbortsSinkOnCancelAndError(t *testing.T) {
	t.Run("canceled context aborts", func(t *testing.T) {
		cfg := config.DefaultConfig()
		cfg.Rows = 100
		cfg.Workers = 1
		cfg.Seed = 42
		cfg.SeedSet = true
		cfg.ResolveDefaults()

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		ms := &abortingMemSink{}
		r := engine.NewBatchRunner(
			cfg,
			func(uint64) preset.Generator { return iot.New(5, cfg.Seed) },
			func(uint64) *chaos.Pipeline { return chaos.NewPipeline() },
			ms,
			engine.NewMetrics(cfg.Rows, time.Now()),
		)
		if err := r.Run(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		if !ms.aborted.Load() {
			t.Fatal("expected Abort() to be called on canceled batch run")
		}
		if ms.closed.Load() {
			t.Fatal("expected Close() not to be called after Abort()")
		}
	})

	t.Run("write error aborts", func(t *testing.T) {
		cfg := config.DefaultConfig()
		cfg.Rows = 100
		cfg.Workers = 1
		cfg.Seed = 42
		cfg.SeedSet = true
		cfg.ResolveDefaults()

		sentinel := errors.New("boom")
		ms := &abortingMemSink{memSink: memSink{failAt: 2, failErr: sentinel}}
		r := engine.NewBatchRunner(
			cfg,
			func(uint64) preset.Generator { return iot.New(5, cfg.Seed) },
			func(uint64) *chaos.Pipeline { return chaos.NewPipeline() },
			ms,
			engine.NewMetrics(cfg.Rows, time.Now()),
		)
		if err := r.Run(context.Background()); !errors.Is(err, sentinel) {
			t.Fatalf("expected %v, got %v", sentinel, err)
		}
		if !ms.aborted.Load() {
			t.Fatal("expected Abort() to be called on failed batch run")
		}
		if ms.closed.Load() {
			t.Fatal("expected Close() not to be called after Abort()")
		}
	})
}

func TestBatchRunner_FlushAndCloseErrorsPropagated(t *testing.T) {
	newCfg := func() config.Config {
		cfg := config.DefaultConfig()
		cfg.Rows = 10
		cfg.Workers = 1
		cfg.Seed = 42
		cfg.SeedSet = true
		cfg.ResolveDefaults()
		return cfg
	}

	t.Run("flush error", func(t *testing.T) {
		flushErr := errors.New("flush failed")
		ms := &memSink{flushErr: flushErr}
		r := engine.NewBatchRunner(
			newCfg(),
			func(uint64) preset.Generator { return iot.New(5, 42) },
			func(uint64) *chaos.Pipeline { return chaos.NewPipeline() },
			ms,
			engine.NewMetrics(10, time.Now()),
		)
		if err := r.Run(context.Background()); !errors.Is(err, flushErr) {
			t.Fatalf("expected %v, got %v", flushErr, err)
		}
	})

	t.Run("close error", func(t *testing.T) {
		closeErr := errors.New("close failed")
		ms := &memSink{closeErr: closeErr}
		r := engine.NewBatchRunner(
			newCfg(),
			func(uint64) preset.Generator { return iot.New(5, 42) },
			func(uint64) *chaos.Pipeline { return chaos.NewPipeline() },
			ms,
			engine.NewMetrics(10, time.Now()),
		)
		if err := r.Run(context.Background()); !errors.Is(err, closeErr) {
			t.Fatalf("expected %v, got %v", closeErr, err)
		}
	})

	t.Run("write error takes precedence over flush error", func(t *testing.T) {
		writeErr := errors.New("write failed")
		flushErr := errors.New("flush failed")
		ms := &memSink{failAt: 2, failErr: writeErr, flushErr: flushErr}
		r := engine.NewBatchRunner(
			newCfg(),
			func(uint64) preset.Generator { return iot.New(5, 42) },
			func(uint64) *chaos.Pipeline { return chaos.NewPipeline() },
			ms,
			engine.NewMetrics(10, time.Now()),
		)
		if err := r.Run(context.Background()); !errors.Is(err, writeErr) {
			t.Fatalf("expected %v, got %v", writeErr, err)
		}
	})
}

func TestBatchRunner_MetricsBytesUpdatedAfterFlush(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Rows = 10
	cfg.Workers = 1
	cfg.Seed = 42
	cfg.SeedSet = true
	cfg.ResolveDefaults()

	ms := &memSink{}
	metrics := engine.NewMetrics(10, time.Now())
	r := engine.NewBatchRunner(
		cfg,
		func(uint64) preset.Generator { return iot.New(5, 42) },
		func(uint64) *chaos.Pipeline { return chaos.NewPipeline() },
		ms,
		metrics,
	)
	if err := r.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := metrics.Snapshot(time.Now()).Bytes; got != 1000 {
		t.Fatalf("expected Bytes=1000 after deferred Flush, got %d", got)
	}
}

func TestBatchRunner_BoundedPendingBackpressure(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Rows = 80_000
	cfg.Workers = 2
	cfg.Seed = 42
	cfg.SeedSet = true
	cfg.ResolveDefaults()

	var maxDispatched atomic.Uint64
	var seenWhenBlock0Done atomic.Uint64

	r := engine.NewBatchRunner(
		cfg,
		func(blockID uint64) preset.Generator {
			for {
				cur := maxDispatched.Load()
				if blockID <= cur || maxDispatched.CompareAndSwap(cur, blockID) {
					break
				}
			}
			if blockID == 0 {
				time.Sleep(40 * time.Millisecond)
				seenWhenBlock0Done.Store(maxDispatched.Load())
			}
			return iot.New(10, 42)
		},
		func(uint64) *chaos.Pipeline { return chaos.NewPipeline() },
		discardSink{},
		engine.NewMetrics(cfg.Rows, time.Now()),
	)
	if err := r.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := seenWhenBlock0Done.Load(); got > 4 {
		t.Fatalf("expected bounded dispatch window <= 4 while block 0 stalled, got max blockID=%d", got)
	}
}

func TestBatchRunner_IoTReachesAllDevicesAboveBlockSize(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Rows = 12_000
	cfg.IoTDevices = 12_000
	cfg.Workers = 2
	cfg.Seed = 42
	cfg.SeedSet = true
	cfg.ResolveDefaults()

	fleet := iot.NewFleet(cfg.IoTDevices, cfg.Seed)
	ms := &memSink{}
	r := engine.NewBatchRunner(
		cfg,
		func(uint64) preset.Generator { return fleet.NewGenerator() },
		func(uint64) *chaos.Pipeline { return chaos.NewPipeline() },
		ms,
		nil,
	)
	if err := r.Run(context.Background()); err != nil {
		t.Fatalf("BatchRunner.Run: %v", err)
	}

	seen := make(map[string]struct{}, cfg.IoTDevices)
	for _, ev := range ms.events {
		seen[ev.Fields["device_id"].(string)] = struct{}{}
	}
	if len(seen) != cfg.IoTDevices {
		t.Fatalf("expected %d unique IoT devices, got %d", cfg.IoTDevices, len(seen))
	}
}

func TestCoreDecoupling_NoUIOrCLIImports(t *testing.T) {
	cmd := exec.Command("go", "list", "-f", "{{join .Imports \"\\n\"}}",
		"github.com/sian-io/datagen/internal/engine/...",
		"github.com/sian-io/datagen/internal/preset/...",
		"github.com/sian-io/datagen/internal/chaos/...",
		"github.com/sian-io/datagen/internal/sink/...",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go list failed: %v\n%s", err, out)
	}
	forbidden := []string{
		"github.com/sian-io/datagen/internal/tui",
		"github.com/sian-io/datagen/internal/cli",
		"github.com/spf13/cobra",
		"charm.land/",
	}
	for _, line := range strings.Split(string(out), "\n") {
		imp := strings.TrimSpace(line)
		for _, prefix := range forbidden {
			if strings.HasPrefix(imp, prefix) {
				t.Fatalf("forbidden core import detected: %s", imp)
			}
		}
	}
}

func TestBatchRunner_Throughput100kUnder2s(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Rows = 100_000
	cfg.Seed = 42
	cfg.SeedSet = true
	cfg.ResolveDefaults()

	outPath := filepath.Join(t.TempDir(), "iot.ndjson")
	s, err := file.NewNDJSONSink(outPath, "none")
	if err != nil {
		t.Fatal(err)
	}
	metrics := engine.NewMetrics(cfg.Rows, time.Now())
	r := engine.NewBatchRunner(
		cfg,
		func(uint64) preset.Generator { return iot.New(cfg.IoTDevices, cfg.Seed) },
		func(uint64) *chaos.Pipeline { return chaos.NewPipeline() },
		s,
		metrics,
	)

	start := time.Now()
	if err := r.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(start)
	if !raceEnabled && elapsed >= 2*time.Second {
		t.Fatalf("100k NDJSON batch took %v (expected < 2s)", elapsed)
	}
	t.Logf("100k NDJSON batch took %v (race=%v)", elapsed, raceEnabled)
	snap := metrics.Snapshot(time.Now())
	if snap.Events != 100_000 || snap.Bytes <= 0 {
		t.Fatalf("unexpected metrics snapshot: %+v", snap)
	}
}

func BenchmarkBatchRunnerIoT100k(b *testing.B) {
	cfg := config.DefaultConfig()
	cfg.Rows = 100_000
	cfg.Seed = 42
	cfg.SeedSet = true
	cfg.ResolveDefaults()

	b.ReportAllocs()
	for b.Loop() {
		r := engine.NewBatchRunner(
			cfg,
			func(uint64) preset.Generator { return iot.New(cfg.IoTDevices, cfg.Seed) },
			func(uint64) *chaos.Pipeline { return chaos.NewPipeline() },
			discardSink{},
			engine.NewMetrics(cfg.Rows, time.Now()),
		)
		if err := r.Run(context.Background()); err != nil {
			b.Fatal(err)
		}
	}
}
