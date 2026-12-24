package engine

import (
	"sync"
	"testing"
	"time"

	"github.com/sian-io/datagen/internal/chaos"
)

func TestNewBlockRNG_DeterministicAndPartitioned(t *testing.T) {
	a := NewBlockRNG(42, 7)
	b := NewBlockRNG(42, 7)
	c := NewBlockRNG(42, 8)

	sameCount := 0
	for range 10 {
		va := a.Uint64()
		vb := b.Uint64()
		vc := c.Uint64()
		if va != vb {
			t.Fatalf("expected identical stream for same (seed, blockID), got %d != %d", va, vb)
		}
		if va == vc {
			sameCount++
		}
	}
	if sameCount == 10 {
		t.Fatal("expected distinct streams for different blockIDs")
	}

	wa := NewWorkerRNG(42, 1)
	wb := NewWorkerRNG(42, 1)
	if wa.Uint64() != wb.Uint64() {
		t.Fatal("expected identical stream for same (seed, workerID)")
	}
}

func TestMetrics_ConcurrentSnapshots(t *testing.T) {
	started := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	m := NewMetrics(800, started)

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 100 {
				m.AddEvents(1)
				m.AddDuplicates(1)
				m.AddLate(1)
				m.AddNulls(1)
				m.AddMalformed(1)
				_ = m.Snapshot(started.Add(time.Second))
			}
		})
	}
	wg.Wait()

	snap := m.Snapshot(started.Add(2 * time.Second))
	if snap.Events != 800 || snap.Target != 800 {
		t.Fatalf("expected 800/800 events, got %d/%d", snap.Events, snap.Target)
	}
	if snap.Duplicates != 800 || snap.Late != 800 || snap.Nulls != 800 || snap.Malformed != 800 {
		t.Fatalf("unexpected chaos counters: %+v", snap)
	}
	if snap.EventsPerSec <= 0 {
		t.Fatalf("expected positive rate, got %+v", snap)
	}

	m.SetBytes(2048)
	if got := m.Snapshot(started.Add(2 * time.Second)).Bytes; got != 2048 {
		t.Fatalf("expected SetBytes(2048), got %d", got)
	}
	if m.Snapshot(started.Add(2*time.Second)).MBPerSec <= 0 {
		t.Fatal("expected positive MBPerSec after SetBytes")
	}

	// Verify recordMetrics helper updates all counters and guards nil Metrics.
	recordMetrics(nil, 10, chaos.StatsDelta{Duplicates: 1}, nil)
	m2 := NewMetrics(10, started)
	recordMetrics(m2, 5, chaos.StatsDelta{Duplicates: 1, Late: 2, Nulls: 3, Malformed: 4}, nil)
	s2 := m2.Snapshot(started.Add(time.Second))
	if s2.Events != 5 || s2.Duplicates != 1 || s2.Late != 2 || s2.Nulls != 3 || s2.Malformed != 4 {
		t.Fatalf("unexpected recordMetrics snapshot: %+v", s2)
	}
}
