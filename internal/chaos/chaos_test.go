package chaos

import (
	"encoding/json/jsontext"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/sian-io/datagen/internal/preset"
)

func makeEvent(i int) preset.Event {
	ts := time.Date(2026, 1, 1, 0, 0, i, 0, time.UTC)
	return preset.Event{
		Preset:     "iot",
		EventID:    fmt.Sprintf("evt-%d", i),
		EventTime:  ts,
		IngestedAt: ts,
		Fields: map[string]any{
			"device_id":     fmt.Sprintf("dev-%d", i%10),
			"temperature_c": float64(20 + i%5),
			"humidity_pct":  float64(50 + i%10),
		},
	}
}

func TestDuplicateRule_StatisticalRate100k(t *testing.T) {
	rule := NewDuplicateRule(0.05, DefaultDupBufferSize)
	rng := rand.New(rand.NewPCG(42, 0))
	seen := make(map[string]preset.Event, 100_000)

	var totalDups int64
	for i := range 100_000 {
		ev := makeEvent(i)
		out, delta := rule.Apply(ev, rng, ev.EventTime)
		totalDups += delta.Duplicates
		if len(out) == 2 {
			dup := out[1]
			orig, ok := seen[dup.EventID]
			if !ok {
				t.Fatalf("duplicate EventID %q was not seen before", dup.EventID)
			}
			dup.Fields["device_id"] = "mutated"
			if orig.Fields["device_id"] == "mutated" {
				t.Fatalf("mutating duplicate aliased original event %q", orig.EventID)
			}
		}
		seen[ev.EventID] = ev
	}

	rate := float64(totalDups) / 100_000.0
	if rate < 0.045 || rate > 0.055 {
		t.Fatalf("expected duplicate rate in [0.045, 0.055], got %.4f (%d dups)", rate, totalDups)
	}
}

func TestDuplicateRule_RingBufferBounded(t *testing.T) {
	rule := NewDuplicateRule(0.5, 8)
	rng := rand.New(rand.NewPCG(7, 1))
	for i := range 2000 {
		ev := makeEvent(i)
		_, _ = rule.Apply(ev, rng, ev.EventTime)
		if len(rule.buf) > 8 {
			t.Fatalf("ring buffer exceeded bound 8: got %d", len(rule.buf))
		}
	}
}

func TestNullRule_StatisticalRateAndIsolation(t *testing.T) {
	rule := NewNullRule(0.05, []string{"temperature_c", "humidity_pct"})
	rng := rand.New(rand.NewPCG(42, 1))

	var totalNulls int64
	for i := range 100_000 {
		ev := makeEvent(i)
		out, delta := rule.Apply(ev, rng, ev.EventTime)
		totalNulls += delta.Nulls
		if len(out) != 1 {
			t.Fatalf("expected 1 event, got %d", len(out))
		}
		if out[0].Fields["device_id"] == nil {
			t.Fatalf("non-targeted field device_id was set to nil")
		}
		if delta.Nulls == 1 {
			if out[0].Fields["temperature_c"] != nil && out[0].Fields["humidity_pct"] != nil {
				t.Fatalf("expected one targeted field to be nil, got %+v", out[0].Fields)
			}
		}
	}

	rate := float64(totalNulls) / 100_000.0
	if rate < 0.045 || rate > 0.055 {
		t.Fatalf("expected null rate in [0.045, 0.055], got %.4f (%d nulls)", rate, totalNulls)
	}
}

func TestPipeline_EmptyAndChained(t *testing.T) {
	ev := makeEvent(1)
	rng := rand.New(rand.NewPCG(1, 1))

	empty := NewPipeline()
	out, delta := empty.Apply(ev, rng, ev.EventTime)
	if len(out) != 1 || out[0].EventID != ev.EventID || delta != (StatsDelta{}) {
		t.Fatalf("unexpected empty pipeline output: len=%d delta=%+v", len(out), delta)
	}

	chained := NewPipeline(
		NewDuplicateRule(1.0, 4),
		NewNullRule(1.0, []string{"temperature_c"}),
	)
	_, _ = chained.Apply(makeEvent(0), rng, ev.EventTime)
	out, delta = chained.Apply(makeEvent(2), rng, ev.EventTime)
	if len(out) != 2 {
		t.Fatalf("expected 2 events from chained duplicate rule, got %d", len(out))
	}
	if delta.Duplicates != 1 || delta.Nulls != 2 {
		t.Fatalf("expected Duplicates=1 Nulls=2, got %+v", delta)
	}
}

func TestLateRule_DelaysEventTimePreservesIngestedAt(t *testing.T) {
	maxDelay := 45 * time.Minute
	rule := NewLateRule(0.2, maxDelay)
	rng := rand.New(rand.NewPCG(42, 2))

	var totalLate int64
	for i := range 10_000 {
		ev := makeEvent(i)
		origIngested := ev.IngestedAt
		out, delta := rule.Apply(ev, rng, ev.IngestedAt)
		if len(out) != 1 {
			t.Fatalf("expected 1 event, got %d", len(out))
		}
		if !out[0].IngestedAt.Equal(origIngested) {
			t.Fatalf("expected IngestedAt unchanged: got %v want %v", out[0].IngestedAt, origIngested)
		}
		if delta.Late == 1 {
			totalLate++
			delay := out[0].IngestedAt.Sub(out[0].EventTime)
			if delay < time.Millisecond || delay > maxDelay {
				t.Fatalf("late delay out of range [1ms, %v]: %v", maxDelay, delay)
			}
		}
	}

	rate := float64(totalLate) / 10_000.0
	if rate < 0.18 || rate > 0.22 {
		t.Fatalf("expected late rate in [0.18, 0.22], got %.4f (%d late)", rate, totalLate)
	}
}

func TestMalformedRule_TruncatedAndIncompatibleTypes(t *testing.T) {
	rule := NewMalformedRule(0.5)
	rng := rand.New(rand.NewPCG(42, 3))

	var malformedCount, truncatedCount, corruptTypeCount int64
	for i := range 1000 {
		ev := makeEvent(i)
		out, delta := rule.Apply(ev, rng, ev.EventTime)
		if len(out) != 1 {
			t.Fatalf("expected 1 event, got %d", len(out))
		}
		if delta.Malformed == 1 {
			malformedCount++
			if !out[0].Malformed {
				t.Fatal("expected Malformed=true when delta.Malformed==1")
			}
			if len(out[0].RawPayload) > 0 {
				if jsontext.Value(out[0].RawPayload).IsValid() {
					t.Fatalf("expected truncated invalid JSON, got %q", string(out[0].RawPayload))
				}
				truncatedCount++
			} else {
				found := false
				for _, v := range out[0].Fields {
					if s, ok := v.(string); ok && s == "CORRUPT_TYPE" {
						found = true
						break
					}
				}
				if !found {
					t.Fatalf("expected CORRUPT_TYPE field value, got %+v", out[0].Fields)
				}
				corruptTypeCount++
			}
		}
	}

	if malformedCount == 0 || truncatedCount == 0 || corruptTypeCount == 0 {
		t.Fatalf("expected both truncated and CORRUPT_TYPE events: malformed=%d truncated=%d corruptType=%d",
			malformedCount, truncatedCount, corruptTypeCount)
	}
}

func TestPipeline_IsEmpty(t *testing.T) {
	var nilPipe *Pipeline
	if !nilPipe.IsEmpty() {
		t.Fatal("expected nil Pipeline.IsEmpty() == true")
	}
	if !NewPipeline().IsEmpty() {
		t.Fatal("expected empty Pipeline.IsEmpty() == true")
	}
	if NewPipeline(NewNullRule(0.1, nil)).IsEmpty() {
		t.Fatal("expected non-empty Pipeline.IsEmpty() == false")
	}
}

func TestMalformedRule_CorruptsMultipleNumericFields(t *testing.T) {
	rule := NewMalformedRule(1.0)
	rng := rand.New(rand.NewPCG(42, 9))

	corrupted := make(map[string]int)
	for i := range 200 {
		ev := makeEvent(i)
		out, _ := rule.Apply(ev, rng, ev.EventTime)
		for k, v := range out[0].Fields {
			if s, ok := v.(string); ok && s == "CORRUPT_TYPE" {
				corrupted[k]++
			}
		}
	}
	if corrupted["humidity_pct"] == 0 || corrupted["temperature_c"] == 0 {
		t.Fatalf("expected both humidity_pct and temperature_c corrupted, got %+v", corrupted)
	}
}
