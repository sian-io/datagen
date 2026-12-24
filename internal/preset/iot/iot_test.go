package iot

import (
	"math"
	"slices"
	"testing"
	"time"

	"github.com/sian-io/datagen/internal/engine"
)

func TestIoTGenerator_Deterministic(t *testing.T) {
	ts := time.Date(2026, 1, 1, 8, 0, 0, 0, time.UTC)
	ga := New(25, 42)
	gb := New(25, 42)
	ra := engine.NewBlockRNG(42, 0)
	rb := engine.NewBlockRNG(42, 0)

	for i := range uint64(100) {
		ea := ga.Next(ra, ts.Add(time.Duration(i)*time.Second), 0, i)
		eb := gb.Next(rb, ts.Add(time.Duration(i)*time.Second), 0, i)
		if ea.EventID != eb.EventID {
			t.Fatalf("seq %d: EventID mismatch %q != %q", i, ea.EventID, eb.EventID)
		}
		for _, col := range ga.Columns() {
			if col == "event_id" || col == "event_time" || col == "ingested_at" {
				continue
			}
			if ea.Fields[col] != eb.Fields[col] {
				t.Fatalf("seq %d col %s: %v != %v", i, col, ea.Fields[col], eb.Fields[col])
			}
		}
	}
}

func TestIoTGenerator_FleetSizeAndColumns(t *testing.T) {
	g := New(0, 1)
	if g.Name() != "iot" {
		t.Fatalf("expected name iot, got %q", g.Name())
	}
	wantCols := []string{
		"event_id", "device_id", "sensor_type", "event_time", "ingested_at",
		"temperature_c", "humidity_pct", "vibration_mm_s", "battery_pct",
	}
	if !slices.Equal(g.Columns(), wantCols) {
		t.Fatalf("unexpected columns: %v", g.Columns())
	}
	if len(g.devices) != 100 {
		t.Fatalf("expected default fleet size 100, got %d", len(g.devices))
	}
}

func TestIoTGenerator_SmoothRandomWalkBounds(t *testing.T) {
	ts := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	g := New(5, 99)
	rng := engine.NewBlockRNG(99, 0)
	prevTemp := make(map[string]float64)

	for i := range uint64(1000) {
		ev := g.Next(rng, ts.Add(time.Duration(i)*time.Second), 0, i)
		devID := ev.Fields["device_id"].(string)
		temp := ev.Fields["temperature_c"].(float64)
		hum := ev.Fields["humidity_pct"].(float64)
		vib := ev.Fields["vibration_mm_s"].(float64)
		bat := ev.Fields["battery_pct"].(float64)

		if hum < 0 || hum > 100 {
			t.Fatalf("humidity out of bounds: %v", hum)
		}
		if vib < 0 {
			t.Fatalf("vibration negative: %v", vib)
		}
		if bat < 5 || bat > 100 {
			t.Fatalf("battery out of bounds: %v", bat)
		}
		if prev, ok := prevTemp[devID]; ok && math.Abs(temp-prev) > 15 {
			t.Fatalf("device %s temperature jumped too far: %v -> %v", devID, prev, temp)
		}
		prevTemp[devID] = temp
	}
}

func TestIoTGenerator_DiurnalTemperatureCycle(t *testing.T) {
	midnight := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	noon := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

	const n = 200
	gm := New(n, 77)
	gn := New(n, 77)
	rm := engine.NewBlockRNG(77, 1)
	rn := engine.NewBlockRNG(77, 1)

	var sumMidnight, sumNoon float64
	for i := range uint64(n) {
		sumMidnight += gm.Next(rm, midnight, 1, i).Fields["temperature_c"].(float64)
		sumNoon += gn.Next(rn, noon, 1, i).Fields["temperature_c"].(float64)
	}
	if sumNoon/n <= sumMidnight/n {
		t.Fatalf("expected noon mean (%.2f) > midnight mean (%.2f)", sumNoon/n, sumMidnight/n)
	}
}

func TestFleet_NewGeneratorDeterminismAndIsolation(t *testing.T) {
	fleet := NewFleet(50, 42)
	ga := fleet.NewGenerator()
	gb := fleet.NewGenerator()

	if !slices.Equal(Columns(), ga.Columns()) {
		t.Fatalf("Columns() mismatch: %v vs %v", Columns(), ga.Columns())
	}
	if !slices.Equal(CriticalFields(), ga.CriticalFields()) {
		t.Fatalf("CriticalFields() mismatch: %v vs %v", CriticalFields(), ga.CriticalFields())
	}

	ts := time.Date(2026, 1, 1, 8, 0, 0, 0, time.UTC)
	ra := engine.NewBlockRNG(42, 0)
	rb := engine.NewBlockRNG(42, 0)
	// Advance ga first to verify gb state is isolated.
	ea := ga.Next(ra, ts, 0, 0)
	eb := gb.Next(rb, ts, 0, 0)
	if ea.EventID != eb.EventID || ea.Fields["temperature_c"] != eb.Fields["temperature_c"] {
		t.Fatalf("expected isolated deterministic generators, got %+v vs %+v", ea.Fields, eb.Fields)
	}

	allocs := testing.AllocsPerRun(50, func() {
		_ = fleet.NewGenerator()
	})
	if allocs > 3 {
		t.Fatalf("expected fleet.NewGenerator() allocs <= 3, got %.1f", allocs)
	}
}

func TestFleet_NewShardDisjointFullCoverage(t *testing.T) {
	const totalDevices = 10
	const totalShards = 4
	fleet := NewFleet(totalDevices, 42)
	ts := time.Date(2026, 1, 1, 8, 0, 0, 0, time.UTC)

	owner := make(map[string]int, totalDevices)
	for shard := range totalShards {
		g := fleet.NewShard(shard, totalShards)
		rng := engine.NewWorkerRNG(42, uint64(shard))
		for seq := range uint64(totalDevices * 3) {
			id := g.Next(rng, ts, uint64(shard), seq).Fields["device_id"].(string)
			if prev, exists := owner[id]; exists && prev != shard {
				t.Fatalf("device %s emitted by both shard %d and shard %d", id, prev, shard)
			}
			owner[id] = shard
		}
	}
	if len(owner) != totalDevices {
		t.Fatalf("expected %d devices across shards, got %d", totalDevices, len(owner))
	}
}
