package preset

import (
	"encoding/json/v2"
	"math/rand/v2"
	"strings"
	"testing"
	"time"
)

func TestEvent_CloneDeepCopiesFieldsAndRaw(t *testing.T) {
	ts := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	orig := Event{
		Preset:     "iot",
		EventID:    "evt-1",
		EventTime:  ts,
		IngestedAt: ts,
		BlockID:    1,
		Seq:        2,
		Fields:     map[string]any{"device_id": "dev-0001", "temperature_c": 22.5},
		RawPayload: []byte(`{"a":1}`),
	}

	cloned := orig.Clone()
	cloned.Fields["device_id"] = "dev-9999"
	cloned.RawPayload[0] = '['

	if orig.Fields["device_id"] != "dev-0001" {
		t.Fatalf("expected original Fields untouched, got %v", orig.Fields["device_id"])
	}
	if string(orig.RawPayload) != `{"a":1}` {
		t.Fatalf("expected original RawPayload untouched, got %q", string(orig.RawPayload))
	}
}

func TestEvent_FlatMapAndKeyValue(t *testing.T) {
	ts := time.Date(2026, 1, 1, 12, 30, 0, 123, time.UTC)
	ev := Event{
		Preset:     "iot",
		EventID:    "evt-42",
		EventTime:  ts,
		IngestedAt: ts.Add(time.Second),
		Fields: map[string]any{
			"device_id":     "dev-0042",
			"temperature_c": nil,
		},
	}

	flat := ev.FlatMap()
	if flat["event_id"] != "evt-42" {
		t.Fatalf("expected event_id evt-42, got %v", flat["event_id"])
	}
	if flat["event_time"] != ts.UTC().Format(time.RFC3339Nano) {
		t.Fatalf("unexpected event_time: %v", flat["event_time"])
	}
	if flat["ingested_at"] != ts.Add(time.Second).UTC().Format(time.RFC3339Nano) {
		t.Fatalf("unexpected ingested_at: %v", flat["ingested_at"])
	}
	if v, ok := flat["temperature_c"]; !ok || v != nil {
		t.Fatalf("expected nil temperature_c key present, got ok=%v v=%v", ok, v)
	}

	if ev.KeyValue("event_id") != "evt-42" {
		t.Fatalf("expected KeyValue(event_id)=evt-42, got %q", ev.KeyValue("event_id"))
	}
	if ev.KeyValue("device_id") != "dev-0042" {
		t.Fatalf("expected KeyValue(device_id)=dev-0042, got %q", ev.KeyValue("device_id"))
	}
	if ev.KeyValue("temperature_c") != "" {
		t.Fatalf("expected empty KeyValue for nil field, got %q", ev.KeyValue("temperature_c"))
	}
	if ev.KeyValue("missing") != "" {
		t.Fatalf("expected empty KeyValue for missing field, got %q", ev.KeyValue("missing"))
	}
}

func TestFormatUUID_DeterministicV4Shape(t *testing.T) {
	a := FormatUUID(rand.New(rand.NewPCG(1, 2)))
	b := FormatUUID(rand.New(rand.NewPCG(1, 2)))

	if a != b {
		t.Fatalf("expected identical UUIDs, got %q != %q", a, b)
	}
	if len(a) != 36 {
		t.Fatalf("expected 36-char UUID, got len=%d (%q)", len(a), a)
	}
	if a[14] != '4' {
		t.Fatalf("expected UUID v4 marker '4' at index 14, got %q in %q", a[14], a)
	}
	if !strings.ContainsRune("89ab", rune(a[19])) {
		t.Fatalf("expected RFC 4122 variant nibble in 89ab at index 19, got %q in %q", a[19], a)
	}
}

func TestFormatUUID_SingleAllocationAndExactFormat(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	got := FormatUUID(rng)
	if len(got) != 36 || got[8] != '-' || got[13] != '-' || got[14] != '4' || got[18] != '-' || got[23] != '-' {
		t.Fatalf("invalid UUID v4 shape: %q", got)
	}
	allocs := testing.AllocsPerRun(100, func() {
		_ = FormatUUID(rng)
	})
	if allocs > 1 {
		t.Fatalf("expected FormatUUID allocs <= 1, got %.1f", allocs)
	}
}

func TestEvent_MarshalJSONToMatchesFlatMap(t *testing.T) {
	ts := time.Date(2026, 1, 1, 12, 30, 0, 123456789, time.UTC)
	cases := []struct {
		name string
		ev   Event
	}{
		{
			name: "iot",
			ev: Event{
				Preset:     "iot",
				EventID:    "evt-1",
				EventTime:  ts,
				IngestedAt: ts.Add(time.Second),
				Fields: map[string]any{
					"device_id":      "dev-0001",
					"sensor_type":    "hvac",
					"temperature_c":  22.5,
					"humidity_pct":   nil,
					"vibration_mm_s": 1.25,
					"battery_pct":    98.4,
				},
			},
		},
		{
			name: "ecommerce_with_nil_and_corrupt",
			ev: Event{
				Preset:     "ecommerce",
				EventID:    "evt-2",
				EventTime:  ts,
				IngestedAt: ts,
				Fields: map[string]any{
					"event_type":   "purchase_completed",
					"user_id":      "user-00001",
					"session_id":   "sess-abc",
					"order_id":     nil,
					"product_id":   "prod-0001",
					"category":     "books",
					"quantity":     2,
					"unit_price":   "CORRUPT_TYPE",
					"total_amount": float64(0),
				},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := json.Marshal(tc.ev, json.Deterministic(true))
			if err != nil {
				t.Fatalf("marshal Event: %v", err)
			}
			want, err := json.Marshal(tc.ev.FlatMap(), json.Deterministic(true))
			if err != nil {
				t.Fatalf("marshal FlatMap: %v", err)
			}
			if string(got) != string(want) {
				t.Fatalf("mismatch:\ngot:  %s\nwant: %s", got, want)
			}
		})
	}
}
