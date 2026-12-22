package kafka

import (
	"encoding/json/v2"
	"testing"
	"time"

	"github.com/sian-io/datagen/internal/preset"
)

func TestKafkaMarshalRecord_PartitionKeysAndMalformed(t *testing.T) {
	ts := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	ev := preset.Event{
		Preset:     "iot",
		EventID:    "evt-99",
		EventTime:  ts,
		IngestedAt: ts,
		Fields: map[string]any{
			"device_id": "dev-0042",
			"user_id":   "user-00007",
		},
	}

	for _, tc := range []struct {
		field string
		want  string
	}{
		{"event_id", "evt-99"},
		{"device_id", "dev-0042"},
		{"user_id", "user-00007"},
	} {
		key, val, err := MarshalRecord(ev, tc.field)
		if err != nil {
			t.Fatalf("MarshalRecord(%s): %v", tc.field, err)
		}
		if string(key) != tc.want {
			t.Fatalf("field %s: got key=%q want %q", tc.field, string(key), tc.want)
		}
		var obj map[string]any
		if err := json.Unmarshal(val, &obj); err != nil {
			t.Fatalf("invalid JSON value: %v", err)
		}
	}

	bad := preset.Event{
		EventID:    "evt-bad",
		RawPayload: []byte("{broken"),
		Malformed:  true,
	}
	key, val, err := MarshalRecord(bad, "event_id")
	if err != nil {
		t.Fatalf("MarshalRecord malformed: %v", err)
	}
	if string(key) != "evt-bad" || string(val) != "{broken" {
		t.Fatalf("unexpected malformed record: key=%q val=%q", string(key), string(val))
	}
}

func TestKafkaSink_WriteFailsFastOnPriorProduceError(t *testing.T) {
	s := &KafkaSink{topic: "t", keyField: "event_id"}
	s.recordErr(errTestProduce)
	if err := s.Write(preset.Event{EventID: "e1"}); err != errTestProduce {
		t.Fatalf("expected Write to fail fast with %v, got %v", errTestProduce, err)
	}
}

var errTestProduce = testErr("broker rejected")

type testErr string

func (e testErr) Error() string { return string(e) }
