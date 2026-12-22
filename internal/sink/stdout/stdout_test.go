package stdout

import (
	"bytes"
	"encoding/json/v2"
	"strings"
	"testing"
	"time"

	"github.com/sian-io/datagen/internal/preset"
)

func TestStdoutSink_DeterministicNDJSONAndMalformed(t *testing.T) {
	var buf1, buf2 bytes.Buffer
	ts := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	ev := preset.Event{
		Preset:     "iot",
		EventID:    "evt-1",
		EventTime:  ts,
		IngestedAt: ts,
		Fields: map[string]any{
			"device_id":     "dev-0001",
			"temperature_c": 22.5,
			"humidity_pct":  50.0,
		},
	}

	s1 := New(&buf1)
	s2 := New(&buf2)
	if err := s1.Write(ev); err != nil {
		t.Fatal(err)
	}
	if err := s2.Write(ev); err != nil {
		t.Fatal(err)
	}
	if err := s1.Write(preset.Event{RawPayload: []byte("{broken"), Malformed: true}); err != nil {
		t.Fatal(err)
	}
	if err := s1.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := s1.Close(); err != nil {
		t.Fatal(err)
	}
	if s1.BytesWritten() != int64(buf1.Len()) {
		t.Fatalf("expected BytesWritten=%d, got %d", buf1.Len(), s1.BytesWritten())
	}

	lines := strings.Split(strings.TrimSuffix(buf1.String(), "\n"), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 lines, got %d: %q", len(lines), buf1.String())
	}
	if lines[0]+"\n" != buf2.String() {
		t.Fatalf("expected deterministic NDJSON line, got %q vs %q", lines[0], buf2.String())
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &m); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	if lines[1] != "{broken" {
		t.Fatalf("expected raw malformed line {broken, got %q", lines[1])
	}
}
