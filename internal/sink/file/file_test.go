package file

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/csv"
	"encoding/json/v2"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/sian-io/datagen/internal/preset"
)

func sampleEvent(i int) preset.Event {
	ts := time.Date(2026, 1, 1, 12, 0, i, 0, time.UTC)
	return preset.Event{
		Preset:     "iot",
		EventID:    fmt.Sprintf("evt-%d", i),
		EventTime:  ts,
		IngestedAt: ts,
		Fields: map[string]any{
			"device_id":     fmt.Sprintf("dev-%04d", i+1),
			"temperature_c": 22.5 + float64(i),
			"humidity_pct":  50.0,
		},
	}
}

func TestNDJSONSink_DeterministicAndRoundtrip(t *testing.T) {
	dir := t.TempDir()
	p1 := filepath.Join(dir, "a.ndjson")
	p2 := filepath.Join(dir, "b.ndjson")

	for _, p := range []string{p1, p2} {
		s, err := NewNDJSONSink(p, "none")
		if err != nil {
			t.Fatalf("NewNDJSONSink: %v", err)
		}
		for i := range 2 {
			if err := s.Write(sampleEvent(i)); err != nil {
				t.Fatalf("Write: %v", err)
			}
		}
		if err := s.Flush(); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		if err := s.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if s.BytesWritten() <= 0 {
			t.Fatalf("expected BytesWritten > 0, got %d", s.BytesWritten())
		}
	}

	b1, err := os.ReadFile(p1)
	if err != nil {
		t.Fatal(err)
	}
	b2, err := os.ReadFile(p2)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(b1, b2) {
		t.Fatalf("expected identical deterministic NDJSON output:\n%s\nvs\n%s", b1, b2)
	}

	lines := strings.Split(strings.TrimSpace(string(b1)), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 lines, got %d", len(lines))
	}
	var rec map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &rec); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	if rec["event_id"] != "evt-0" || rec["device_id"] != "dev-0001" {
		t.Fatalf("unexpected decoded record: %+v", rec)
	}
}

func TestNDJSONSink_CompressionGzipAndZstd(t *testing.T) {
	dir := t.TempDir()
	for _, codec := range []string{"gzip", "zstd"} {
		t.Run(codec, func(t *testing.T) {
			p := filepath.Join(dir, "out.ndjson."+codec)
			s, err := NewNDJSONSink(p, codec)
			if err != nil {
				t.Fatalf("NewNDJSONSink(%s): %v", codec, err)
			}
			for i := range 50 {
				if err := s.Write(sampleEvent(i)); err != nil {
					t.Fatalf("Write: %v", err)
				}
			}
			if err := s.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			raw := readDecompressed(t, p, codec)
			lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
			if len(lines) != 50 {
				t.Fatalf("expected 50 lines, got %d", len(lines))
			}
		})
	}
}

func TestNDJSONSink_RawMalformedPassthrough(t *testing.T) {
	p := filepath.Join(t.TempDir(), "malformed.ndjson")
	s, err := NewNDJSONSink(p, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Write(preset.Event{RawPayload: []byte("{broken"), Malformed: true}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "{broken\n" {
		t.Fatalf("expected verbatim {broken\\n, got %q", string(got))
	}
}

func TestCSVSink_ColumnsNullsAndCompression(t *testing.T) {
	cols := []string{"event_id", "device_id", "event_time", "temperature_c"}
	dir := t.TempDir()

	for _, codec := range []string{"none", "gzip", "zstd"} {
		t.Run(codec, func(t *testing.T) {
			p := filepath.Join(dir, "out-"+codec+".csv")
			s, err := NewCSVSink(p, cols, codec)
			if err != nil {
				t.Fatalf("NewCSVSink(%s): %v", codec, err)
			}
			ev0 := sampleEvent(0)
			ev1 := sampleEvent(1)
			ev1.Fields["temperature_c"] = nil
			if err := s.Write(ev0); err != nil {
				t.Fatal(err)
			}
			if err := s.Write(ev1); err != nil {
				t.Fatal(err)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}

			raw := readDecompressed(t, p, codec)
			records, err := csv.NewReader(bytes.NewReader(raw)).ReadAll()
			if err != nil {
				t.Fatalf("csv.ReadAll: %v", err)
			}
			if len(records) != 3 {
				t.Fatalf("expected header + 2 rows, got %d", len(records))
			}
			if records[1][2] != ev0.EventTime.UTC().Format(time.RFC3339Nano) {
				t.Fatalf("unexpected timestamp format: %q", records[1][2])
			}
			if records[2][3] != "" {
				t.Fatalf("expected empty string for nil field, got %q", records[2][3])
			}
		})
	}
}

func TestFileSinks_CreateMissingParentDirs(t *testing.T) {
	base := t.TempDir()
	ndjsonPath := filepath.Join(base, "nested", "dir", "iot.ndjson")
	csvPath := filepath.Join(base, "nested", "dir", "iot.csv")

	ns, err := NewNDJSONSink(ndjsonPath, "none")
	if err != nil {
		t.Fatalf("NewNDJSONSink nested: %v", err)
	}
	if err := ns.Close(); err != nil {
		t.Fatal(err)
	}

	cs, err := NewCSVSink(csvPath, []string{"event_id"}, "none")
	if err != nil {
		t.Fatalf("NewCSVSink nested: %v", err)
	}
	if err := cs.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestFileSinks_FlushAndCloseErrorPropagation(t *testing.T) {
	dir := t.TempDir()

	ns, err := NewNDJSONSink(filepath.Join(dir, "a.ndjson"), "none")
	if err != nil {
		t.Fatal(err)
	}
	if err := ns.Close(); err != nil {
		t.Fatal(err)
	}
	if err := ns.Close(); err != nil {
		t.Fatalf("expected idempotent Close, got %v", err)
	}
	if err := ns.Write(sampleEvent(0)); err == nil {
		t.Fatal("expected error writing to closed NDJSONSink")
	}

	cs, err := NewCSVSink(filepath.Join(dir, "a.csv"), []string{"event_id"}, "none")
	if err != nil {
		t.Fatal(err)
	}
	if err := cs.Close(); err != nil {
		t.Fatal(err)
	}
	if err := cs.Close(); err != nil {
		t.Fatalf("expected idempotent Close, got %v", err)
	}
	if err := cs.Write(sampleEvent(0)); err == nil {
		t.Fatal("expected error writing to closed CSVSink")
	}
}

func readDecompressed(t *testing.T, path, codec string) []byte {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	var r io.Reader = f
	switch codec {
	case "none", "":
	case "gzip":
		gr, err := gzip.NewReader(f)
		if err != nil {
			t.Fatal(err)
		}
		defer gr.Close()
		r = gr
	case "zstd":
		zr, err := zstd.NewReader(f)
		if err != nil {
			t.Fatal(err)
		}
		defer zr.Close()
		r = zr
	default:
		t.Fatalf("unknown codec %q", codec)
	}
	data, err := io.ReadAll(bufio.NewReader(r))
	if err != nil {
		t.Fatal(err)
	}
	return data
}
