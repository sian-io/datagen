package file

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"

	"github.com/sian-io/datagen/internal/preset"
)

func TestParquetSink_IoTRoundtripSnappyAndZstd(t *testing.T) {
	dir := t.TempDir()
	baseTime := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

	for _, codec := range []string{"snappy", "zstd"} {
		t.Run(codec, func(t *testing.T) {
			path := filepath.Join(dir, "iot-"+codec+".parquet")
			s, err := NewParquetSink(path, "iot", codec)
			if err != nil {
				t.Fatalf("NewParquetSink: %v", err)
			}
			for i := range 100 {
				var temp any = 20.0 + float64(i)*0.5
				if i == 17 {
					temp = nil
				}
				ev := preset.Event{
					Preset:     "iot",
					EventID:    fmt.Sprintf("evt-%03d", i),
					EventTime:  baseTime.Add(time.Duration(i) * time.Second),
					IngestedAt: baseTime.Add(time.Duration(i) * time.Second),
					Fields: map[string]any{
						"device_id":      fmt.Sprintf("dev-%04d", i%10+1),
						"sensor_type":    "hvac",
						"temperature_c":  temp,
						"humidity_pct":   55.0,
						"vibration_mm_s": 1.2,
						"battery_pct":    88.5,
					},
				}
				if err := s.Write(ev); err != nil {
					t.Fatalf("Write(%d): %v", i, err)
				}
			}
			if err := s.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if s.BytesWritten() <= 0 {
				t.Fatalf("expected BytesWritten > 0, got %d", s.BytesWritten())
			}

			rows, err := parquet.ReadFile[preset.IoTRecord](path)
			if err != nil {
				t.Fatalf("parquet.ReadFile: %v", err)
			}
			if len(rows) != 100 {
				t.Fatalf("expected 100 rows, got %d", len(rows))
			}
			if rows[17].TemperatureC != nil {
				t.Fatalf("expected nil TemperatureC at row 17, got %v", *rows[17].TemperatureC)
			}
			if rows[0].TemperatureC == nil || *rows[0].TemperatureC != 20.0 {
				t.Fatalf("unexpected row 0 TemperatureC: %v", rows[0].TemperatureC)
			}
		})
	}
}

func TestParquetSink_EcommerceRoundtripWithNulls(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ecommerce.parquet")
	baseTime := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

	s, err := NewParquetSink(path, "ecommerce", "snappy")
	if err != nil {
		t.Fatalf("NewParquetSink: %v", err)
	}
	for i := range 100 {
		var orderID any = fmt.Sprintf("ord-%03d", i)
		var total any = 49.99
		if i%5 == 0 {
			orderID = nil
			total = nil
		}
		ev := preset.Event{
			Preset:     "ecommerce",
			EventID:    fmt.Sprintf("evt-%03d", i),
			EventTime:  baseTime.Add(time.Duration(i) * time.Second),
			IngestedAt: baseTime.Add(time.Duration(i) * time.Second),
			Fields: map[string]any{
				"event_type":   "purchase_completed",
				"user_id":      fmt.Sprintf("user-%05d", i+1),
				"session_id":   fmt.Sprintf("sess-%03d", i),
				"order_id":     orderID,
				"product_id":   fmt.Sprintf("prod-%04d", i+1),
				"category":     "electronics",
				"quantity":     2,
				"unit_price":   24.995,
				"total_amount": total,
			},
		}
		if err := s.Write(ev); err != nil {
			t.Fatalf("Write(%d): %v", i, err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	rows, err := parquet.ReadFile[preset.EcommerceRecord](path)
	if err != nil {
		t.Fatalf("parquet.ReadFile: %v", err)
	}
	if len(rows) != 100 {
		t.Fatalf("expected 100 rows, got %d", len(rows))
	}
	if rows[0].OrderID != nil || rows[0].TotalAmount != nil {
		t.Fatalf("expected nil OrderID and TotalAmount at row 0, got %+v", rows[0])
	}
	if rows[1].OrderID == nil || *rows[1].OrderID != "ord-001" {
		t.Fatalf("unexpected row 1 OrderID: %+v", rows[1].OrderID)
	}
	if rows[1].Quantity != 2 {
		t.Fatalf("expected Quantity=2, got %d", rows[1].Quantity)
	}
}

func TestParquetSink_MalformedTypeSafeNoPanic(t *testing.T) {
	ev := preset.Event{
		Preset:     "iot",
		EventID:    "evt-bad",
		EventTime:  time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		IngestedAt: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		Fields: map[string]any{
			"device_id":     12345,
			"temperature_c": "CORRUPT_TYPE",
			"humidity_pct":  "CORRUPT_TYPE",
			"battery_pct":   "CORRUPT_TYPE",
		},
	}
	rec := preset.EventToIoTRecord(ev)
	if rec.TemperatureC != nil || rec.HumidityPct != nil || rec.DeviceID != nil {
		t.Fatalf("expected nil pointers for mismatched types, got %+v", rec)
	}
}
