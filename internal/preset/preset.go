package preset

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"maps"
	"math/rand/v2"
	"time"
)

type Event struct {
	Preset     string
	EventID    string
	EventTime  time.Time
	IngestedAt time.Time
	BlockID    uint64
	Seq        uint64
	Fields     map[string]any
	RawPayload []byte
	Malformed  bool
}

func (e Event) Clone() Event {
	cp := e
	if e.Fields != nil {
		cp.Fields = maps.Clone(e.Fields)
	}
	if e.RawPayload != nil {
		cp.RawPayload = bytes.Clone(e.RawPayload)
	}
	return cp
}

func (e Event) FlatMap() map[string]any {
	out := make(map[string]any, len(e.Fields)+3)
	out["event_id"] = e.EventID
	out["event_time"] = e.EventTime.UTC().Format(time.RFC3339Nano)
	out["ingested_at"] = e.IngestedAt.UTC().Format(time.RFC3339Nano)
	for k, v := range e.Fields {
		out[k] = v
	}
	return out
}

func (e Event) KeyValue(field string) string {
	switch field {
	case "event_id":
		return e.EventID
	case "event_time":
		return e.EventTime.UTC().Format(time.RFC3339Nano)
	case "ingested_at":
		return e.IngestedAt.UTC().Format(time.RFC3339Nano)
	}
	v, ok := e.Fields[field]
	if !ok || v == nil {
		return ""
	}
	return fmt.Sprint(v)
}

// FormatUUID generates a deterministic RFC 4122 v4 UUID using the provided PRNG.
func FormatUUID(rng *rand.Rand) string {
	var b [16]byte
	binary.LittleEndian.PutUint64(b[0:8], rng.Uint64())
	binary.LittleEndian.PutUint64(b[8:16], rng.Uint64())
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

type Generator interface {
	Name() string
	Columns() []string
	CriticalFields() []string
	Next(rng *rand.Rand, now time.Time, blockID, seq uint64) Event
}

type IoTRecord struct {
	EventID      string   `parquet:"event_id"`
	DeviceID     *string  `parquet:"device_id,optional"`
	SensorType   string   `parquet:"sensor_type"`
	EventTime    string   `parquet:"event_time"`
	IngestedAt   string   `parquet:"ingested_at"`
	TemperatureC *float64 `parquet:"temperature_c,optional"`
	HumidityPct  *float64 `parquet:"humidity_pct,optional"`
	VibrationMmS *float64 `parquet:"vibration_mm_s,optional"`
	BatteryPct   float64  `parquet:"battery_pct"`
}

type EcommerceRecord struct {
	EventID     string   `parquet:"event_id"`
	EventType   string   `parquet:"event_type"`
	EventTime   string   `parquet:"event_time"`
	IngestedAt  string   `parquet:"ingested_at"`
	UserID      *string  `parquet:"user_id,optional"`
	SessionID   string   `parquet:"session_id"`
	OrderID     *string  `parquet:"order_id,optional"`
	ProductID   *string  `parquet:"product_id,optional"`
	Category    string   `parquet:"category"`
	Quantity    int32    `parquet:"quantity"`
	UnitPrice   float64  `parquet:"unit_price"`
	TotalAmount *float64 `parquet:"total_amount,optional"`
}

func EventToIoTRecord(ev Event) IoTRecord {
	return IoTRecord{
		EventID:      ev.EventID,
		DeviceID:     optString(ev.Fields, "device_id"),
		SensorType:   reqString(ev.Fields, "sensor_type"),
		EventTime:    ev.EventTime.UTC().Format(time.RFC3339Nano),
		IngestedAt:   ev.IngestedAt.UTC().Format(time.RFC3339Nano),
		TemperatureC: optFloat64(ev.Fields, "temperature_c"),
		HumidityPct:  optFloat64(ev.Fields, "humidity_pct"),
		VibrationMmS: optFloat64(ev.Fields, "vibration_mm_s"),
		BatteryPct:   reqFloat64(ev.Fields, "battery_pct"),
	}
}

func EventToEcommerceRecord(ev Event) EcommerceRecord {
	return EcommerceRecord{
		EventID:     ev.EventID,
		EventType:   reqString(ev.Fields, "event_type"),
		EventTime:   ev.EventTime.UTC().Format(time.RFC3339Nano),
		IngestedAt:  ev.IngestedAt.UTC().Format(time.RFC3339Nano),
		UserID:      optString(ev.Fields, "user_id"),
		SessionID:   reqString(ev.Fields, "session_id"),
		OrderID:     optString(ev.Fields, "order_id"),
		ProductID:   optString(ev.Fields, "product_id"),
		Category:    reqString(ev.Fields, "category"),
		Quantity:    reqInt32(ev.Fields, "quantity"),
		UnitPrice:   reqFloat64(ev.Fields, "unit_price"),
		TotalAmount: optFloat64(ev.Fields, "total_amount"),
	}
}

func reqString(m map[string]any, key string) string {
	s, ok := m[key].(string)
	if !ok {
		return ""
	}
	return s
}

func optString(m map[string]any, key string) *string {
	s, ok := m[key].(string)
	if !ok {
		return nil
	}
	return &s
}

func reqFloat64(m map[string]any, key string) float64 {
	if p := optFloat64(m, key); p != nil {
		return *p
	}
	return 0
}

func optFloat64(m map[string]any, key string) *float64 {
	switch v := m[key].(type) {
	case float64:
		return &v
	case float32:
		f := float64(v)
		return &f
	case int:
		f := float64(v)
		return &f
	case int32:
		f := float64(v)
		return &f
	case int64:
		f := float64(v)
		return &f
	default:
		return nil
	}
}

func reqInt32(m map[string]any, key string) int32 {
	switch v := m[key].(type) {
	case int:
		return int32(v)
	case int32:
		return v
	case int64:
		return int32(v)
	case float64:
		return int32(v)
	default:
		return 0
	}
}
