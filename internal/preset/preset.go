package preset

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"slices"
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

// MarshalJSONTo writes the flattened event directly as a deterministic JSON object
// without allocating an intermediate map.
func (e Event) MarshalJSONTo(enc *jsontext.Encoder) error {
	var keyBuf [16]string
	keys := keyBuf[:0]
	for k := range e.Fields {
		keys = append(keys, k)
	}
	if _, ok := e.Fields["event_id"]; !ok {
		keys = append(keys, "event_id")
	}
	if _, ok := e.Fields["event_time"]; !ok {
		keys = append(keys, "event_time")
	}
	if _, ok := e.Fields["ingested_at"]; !ok {
		keys = append(keys, "ingested_at")
	}
	slices.Sort(keys)

	if err := enc.WriteToken(jsontext.BeginObject); err != nil {
		return err
	}
	var tsBuf [64]byte
	for _, k := range keys {
		if err := enc.WriteToken(jsontext.String(k)); err != nil {
			return err
		}
		if v, ok := e.Fields[k]; ok {
			var err error
			switch tv := v.(type) {
			case nil:
				err = enc.WriteToken(jsontext.Null)
			case string:
				err = enc.WriteToken(jsontext.String(tv))
			case float64:
				err = enc.WriteToken(jsontext.Float(tv))
			case float32:
				err = enc.WriteToken(jsontext.Float(float64(tv)))
			case int:
				err = enc.WriteToken(jsontext.Int(int64(tv)))
			case int32:
				err = enc.WriteToken(jsontext.Int(int64(tv)))
			case int64:
				err = enc.WriteToken(jsontext.Int(tv))
			case uint64:
				err = enc.WriteToken(jsontext.Uint(tv))
			case bool:
				err = enc.WriteToken(jsontext.Bool(tv))
			default:
				err = json.MarshalEncode(enc, tv)
			}
			if err != nil {
				return err
			}
			continue
		}
		switch k {
		case "event_id":
			if err := enc.WriteToken(jsontext.String(e.EventID)); err != nil {
				return err
			}
		case "event_time":
			ts := e.EventTime.UTC().AppendFormat(tsBuf[:0], time.RFC3339Nano)
			if err := enc.WriteToken(jsontext.String(string(ts))); err != nil {
				return err
			}
		case "ingested_at":
			ts := e.IngestedAt.UTC().AppendFormat(tsBuf[:0], time.RFC3339Nano)
			if err := enc.WriteToken(jsontext.String(string(ts))); err != nil {
				return err
			}
		}
	}
	return enc.WriteToken(jsontext.EndObject)
}

// FormatUUID generates a deterministic RFC 4122 v4 UUID using the provided PRNG.
func FormatUUID(rng *rand.Rand) string {
	var b [16]byte
	binary.LittleEndian.PutUint64(b[0:8], rng.Uint64())
	binary.LittleEndian.PutUint64(b[8:16], rng.Uint64())
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	var out [36]byte
	hex.Encode(out[0:8], b[0:4])
	out[8] = '-'
	hex.Encode(out[9:13], b[4:6])
	out[13] = '-'
	hex.Encode(out[14:18], b[6:8])
	out[18] = '-'
	hex.Encode(out[19:23], b[8:10])
	out[23] = '-'
	hex.Encode(out[24:36], b[10:16])
	return string(out[:])
}

// Round2 rounds v to two decimal places.
func Round2(v float64) float64 {
	return math.Round(v*100) / 100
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
