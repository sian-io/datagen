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
