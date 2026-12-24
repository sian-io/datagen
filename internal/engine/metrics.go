package engine

import (
	"sync/atomic"
	"time"

	"github.com/sian-io/datagen/internal/chaos"
	"github.com/sian-io/datagen/internal/sink"
)

type MetricsSnapshot struct {
	Events       int64
	Target       int64
	Bytes        int64
	Duplicates   int64
	Late         int64
	Nulls        int64
	Malformed    int64
	Elapsed      time.Duration
	EventsPerSec float64
	MBPerSec     float64
}

type Metrics struct {
	target    int64
	startedAt time.Time

	events     atomic.Int64
	bytes      atomic.Int64
	duplicates atomic.Int64
	late       atomic.Int64
	nulls      atomic.Int64
	malformed  atomic.Int64
}

func NewMetrics(target int64, startedAt time.Time) *Metrics {
	return &Metrics{
		target:    target,
		startedAt: startedAt,
	}
}

func (m *Metrics) AddEvents(n int64)     { m.events.Add(n) }
func (m *Metrics) SetBytes(n int64)      { m.bytes.Store(n) }
func (m *Metrics) AddDuplicates(n int64) { m.duplicates.Add(n) }
func (m *Metrics) AddLate(n int64)       { m.late.Add(n) }
func (m *Metrics) AddNulls(n int64)      { m.nulls.Add(n) }
func (m *Metrics) AddMalformed(n int64)  { m.malformed.Add(n) }

func recordMetrics(m *Metrics, events int64, delta chaos.StatsDelta, bc sink.ByteCounter) {
	if m == nil {
		return
	}
	m.AddEvents(events)
	if delta.Duplicates > 0 {
		m.AddDuplicates(delta.Duplicates)
	}
	if delta.Late > 0 {
		m.AddLate(delta.Late)
	}
	if delta.Nulls > 0 {
		m.AddNulls(delta.Nulls)
	}
	if delta.Malformed > 0 {
		m.AddMalformed(delta.Malformed)
	}
	if bc != nil {
		m.SetBytes(bc.BytesWritten())
	}
}

func (m *Metrics) Snapshot(now time.Time) MetricsSnapshot {
	elapsed := now.Sub(m.startedAt)
	events := m.events.Load()
	bytes := m.bytes.Load()

	var eventsPerSec, mbPerSec float64
	if secs := elapsed.Seconds(); secs > 0 {
		eventsPerSec = float64(events) / secs
		mbPerSec = (float64(bytes) / (1024 * 1024)) / secs
	}

	return MetricsSnapshot{
		Events:       events,
		Target:       m.target,
		Bytes:        bytes,
		Duplicates:   m.duplicates.Load(),
		Late:         m.late.Load(),
		Nulls:        m.nulls.Load(),
		Malformed:    m.malformed.Load(),
		Elapsed:      elapsed,
		EventsPerSec: eventsPerSec,
		MBPerSec:     mbPerSec,
	}
}
