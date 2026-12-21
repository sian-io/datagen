package chaos

import (
	"math/rand/v2"
	"time"

	"github.com/sian-io/datagen/internal/preset"
)

type DuplicateRule struct {
	rate       float64
	bufferSize int
	buf        []preset.Event
	pos        int
}

func NewDuplicateRule(rate float64, bufferSize int) *DuplicateRule {
	if bufferSize <= 0 {
		bufferSize = DefaultDupBufferSize
	}
	return &DuplicateRule{
		rate:       rate,
		bufferSize: bufferSize,
		buf:        make([]preset.Event, 0, bufferSize),
	}
}

func (r *DuplicateRule) Name() string { return "duplicate" }

func (r *DuplicateRule) Apply(ev preset.Event, rng *rand.Rand, _ time.Time) ([]preset.Event, StatsDelta) {
	var out []preset.Event
	var delta StatsDelta

	if len(r.buf) > 0 && rng.Float64() < r.rate {
		dup := r.buf[rng.IntN(len(r.buf))].Clone()
		out = []preset.Event{ev, dup}
		delta.Duplicates = 1
	} else {
		out = []preset.Event{ev}
	}

	cloned := ev.Clone()
	if len(r.buf) < r.bufferSize {
		r.buf = append(r.buf, cloned)
	} else {
		r.buf[r.pos] = cloned
		r.pos = (r.pos + 1) % r.bufferSize
	}
	return out, delta
}
