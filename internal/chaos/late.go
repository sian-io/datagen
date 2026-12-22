package chaos

import (
	"math/rand/v2"
	"time"

	"github.com/sian-io/datagen/internal/preset"
)

type LateRule struct {
	rate     float64
	maxDelay time.Duration
}

func NewLateRule(rate float64, maxDelay time.Duration) *LateRule {
	return &LateRule{
		rate:     rate,
		maxDelay: maxDelay,
	}
}

func (r *LateRule) Name() string { return "late" }

func (r *LateRule) Apply(ev preset.Event, rng *rand.Rand, _ time.Time) ([]preset.Event, StatsDelta) {
	if r.maxDelay <= 0 || rng.Float64() >= r.rate {
		return []preset.Event{ev}, StatsDelta{}
	}

	minDelay := time.Millisecond
	if r.maxDelay < minDelay {
		minDelay = 1
	}
	span := r.maxDelay - minDelay
	var delay time.Duration
	if span > 0 {
		delay = minDelay + time.Duration(rng.Int64N(int64(span)+1))
	} else {
		delay = minDelay
	}

	cp := ev.Clone()
	cp.EventTime = ev.EventTime.Add(-delay)
	return []preset.Event{cp}, StatsDelta{Late: 1}
}
