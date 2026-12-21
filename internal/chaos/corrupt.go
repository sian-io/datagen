package chaos

import (
	"maps"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/sian-io/datagen/internal/preset"
)

type NullRule struct {
	rate         float64
	targetFields []string
}

func NewNullRule(rate float64, targetFields []string) *NullRule {
	fields := make([]string, len(targetFields))
	copy(fields, targetFields)
	return &NullRule{
		rate:         rate,
		targetFields: fields,
	}
}

func (r *NullRule) Name() string { return "null" }

func (r *NullRule) Apply(ev preset.Event, rng *rand.Rand, _ time.Time) ([]preset.Event, StatsDelta) {
	if rng.Float64() >= r.rate || len(ev.Fields) == 0 {
		return []preset.Event{ev}, StatsDelta{}
	}

	candidates := r.targetFields
	if len(candidates) == 0 {
		candidates = slices.Sorted(maps.Keys(ev.Fields))
	}
	if len(candidates) == 0 {
		return []preset.Event{ev}, StatsDelta{}
	}

	field := candidates[rng.IntN(len(candidates))]
	if _, ok := ev.Fields[field]; !ok {
		return []preset.Event{ev}, StatsDelta{}
	}

	cp := ev.Clone()
	cp.Fields[field] = nil
	return []preset.Event{cp}, StatsDelta{Nulls: 1}
}
