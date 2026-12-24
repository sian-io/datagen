package chaos

import (
	"encoding/json/v2"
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

type MalformedRule struct {
	rate float64
}

func NewMalformedRule(rate float64) *MalformedRule {
	return &MalformedRule{rate: rate}
}

func (r *MalformedRule) Apply(ev preset.Event, rng *rand.Rand, _ time.Time) ([]preset.Event, StatsDelta) {
	if rng.Float64() >= r.rate {
		return []preset.Event{ev}, StatsDelta{}
	}

	cp := ev.Clone()
	cp.Malformed = true

	if rng.IntN(2) == 1 && len(cp.Fields) > 0 {
		var numericKeys []string
		for _, k := range slices.Sorted(maps.Keys(cp.Fields)) {
			switch cp.Fields[k].(type) {
			case float64, float32, int, int32, int64, uint, uint32, uint64:
				numericKeys = append(numericKeys, k)
			}
		}
		if len(numericKeys) > 0 {
			k := numericKeys[rng.IntN(len(numericKeys))]
			cp.Fields[k] = "CORRUPT_TYPE"
			return []preset.Event{cp}, StatsDelta{Malformed: 1}
		}
	}

	b, err := json.Marshal(cp, json.Deterministic(true))
	if err != nil || len(b) < 2 {
		cp.RawPayload = []byte("{broken")
	} else {
		cp.RawPayload = b[:len(b)/2]
	}
	return []preset.Event{cp}, StatsDelta{Malformed: 1}
}
