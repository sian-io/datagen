package chaos

import (
	"math/rand/v2"
	"time"

	"github.com/sian-io/datagen/internal/config"
	"github.com/sian-io/datagen/internal/preset"
)

const DefaultDupBufferSize = 1024

type StatsDelta struct {
	Duplicates int64
	Late       int64
	Nulls      int64
	Malformed  int64
}

func (d *StatsDelta) add(other StatsDelta) {
	d.Duplicates += other.Duplicates
	d.Late += other.Late
	d.Nulls += other.Nulls
	d.Malformed += other.Malformed
}

type Rule interface {
	Name() string
	Apply(ev preset.Event, rng *rand.Rand, now time.Time) ([]preset.Event, StatsDelta)
}

type Pipeline struct {
	rules []Rule
}

func NewPipeline(rules ...Rule) *Pipeline {
	return &Pipeline{rules: rules}
}

func (p *Pipeline) IsEmpty() bool {
	return p == nil || len(p.rules) == 0
}

func NewFromConfig(cfg config.ChaosConfig, criticalFields []string) *Pipeline {
	var rules []Rule
	if cfg.LateRate > 0 && cfg.LateMaxDelay > 0 {
		rules = append(rules, NewLateRule(cfg.LateRate, cfg.LateMaxDelay))
	}
	if cfg.DuplicateRate > 0 {
		rules = append(rules, NewDuplicateRule(cfg.DuplicateRate, DefaultDupBufferSize))
	}
	if cfg.NullRate > 0 {
		rules = append(rules, NewNullRule(cfg.NullRate, criticalFields))
	}
	if cfg.MalformedRate > 0 {
		rules = append(rules, NewMalformedRule(cfg.MalformedRate))
	}
	return NewPipeline(rules...)
}

func (p *Pipeline) Apply(ev preset.Event, rng *rand.Rand, now time.Time) ([]preset.Event, StatsDelta) {
	if p == nil || len(p.rules) == 0 {
		return []preset.Event{ev}, StatsDelta{}
	}

	current := []preset.Event{ev}
	var total StatsDelta
	for _, r := range p.rules {
		next := make([]preset.Event, 0, len(current))
		for _, item := range current {
			out, delta := r.Apply(item, rng, now)
			next = append(next, out...)
			total.add(delta)
		}
		current = next
	}
	return current, total
}
