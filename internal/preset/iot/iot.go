package iot

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/sian-io/datagen/internal/preset"
)

var (
	sensorTypes = []string{"hvac", "motor", "compressor", "turbine"}
	columns     = []string{
		"event_id",
		"device_id",
		"sensor_type",
		"event_time",
		"ingested_at",
		"temperature_c",
		"humidity_pct",
		"vibration_mm_s",
		"battery_pct",
	}
	criticalFields = []string{
		"device_id",
		"temperature_c",
		"humidity_pct",
		"vibration_mm_s",
	}
)

type deviceState struct {
	id          string
	sensorType  string
	baseTemp    float64
	baseHum     float64
	baseVib     float64
	temperature float64
	humidity    float64
	vibration   float64
	battery     float64
}

type Fleet struct {
	devices []deviceState
}

func Columns() []string {
	out := make([]string, len(columns))
	copy(out, columns)
	return out
}

func CriticalFields() []string {
	out := make([]string, len(criticalFields))
	copy(out, criticalFields)
	return out
}

func NewFleet(deviceCount int, seed uint64) *Fleet {
	if deviceCount <= 0 {
		deviceCount = 100
	}
	rng := rand.New(rand.NewPCG(seed, 0x107))
	devices := make([]deviceState, deviceCount)
	for i := range deviceCount {
		baseTemp := 18.0 + rng.Float64()*24.0
		baseHum := 30.0 + rng.Float64()*40.0
		baseVib := 0.5 + rng.Float64()*4.5
		battery := 20.0 + rng.Float64()*80.0
		devices[i] = deviceState{
			id:          fmt.Sprintf("dev-%04d", i+1),
			sensorType:  sensorTypes[i%len(sensorTypes)],
			baseTemp:    baseTemp,
			baseHum:     baseHum,
			baseVib:     baseVib,
			temperature: baseTemp,
			humidity:    baseHum,
			vibration:   baseVib,
			battery:     battery,
		}
	}
	return &Fleet{devices: devices}
}

func (f *Fleet) Len() int { return len(f.devices) }

func (f *Fleet) NewGenerator() *Generator {
	return &Generator{devices: slices.Clone(f.devices)}
}

func (f *Fleet) NewShard(shardID, totalShards int) *Generator {
	if totalShards <= 1 || len(f.devices) == 0 {
		return f.NewGenerator()
	}
	shard := make([]deviceState, 0, (len(f.devices)+totalShards-1)/totalShards)
	for i := range f.devices {
		if i%totalShards == shardID {
			shard = append(shard, f.devices[i])
		}
	}
	if len(shard) == 0 {
		shard = append(shard, f.devices[shardID%len(f.devices)])
	}
	return &Generator{devices: shard}
}

type Generator struct {
	devices []deviceState
}

func New(deviceCount int, seed uint64) *Generator {
	return NewFleet(deviceCount, seed).NewGenerator()
}

func (g *Generator) Name() string { return "iot" }

func (g *Generator) Columns() []string {
	return Columns()
}

func (g *Generator) CriticalFields() []string {
	return CriticalFields()
}

func (g *Generator) Next(rng *rand.Rand, now time.Time, blockID, seq uint64) preset.Event {
	d := &g.devices[int(seq%uint64(len(g.devices)))]

	utc := now.UTC()
	hour := float64(utc.Hour()) + float64(utc.Minute())/60.0 + float64(utc.Second())/3600.0
	diurnal := 4.0 * math.Sin(2.0*math.Pi*(hour-6.0)/24.0)

	const alpha = 0.25
	d.temperature += alpha*((d.baseTemp+diurnal)-d.temperature) + 0.4*rng.NormFloat64()
	d.humidity += alpha*(d.baseHum-d.humidity) + 0.8*rng.NormFloat64()
	d.humidity = clamp(d.humidity, 0, 100)

	d.vibration += alpha*(d.baseVib-d.vibration) + 0.15*rng.NormFloat64()
	if d.vibration < 0 {
		d.vibration = 0
	}

	d.battery -= 0.05 + rng.Float64()*0.05
	if d.battery < 5 {
		d.battery = 100
	}

	return preset.Event{
		Preset:     "iot",
		EventID:    preset.FormatUUID(rng),
		EventTime:  utc,
		IngestedAt: utc,
		BlockID:    blockID,
		Seq:        seq,
		Fields: map[string]any{
			"device_id":      d.id,
			"sensor_type":    d.sensorType,
			"temperature_c":  round2(d.temperature),
			"humidity_pct":   round2(d.humidity),
			"vibration_mm_s": round2(d.vibration),
			"battery_pct":    round2(d.battery),
		},
	}
}

func clamp(v, lo, hi float64) float64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}
