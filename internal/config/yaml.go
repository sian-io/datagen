package config

import (
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

type yamlOutput struct {
	Sink          *string           `yaml:"sink"`
	Format        *string           `yaml:"format"`
	Compression   *string           `yaml:"compression"`
	Target        *string           `yaml:"target"`
	S3Endpoint    *string           `yaml:"s3_endpoint"`
	S3Region      *string           `yaml:"s3_region"`
	HTTPBatchSize *int              `yaml:"http_batch_size"`
	HTTPTimeout   *string           `yaml:"http_timeout"`
	HTTPHeaders   map[string]string `yaml:"http_headers"`
	KafkaBrokers  []string          `yaml:"kafka_brokers"`
	KafkaTopic    *string           `yaml:"kafka_topic"`
	KafkaKey      *string           `yaml:"kafka_key"`
}

type yamlChaos struct {
	DuplicateRate *float64 `yaml:"duplicate_rate"`
	LateRate      *float64 `yaml:"late_rate"`
	LateMaxDelay  *string  `yaml:"late_max_delay"`
	NullRate      *float64 `yaml:"null_rate"`
	MalformedRate *float64 `yaml:"malformed_rate"`
	SpikeEvery    *string  `yaml:"spike_every"`
	SpikeMult     *float64 `yaml:"spike_mult"`
	SpikeDur      *string  `yaml:"spike_dur"`
}

type yamlConfig struct {
	Mode              *string     `yaml:"mode"`
	Preset            *string     `yaml:"preset"`
	Rows              *int64      `yaml:"rows"`
	Rate              *float64    `yaml:"rate"`
	Duration          *string     `yaml:"duration"`
	Seed              *uint64     `yaml:"seed"`
	Workers           *int        `yaml:"workers"`
	StartTime         *string     `yaml:"start_time"`
	IoTDevices        *int        `yaml:"iot_devices"`
	EcommerceUsers    *int        `yaml:"ecommerce_users"`
	EcommerceProducts *int        `yaml:"ecommerce_products"`
	Output            *yamlOutput `yaml:"output"`
	Chaos             *yamlChaos  `yaml:"chaos"`
}

func LoadYAML(path string) (Config, error) {
	f, err := os.Open(path)
	if err != nil {
		return Config{}, fmt.Errorf("open config file: %w", err)
	}
	defer f.Close()

	cfg := DefaultConfig()
	var dto yamlConfig

	dec := yaml.NewDecoder(f)
	dec.KnownFields(true)
	if err := dec.Decode(&dto); err != nil {
		if errors.Is(err, io.EOF) {
			return cfg, nil
		}
		return Config{}, fmt.Errorf("decode yaml config: %w", err)
	}

	if dto.Mode != nil {
		cfg.Mode = *dto.Mode
	}
	if dto.Preset != nil {
		cfg.Preset = *dto.Preset
	}
	if dto.Rows != nil {
		cfg.Rows = *dto.Rows
	}
	if dto.Rate != nil {
		cfg.Rate = *dto.Rate
	}
	if dto.Duration != nil {
		d, err := time.ParseDuration(*dto.Duration)
		if err != nil {
			return Config{}, fmt.Errorf("invalid duration %q: %w", *dto.Duration, err)
		}
		cfg.Duration = d
	}
	if dto.Seed != nil {
		cfg.Seed = *dto.Seed
		cfg.SeedSet = true
	}
	if dto.Workers != nil {
		cfg.Workers = *dto.Workers
	}
	if dto.StartTime != nil {
		t, err := time.Parse(time.RFC3339, *dto.StartTime)
		if err != nil {
			return Config{}, fmt.Errorf("invalid start_time %q: %w", *dto.StartTime, err)
		}
		cfg.StartTime = t.UTC()
		cfg.StartTimeSet = true
	}
	if dto.IoTDevices != nil {
		cfg.IoTDevices = *dto.IoTDevices
	}
	if dto.EcommerceUsers != nil {
		cfg.EcommerceUsers = *dto.EcommerceUsers
	}
	if dto.EcommerceProducts != nil {
		cfg.EcommerceProducts = *dto.EcommerceProducts
	}

	if dto.Output != nil {
		o := dto.Output
		if o.Sink != nil {
			cfg.Output.Sink = *o.Sink
		}
		if o.Format != nil {
			cfg.Output.Format = *o.Format
		}
		if o.Compression != nil {
			cfg.Output.Compression = *o.Compression
		}
		if o.Target != nil {
			cfg.Output.Target = *o.Target
		}
		if o.S3Endpoint != nil {
			cfg.Output.S3Endpoint = *o.S3Endpoint
		}
		if o.S3Region != nil {
			cfg.Output.S3Region = *o.S3Region
		}
		if o.HTTPBatchSize != nil {
			cfg.Output.HTTPBatchSize = *o.HTTPBatchSize
		}
		if o.HTTPTimeout != nil {
			d, err := time.ParseDuration(*o.HTTPTimeout)
			if err != nil {
				return Config{}, fmt.Errorf("invalid http_timeout %q: %w", *o.HTTPTimeout, err)
			}
			cfg.Output.HTTPTimeout = d
		}
		if o.HTTPHeaders != nil {
			cfg.Output.HTTPHeaders = o.HTTPHeaders
		}
		if o.KafkaBrokers != nil {
			cfg.Output.KafkaBrokers = o.KafkaBrokers
		}
		if o.KafkaTopic != nil {
			cfg.Output.KafkaTopic = *o.KafkaTopic
		}
		if o.KafkaKey != nil {
			cfg.Output.KafkaKey = *o.KafkaKey
		}
	}

	if dto.Chaos != nil {
		c := dto.Chaos
		if c.DuplicateRate != nil {
			cfg.Chaos.DuplicateRate = *c.DuplicateRate
		}
		if c.LateRate != nil {
			cfg.Chaos.LateRate = *c.LateRate
		}
		if c.LateMaxDelay != nil {
			d, err := time.ParseDuration(*c.LateMaxDelay)
			if err != nil {
				return Config{}, fmt.Errorf("invalid late_max_delay %q: %w", *c.LateMaxDelay, err)
			}
			cfg.Chaos.LateMaxDelay = d
		}
		if c.NullRate != nil {
			cfg.Chaos.NullRate = *c.NullRate
		}
		if c.MalformedRate != nil {
			cfg.Chaos.MalformedRate = *c.MalformedRate
		}
		if c.SpikeEvery != nil {
			d, err := time.ParseDuration(*c.SpikeEvery)
			if err != nil {
				return Config{}, fmt.Errorf("invalid spike_every %q: %w", *c.SpikeEvery, err)
			}
			cfg.Chaos.SpikeEvery = d
		}
		if c.SpikeMult != nil {
			cfg.Chaos.SpikeMult = *c.SpikeMult
		}
		if c.SpikeDur != nil {
			d, err := time.ParseDuration(*c.SpikeDur)
			if err != nil {
				return Config{}, fmt.Errorf("invalid spike_dur %q: %w", *c.SpikeDur, err)
			}
			cfg.Chaos.SpikeDur = d
		}
	}

	return cfg, nil
}
