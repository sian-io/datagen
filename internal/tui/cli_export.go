package tui

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/sian-io/datagen/internal/config"
)

func ExportCLI(cfg config.Config) string {
	args := []string{"datagen", "run"}
	add := func(flag, val string) {
		args = append(args, flag, shellQuote(val))
	}

	add("--mode", cfg.Mode)
	add("--preset", cfg.Preset)
	if cfg.Mode == "batch" {
		add("--rows", strconv.FormatInt(cfg.Rows, 10))
	} else {
		add("--rate", strconv.FormatFloat(cfg.Rate, 'f', -1, 64))
		if cfg.Duration > 0 {
			add("--duration", cfg.Duration.String())
		}
	}

	if cfg.Output.Sink != "" && cfg.Output.Sink != "file" {
		add("--sink", cfg.Output.Sink)
	}
	if cfg.Output.Format != "" {
		add("--format", cfg.Output.Format)
	}
	if cfg.Output.Compression != "" && cfg.Output.Compression != "none" {
		add("--compression", cfg.Output.Compression)
	}
	if cfg.Output.Target != "" {
		add("--output", cfg.Output.Target)
	}
	if cfg.Output.S3Endpoint != "" {
		add("--s3-endpoint", cfg.Output.S3Endpoint)
	}
	if cfg.Output.S3Region != "" && cfg.Output.Sink == "s3" {
		add("--s3-region", cfg.Output.S3Region)
	}
	if cfg.Output.Sink == "http" {
		if cfg.Output.HTTPBatchSize > 0 {
			add("--http-batch-size", strconv.Itoa(cfg.Output.HTTPBatchSize))
		}
		if cfg.Output.HTTPTimeout > 0 {
			add("--http-timeout", cfg.Output.HTTPTimeout.String())
		}
		keys := make([]string, 0, len(cfg.Output.HTTPHeaders))
		for k := range cfg.Output.HTTPHeaders {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			add("--http-header", fmt.Sprintf("%s=%s", k, cfg.Output.HTTPHeaders[k]))
		}
	}
	if cfg.Output.Sink == "kafka" {
		if len(cfg.Output.KafkaBrokers) > 0 {
			add("--kafka-brokers", strings.Join(cfg.Output.KafkaBrokers, ","))
		}
		if cfg.Output.KafkaTopic != "" {
			add("--kafka-topic", cfg.Output.KafkaTopic)
		}
		if cfg.Output.KafkaKey != "" {
			add("--kafka-key", cfg.Output.KafkaKey)
		}
	}

	add("--seed", strconv.FormatUint(cfg.Seed, 10))
	if cfg.Workers > 0 {
		add("--workers", strconv.Itoa(cfg.Workers))
	}
	if cfg.StartTimeSet && !cfg.StartTime.IsZero() {
		add("--start-time", cfg.StartTime.UTC().Format(time.RFC3339))
	}
	defaults := config.DefaultConfig()
	if cfg.Preset == "iot" && cfg.IoTDevices > 0 && cfg.IoTDevices != defaults.IoTDevices {
		add("--iot-devices", strconv.Itoa(cfg.IoTDevices))
	}
	if cfg.Preset == "ecommerce" {
		if cfg.EcommerceUsers > 0 && cfg.EcommerceUsers != defaults.EcommerceUsers {
			add("--ecommerce-users", strconv.Itoa(cfg.EcommerceUsers))
		}
		if cfg.EcommerceProducts > 0 && cfg.EcommerceProducts != defaults.EcommerceProducts {
			add("--ecommerce-products", strconv.Itoa(cfg.EcommerceProducts))
		}
	}

	if cfg.Chaos.DuplicateRate > 0 {
		add("--chaos-dup-rate", strconv.FormatFloat(cfg.Chaos.DuplicateRate, 'f', -1, 64))
	}
	if cfg.Chaos.LateRate > 0 {
		add("--chaos-late-rate", strconv.FormatFloat(cfg.Chaos.LateRate, 'f', -1, 64))
		if cfg.Chaos.LateMaxDelay > 0 {
			add("--chaos-late-max-delay", cfg.Chaos.LateMaxDelay.String())
		}
	}
	if cfg.Chaos.NullRate > 0 {
		add("--chaos-null-rate", strconv.FormatFloat(cfg.Chaos.NullRate, 'f', -1, 64))
	}
	if cfg.Chaos.MalformedRate > 0 {
		add("--chaos-malformed-rate", strconv.FormatFloat(cfg.Chaos.MalformedRate, 'f', -1, 64))
	}
	if cfg.Chaos.SpikeEvery > 0 {
		add("--chaos-spike-every", cfg.Chaos.SpikeEvery.String())
		add("--chaos-spike-mult", strconv.FormatFloat(cfg.Chaos.SpikeMult, 'f', -1, 64))
		add("--chaos-spike-dur", cfg.Chaos.SpikeDur.String())
	}

	return strings.Join(args, " ")
}

func shellQuote(s string) string {
	if s == "" {
		return "''"
	}
	safe := true
	for _, r := range s {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' ||
			strings.ContainsRune("-_./:=,@+%", r)) {
			safe = false
			break
		}
	}
	if safe {
		return s
	}
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}
