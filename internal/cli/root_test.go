package cli

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"

	"github.com/sian-io/datagen/internal/config"
	"github.com/sian-io/datagen/internal/preset"
)

func TestRunCmd_FlagParsingAndSeedZero(t *testing.T) {
	dir := t.TempDir()
	out1 := filepath.Join(dir, "a.ndjson")
	out2 := filepath.Join(dir, "b.ndjson")

	for _, out := range []string{out1, out2} {
		cmd := NewRootCmd()
		cmd.SetArgs([]string{
			"run",
			"--mode", "batch",
			"--preset", "iot",
			"--rows", "10",
			"--format", "ndjson",
			"--output", out,
			"--seed", "0",
		})
		if err := cmd.Execute(); err != nil {
			t.Fatalf("cmd.Execute failed: %v", err)
		}
	}

	b1, err := os.ReadFile(out1)
	if err != nil {
		t.Fatal(err)
	}
	b2, err := os.ReadFile(out2)
	if err != nil {
		t.Fatal(err)
	}
	if sha256.Sum256(b1) != sha256.Sum256(b2) {
		t.Fatal("expected deterministic identical output for explicit --seed 0")
	}
	if count := countJSONLines(t, out1); count != 10 {
		t.Fatalf("expected 10 valid JSON lines, got %d", count)
	}
}

func TestRunCmd_Phase1EndToEnd100kUnder2s(t *testing.T) {
	dir := t.TempDir()
	out1 := filepath.Join(dir, "iot1.ndjson")
	out2 := filepath.Join(dir, "iot2.ndjson")

	start := time.Now()
	cmd1 := NewRootCmd()
	cmd1.SetArgs([]string{
		"run",
		"--mode", "batch",
		"--preset", "iot",
		"--rows", "100000",
		"--format", "ndjson",
		"--output", out1,
		"--seed", "42",
	})
	if err := cmd1.Execute(); err != nil {
		t.Fatalf("run 1 failed: %v", err)
	}
	elapsed := time.Since(start)
	t.Logf("CLI 100k IoT NDJSON took %v (race=%v)", elapsed, raceEnabled)
	if !raceEnabled && elapsed >= 2*time.Second {
		t.Fatalf("CLI 100k took %v (expected < 2s)", elapsed)
	}

	cmd2 := NewRootCmd()
	cmd2.SetArgs([]string{
		"run",
		"--mode", "batch",
		"--preset", "iot",
		"--rows", "100000",
		"--format", "ndjson",
		"--output", out2,
		"--seed", "42",
	})
	if err := cmd2.Execute(); err != nil {
		t.Fatalf("run 2 failed: %v", err)
	}

	if count := countJSONLines(t, out1); count != 100_000 {
		t.Fatalf("expected 100000 JSON lines, got %d", count)
	}
	b1, err := os.ReadFile(out1)
	if err != nil {
		t.Fatal(err)
	}
	b2, err := os.ReadFile(out2)
	if err != nil {
		t.Fatal(err)
	}
	if sha256.Sum256(b1) != sha256.Sum256(b2) {
		t.Fatal("expected identical SHA-256 across repeat runs with --seed 42")
	}
}

func TestRunCmd_UnimplementedModeNoOrphanFile(t *testing.T) {
	outPath := filepath.Join(t.TempDir(), "should-not-exist.csv")
	cmd := NewRootCmd()
	cmd.SetArgs([]string{
		"run",
		"--mode", "replay",
		"--preset", "iot",
		"--format", "csv",
		"--output", outPath,
	})
	if err := cmd.Execute(); err == nil {
		t.Fatal("expected error for invalid replay mode")
	}
	if _, err := os.Stat(outPath); !os.IsNotExist(err) {
		t.Fatalf("expected no orphan file at %s, stat err=%v", outPath, err)
	}
}

func TestRunCmd_ContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	outPath := filepath.Join(t.TempDir(), "canceled.ndjson")
	cmd := NewRootCmd()
	cmd.SetArgs([]string{
		"run",
		"--mode", "batch",
		"--preset", "iot",
		"--rows", "1000",
		"--format", "ndjson",
		"--output", outPath,
		"--seed", "42",
	})
	err := cmd.ExecuteContext(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if _, err := os.Stat(outPath); !os.IsNotExist(err) {
		t.Fatalf("expected no orphan file at %s when ctx already canceled, stat err=%v", outPath, err)
	}
}

func TestRunCmd_YAMLWithCLIZeroOverride(t *testing.T) {
	dir := t.TempDir()
	yamlPath := filepath.Join(dir, "datagen.yaml")
	outYAML := filepath.Join(dir, "from_yaml.ndjson")
	outDirect := filepath.Join(dir, "direct.ndjson")

	raw := fmt.Sprintf(`mode: batch
preset: iot
rows: 200
seed: 99
output:
  format: ndjson
  target: %s
chaos:
  duplicate_rate: 0.25
`, outYAML)
	if err := os.WriteFile(yamlPath, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}

	cmd1 := NewRootCmd()
	cmd1.SetArgs([]string{
		"run",
		"--config", yamlPath,
		"--chaos-dup-rate", "0",
		"--seed", "0",
	})
	if err := cmd1.Execute(); err != nil {
		t.Fatalf("yaml override run failed: %v", err)
	}

	cmd2 := NewRootCmd()
	cmd2.SetArgs([]string{
		"run",
		"--mode", "batch",
		"--preset", "iot",
		"--rows", "200",
		"--format", "ndjson",
		"--output", outDirect,
		"--seed", "0",
	})
	if err := cmd2.Execute(); err != nil {
		t.Fatalf("direct run failed: %v", err)
	}

	if got := countJSONLines(t, outYAML); got != 200 {
		t.Fatalf("expected exactly 200 lines (0 duplicates), got %d", got)
	}
	b1, err := os.ReadFile(outYAML)
	if err != nil {
		t.Fatal(err)
	}
	b2, err := os.ReadFile(outDirect)
	if err != nil {
		t.Fatal(err)
	}
	if sha256.Sum256(b1) != sha256.Sum256(b2) {
		t.Fatal("expected YAML+CLI zero overrides to match direct --seed 0 run identically")
	}
}

func TestRunCmd_ConfigEndToEnd(t *testing.T) {
	dir := t.TempDir()
	yamlPath := filepath.Join(dir, "eco.yaml")
	outPath := filepath.Join(dir, "eco.parquet")

	raw := fmt.Sprintf(`mode: batch
preset: ecommerce
rows: 150
seed: 42
output:
  format: parquet
  compression: snappy
  target: %s
`, outPath)
	if err := os.WriteFile(yamlPath, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}

	cmd := NewRootCmd()
	cmd.SetArgs([]string{"run", "--config", yamlPath})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("config end-to-end failed: %v", err)
	}

	rows, err := parquet.ReadFile[preset.EcommerceRecord](outPath)
	if err != nil {
		t.Fatalf("parquet.ReadFile: %v", err)
	}
	if len(rows) != 150 {
		t.Fatalf("expected 150 parquet rows, got %d", len(rows))
	}
}

func TestRootCmd_NonTTYReturnsClearError(t *testing.T) {
	orig := isStdinTTY
	isStdinTTY = func() bool { return false }
	defer func() { isStdinTTY = orig }()

	cmd := NewRootCmd()
	cmd.SetArgs([]string{})
	err := cmd.Execute()
	if err == nil {
		t.Fatal("expected error when bare datagen runs without TTY")
	}
	if !strings.Contains(err.Error(), "datagen run") {
		t.Fatalf("expected error mentioning 'datagen run', got %q", err.Error())
	}
}

func TestParseHTTPHeader_FirstDelimiterWins(t *testing.T) {
	k, v, err := parseHTTPHeader("X-Signature: sha256=deadbeef")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if k != "X-Signature" || v != "sha256=deadbeef" {
		t.Fatalf("got key=%q val=%q", k, v)
	}

	k, v, err = parseHTTPHeader("X-Api-Key=abc:def")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if k != "X-Api-Key" || v != "abc:def" {
		t.Fatalf("got key=%q val=%q", k, v)
	}
}

func TestRunJob_StreamIoTSingleTimelinePerDevice(t *testing.T) {
	for _, tc := range []struct {
		name    string
		devices int
		workers int
	}{
		{"5_devices_4_workers", 5, 4},
		{"2_devices_4_workers", 2, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			outPath := filepath.Join(t.TempDir(), "stream.ndjson")
			cfg := config.DefaultConfig()
			cfg.Mode = "stream"
			cfg.Preset = "iot"
			cfg.IoTDevices = tc.devices
			cfg.Workers = tc.workers
			cfg.Rate = 200
			cfg.Duration = 200 * time.Millisecond
			cfg.Seed = 42
			cfg.SeedSet = true
			cfg.Output.Sink = "file"
			cfg.Output.Format = "ndjson"
			cfg.Output.Target = outPath

			if err := RunJob(context.Background(), cfg, nil); err != nil {
				t.Fatalf("RunJob: %v", err)
			}

			f, err := os.Open(outPath)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()

			lastBattery := make(map[string]float64, tc.devices)
			scanner := bufio.NewScanner(f)
			for scanner.Scan() {
				var obj map[string]any
				if err := json.Unmarshal(scanner.Bytes(), &obj); err != nil {
					t.Fatalf("invalid json: %v", err)
				}
				devID := obj["device_id"].(string)
				bat := obj["battery_pct"].(float64)
				if prev, ok := lastBattery[devID]; ok {
					// Battery only increases on recharge from < 5 to 100.
					if bat > prev && !(prev < 5.1 && bat >= 99.0) {
						t.Fatalf("device %s battery jumped up from %.2f to %.2f (split timeline across workers)", devID, prev, bat)
					}
				}
				lastBattery[devID] = bat
			}
			if err := scanner.Err(); err != nil {
				t.Fatal(err)
			}
			if len(lastBattery) != tc.devices {
				t.Fatalf("expected all %d devices to emit, got %d", tc.devices, len(lastBattery))
			}
		})
	}
}

func countJSONLines(t *testing.T, path string) int {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)
	count := 0
	for scanner.Scan() {
		var obj map[string]any
		if err := json.Unmarshal(scanner.Bytes(), &obj); err != nil {
			t.Fatalf("line %d invalid JSON: %v", count+1, err)
		}
		count++
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	return count
}
