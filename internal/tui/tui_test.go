package tui

import (
	"os/exec"
	"strings"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"

	"github.com/sian-io/datagen/internal/config"
	"github.com/sian-io/datagen/internal/engine"
)

func TestExportCLI_RoundtripAndShellQuoting(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Mode = "batch"
	cfg.Preset = "iot"
	cfg.Rows = 5000
	cfg.Seed = 42
	cfg.SeedSet = true
	cfg.Output.Format = "parquet"
	cfg.Output.Compression = "snappy"
	cfg.Output.Target = "./my data/iot readings.parquet"
	cfg.Chaos.DuplicateRate = 0.02
	cfg.Chaos.NullRate = 0.01
	cfg.Chaos.LateRate = 0.05
	cfg.Chaos.LateMaxDelay = 45 * time.Minute

	got := ExportCLI(cfg)
	if !strings.HasPrefix(got, "datagen run ") {
		t.Fatalf("expected prefix 'datagen run ', got %q", got)
	}
	if !strings.Contains(got, "--seed 42") {
		t.Fatalf("expected --seed 42 in %q", got)
	}
	if !strings.Contains(got, "'./my data/iot readings.parquet'") {
		t.Fatalf("expected single-quoted target path in %q", got)
	}
	if !strings.Contains(got, "--chaos-late-max-delay 45m0s") {
		t.Fatalf("expected late max delay in %q", got)
	}
}

func TestDashboardModel_TickCompleteAndCancel(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Rows = 100
	started := time.Now().Add(-time.Second)
	metrics := engine.NewMetrics(100, started)
	metrics.AddEvents(40)
	metrics.AddBytes(4096)

	canceled := false
	cancel := func() { canceled = true }

	m := NewDashboardModel(cfg, metrics, cancel)
	nextModel, _ := m.Update(tickMsg(time.Now()))
	dm := nextModel.(DashboardModel)

	view := dm.View().Content
	if !strings.Contains(view, "40") || !strings.Contains(view, "events/s") {
		t.Fatalf("expected event count and events/s in view, got:\n%s", view)
	}

	nextModel, cmd := dm.Update(tea.KeyPressMsg(tea.Key{Code: 'q', Text: "q"}))
	if !canceled {
		t.Fatal("expected cancel to be called on 'q'")
	}
	if cmd == nil {
		t.Fatal("expected tea.Quit command on 'q'")
	}
	_ = nextModel
}

func TestCoreDecoupling_NoCharmImports(t *testing.T) {
	cmd := exec.Command("go", "list", "-f", "{{join .Imports \"\\n\"}}",
		"github.com/sian-io/datagen/internal/engine/...",
		"github.com/sian-io/datagen/internal/preset/...",
		"github.com/sian-io/datagen/internal/chaos/...",
		"github.com/sian-io/datagen/internal/sink/...",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go list failed: %v\n%s", err, out)
	}
	for _, line := range strings.Split(string(out), "\n") {
		imp := strings.TrimSpace(line)
		if strings.HasPrefix(imp, "charm.land/") {
			t.Fatalf("forbidden Charm import in core package: %s", imp)
		}
	}
}

type fakeStreamCtrl struct {
	paused    bool
	inSpike   bool
	toggleCnt int
	spikeCnt  int
}

func (f *fakeStreamCtrl) TogglePause() bool {
	f.paused = !f.paused
	f.toggleCnt++
	return f.paused
}

func (f *fakeStreamCtrl) IsPaused() bool { return f.paused }

func (f *fakeStreamCtrl) TriggerSpike(time.Duration) {
	f.inSpike = true
	f.spikeCnt++
}

func (f *fakeStreamCtrl) InSpike() bool { return f.inSpike }

func TestDashboardModel_StreamKeybindingsPAndS(t *testing.T) {
	cfg := config.DefaultConfig()
	metrics := engine.NewMetrics(0, time.Now())
	m := NewDashboardModel(cfg, metrics, nil)
	ctrl := &fakeStreamCtrl{}
	m.SetStreamControl(ctrl)

	next, _ := m.Update(tea.KeyPressMsg(tea.Key{Code: 'p', Text: "p"}))
	dm := next.(DashboardModel)
	if ctrl.toggleCnt != 1 || !ctrl.IsPaused() {
		t.Fatalf("expected TogglePause called once, got cnt=%d paused=%v", ctrl.toggleCnt, ctrl.IsPaused())
	}
	if !strings.Contains(dm.View().Content, "[PAUSED]") {
		t.Fatalf("expected [PAUSED] badge in view, got:\n%s", dm.View().Content)
	}

	next, _ = dm.Update(tea.KeyPressMsg(tea.Key{Code: 's', Text: "s"}))
	dm = next.(DashboardModel)
	if ctrl.spikeCnt != 1 || !ctrl.InSpike() {
		t.Fatalf("expected TriggerSpike called once, got cnt=%d inSpike=%v", ctrl.spikeCnt, ctrl.InSpike())
	}
	if !strings.Contains(dm.View().Content, "[SPIKE]") {
		t.Fatalf("expected [SPIKE] badge in view, got:\n%s", dm.View().Content)
	}
}

func TestWizardForm_SeedEmptyWhenUnset(t *testing.T) {
	cfg := config.DefaultConfig()
	form := NewWizardForm(&cfg)
	if err := form.Init(); err != nil {
		// Huh init may return nil or tea.Cmd; ignore nil check.
		_ = err
	}
	if cfg.SeedSet {
		t.Fatal("expected SeedSet to remain false when wizard starts with unset seed")
	}
	if got := initialSeedString(cfg); got != "" {
		t.Fatalf("expected empty initial seed string when SeedSet=false, got %q", got)
	}
	cfg.Seed = 0
	cfg.SeedSet = true
	if got := initialSeedString(cfg); got != "0" {
		t.Fatalf("expected \"0\" when SeedSet=true and Seed=0, got %q", got)
	}
}
