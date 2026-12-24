package tui

import (
	"image/color"
	"os/exec"
	"strings"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"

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

func TestDashboardModel_ResponsiveSizesAndHelpOverlay(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Mode = "stream"
	cfg.Preset = "ecommerce"
	cfg.Duration = 30 * time.Second
	cfg.Output.Target = "/tmp/very/long/path/to/synthetic/events_output.ndjson"
	cfg.Chaos.DuplicateRate = 0.02

	started := time.Now().Add(-2 * time.Second)
	metrics := engine.NewMetrics(0, started)
	metrics.AddEvents(240)
	metrics.AddDuplicates(5)
	metrics.AddBytes(65536)

	m := NewDashboardModel(cfg, metrics, nil)
	m.SetStreamControl(&fakeStreamCtrl{})

	for _, tc := range []struct {
		name string
		w, h int
	}{
		{"wide_120x36", 120, 36},
		{"narrow_80x24", 80, 24},
	} {
		t.Run(tc.name, func(t *testing.T) {
			next, _ := m.Update(tea.WindowSizeMsg{Width: tc.w, Height: tc.h})
			dm := next.(DashboardModel)
			next, _ = dm.Update(tickMsg(time.Now()))
			dm = next.(DashboardModel)

			v := dm.View()
			if !v.AltScreen {
				t.Fatal("expected AltScreen enabled")
			}
			assertFitsFrame(t, v.Content, tc.w, tc.h)

			// Help modal toggle (? opens, esc closes).
			next, _ = dm.Update(tea.KeyPressMsg(tea.Key{Code: '?', Text: "?"}))
			dm = next.(DashboardModel)
			hv := dm.View().Content
			if !strings.Contains(hv, "Keyboard Shortcuts") {
				t.Fatalf("expected help overlay on '?', got:\n%s", hv)
			}
			assertFitsFrame(t, hv, tc.w, tc.h)

			next, _ = dm.Update(tea.KeyPressMsg(tea.Key{Code: tea.KeyEscape}))
			dm = next.(DashboardModel)
			if strings.Contains(dm.View().Content, "Keyboard Shortcuts") {
				t.Fatal("expected help overlay closed on Esc")
			}
		})
	}

	// Below minimum size shows polite resize guard instead of broken layout.
	next, _ := m.Update(tea.WindowSizeMsg{Width: 40, Height: 12})
	smallView := next.(DashboardModel).View().Content
	if !strings.Contains(smallView, "Terminal too small") {
		t.Fatalf("expected minimum size notice, got:\n%s", smallView)
	}
}

func TestAppModel_ResponsiveWizardAndThemeAdaptation(t *testing.T) {
	cfg := config.DefaultConfig()
	app := NewAppModel(&cfg, nil, nil)
	_ = app.Init()

	// Wide layout renders sidebar rail + form within exact frame.
	_, _ = app.Update(tea.WindowSizeMsg{Width: 120, Height: 36})
	wideView := app.View().Content
	if !strings.Contains(wideView, "STEPS") || !strings.Contains(wideView, "SUMMARY") {
		t.Fatalf("expected sidebar STEPS and SUMMARY in 120x36 wizard, got:\n%s", wideView)
	}
	assertFitsFrame(t, wideView, 120, 36)

	// Narrow layout collapses sidebar into compact step strip within 80x24.
	_, _ = app.Update(tea.WindowSizeMsg{Width: 80, Height: 24})
	narrowView := app.View().Content
	if strings.Contains(narrowView, "SUMMARY") {
		t.Fatalf("expected sidebar SUMMARY collapsed at 80x24, got:\n%s", narrowView)
	}
	if !strings.Contains(narrowView, "1 Target") || !strings.Contains(narrowView, "ctrl+c") {
		t.Fatalf("expected compact step strip and ctrl+c hint at 80x24, got:\n%s", narrowView)
	}
	assertFitsFrame(t, narrowView, 80, 24)

	// Dynamic light background theme adaptation via BackgroundColorMsg.
	_, _ = app.Update(tea.BackgroundColorMsg{Color: color.RGBA{R: 250, G: 250, B: 250, A: 255}})
	if app.theme.IsDark {
		t.Fatal("expected light theme after light BackgroundColorMsg")
	}
	_, _ = app.Update(tea.BackgroundColorMsg{Color: color.RGBA{R: 18, G: 18, B: 22, A: 255}})
	if !app.theme.IsDark {
		t.Fatal("expected dark theme after dark BackgroundColorMsg")
	}

	// Help modal toggles cleanly on Select field.
	_, _ = app.Update(tea.KeyPressMsg(tea.Key{Code: '?', Text: "?"}))
	if !strings.Contains(app.View().Content, "Keyboard Shortcuts") {
		t.Fatal("expected wizard help modal on '?'")
	}
	_, _ = app.Update(tea.KeyPressMsg(tea.Key{Code: tea.KeyEscape}))
	if strings.Contains(app.View().Content, "Keyboard Shortcuts") {
		t.Fatal("expected wizard help modal closed on Esc")
	}
}

func TestDisplayWidthHelpers_UnicodeAndTruncation(t *testing.T) {
	if got := truncatePlain("hello world", 8); lipgloss.Width(got) > 8 || !strings.HasSuffix(got, "…") {
		t.Fatalf("unexpected ascii truncation: %q (w=%d)", got, lipgloss.Width(got))
	}
	// Wide CJK characters (2 display cells each).
	cjk := "日本語テスト文字列"
	gotCJK := truncatePlain(cjk, 7)
	if w := lipgloss.Width(gotCJK); w > 7 {
		t.Fatalf("expected CJK display width <= 7, got %d (%q)", w, gotCJK)
	}
	// Left-truncation preserves filename.
	p := truncatePathLeft("/very/deep/nested/directory/events.parquet", 20)
	if !strings.HasPrefix(p, "…") || !strings.HasSuffix(p, "events.parquet") || lipgloss.Width(p) > 20 {
		t.Fatalf("unexpected left-truncated path: %q (w=%d)", p, lipgloss.Width(p))
	}
	if formatInt(100000) != "100,000" || formatInt(40) != "40" {
		t.Fatalf("unexpected formatInt output: %q / %q", formatInt(100000), formatInt(40))
	}
}

func assertFitsFrame(t *testing.T, view string, maxW, maxH int) {
	t.Helper()
	lines := strings.Split(view, "\n")
	if len(lines) > maxH {
		t.Fatalf("view height %d exceeds terminal height %d", len(lines), maxH)
	}
	for i, line := range lines {
		if w := lipgloss.Width(line); w > maxW {
			t.Fatalf("line %d width %d exceeds terminal width %d: %q", i+1, w, maxW, line)
		}
	}
}
