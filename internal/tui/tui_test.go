package tui

import (
	"image/color"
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

func TestExportCLI_IncludesStartTimeAndPresetSizes(t *testing.T) {
	iotCfg := config.DefaultConfig()
	iotCfg.Preset = "iot"
	iotCfg.StartTimeSet = true
	iotCfg.StartTime = time.Date(2025, 6, 1, 0, 0, 0, 0, time.UTC)
	iotCfg.IoTDevices = 250
	gotIoT := ExportCLI(iotCfg)
	if !strings.Contains(gotIoT, "--start-time 2025-06-01T00:00:00Z") || !strings.Contains(gotIoT, "--iot-devices 250") {
		t.Fatalf("expected --start-time and --iot-devices in %q", gotIoT)
	}

	ecoCfg := config.DefaultConfig()
	ecoCfg.Preset = "ecommerce"
	ecoCfg.EcommerceUsers = 5000
	ecoCfg.EcommerceProducts = 50
	gotEco := ExportCLI(ecoCfg)
	if !strings.Contains(gotEco, "--ecommerce-users 5000") || !strings.Contains(gotEco, "--ecommerce-products 50") {
		t.Fatalf("expected ecommerce size flags in %q", gotEco)
	}

	defCfg := config.DefaultConfig()
	gotDef := ExportCLI(defCfg)
	for _, omitted := range []string{"--start-time", "--iot-devices", "--ecommerce-users", "--ecommerce-products"} {
		if strings.Contains(gotDef, omitted) {
			t.Fatalf("did not expect default flag %s in %q", omitted, gotDef)
		}
	}
}

func TestDashboardModel_TickCompleteAndCancel(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Rows = 100
	started := time.Now().Add(-time.Second)
	metrics := engine.NewMetrics(100, started)
	metrics.AddEvents(40)
	metrics.SetBytes(4096)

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
	app := NewAppModel(&cfg, nil, nil)
	_ = app.Init()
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
	metrics.SetBytes(65536)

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

func TestWizardValidators_RejectNaNInfAndEmptyStreamTarget(t *testing.T) {
	for _, bad := range []string{"NaN", "+Inf", "-Inf", "-0.1", "1.1", "abc"} {
		if _, err := validateWizardProb(bad); err == nil {
			t.Fatalf("expected validateWizardProb(%q) to fail", bad)
		}
	}
	for _, bad := range []string{"NaN", "+Inf", "-Inf", "0", "-5", "abc"} {
		if _, err := validateWizardRate(bad); err == nil {
			t.Fatalf("expected validateWizardRate(%q) to fail", bad)
		}
	}
	for _, bad := range []string{"", "   "} {
		if err := validateWizardTarget(bad); err == nil {
			t.Fatalf("expected validateWizardTarget(%q) to fail", bad)
		}
	}
}

func TestAppModel_SidebarShowsUnboundedForZeroStreamDuration(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Mode = "stream"
	cfg.Duration = 0
	app := NewAppModel(&cfg, nil, nil)

	initialSidebar := app.renderSidebar(30, 1)
	if !strings.Contains(initialSidebar, "30s") {
		t.Fatalf("expected initial sidebar to match 30s input default, got:\n%s", initialSidebar)
	}

	app.cfg.Duration = 0
	sidebar := app.renderSidebar(30, 1)
	if !strings.Contains(sidebar, "unbounded") {
		t.Fatalf("expected sidebar to show 'unbounded' for 0 duration, got:\n%s", sidebar)
	}
	if strings.Contains(sidebar, "30s") {
		t.Fatalf("expected sidebar not to show '30s' for 0 duration, got:\n%s", sidebar)
	}
}

func TestAppModel_TransitionToRunningStartsJobSynchronously(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Mode = "batch"
	cfg.Rows = 100
	cfg.Output.Target = "./tmp/out.ndjson"

	started := false
	canceled := false
	app := NewAppModel(&cfg, func() { canceled = true }, func(config.Config, *engine.Metrics) {
		started = true
	})

	_, cmd := app.transitionToRunning()
	if !started {
		t.Fatal("expected startJob to be called synchronously during transitionToRunning before returned tea.Cmd executes")
	}
	if app.phase != phaseRunning {
		t.Fatalf("expected phaseRunning, got %v", app.phase)
	}
	if cmd == nil {
		t.Fatal("expected dashboard init cmd")
	}

	next, _ := app.Update(doneMsg{err: nil})
	am := next.(*AppModel)
	if !am.dashboard.done {
		t.Fatal("expected dashboard.done after doneMsg")
	}

	_, _ = am.Update(tea.KeyPressMsg(tea.Key{Code: 'q', Text: "q"}))
	if !canceled {
		t.Fatal("expected cancel to be called on 'q'")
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
