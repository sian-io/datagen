package tui

import (
	"context"
	"fmt"
	"io"
	"strings"
	"time"

	tea "charm.land/bubbletea/v2"
	"charm.land/huh/v2"
	"charm.land/lipgloss/v2"

	"github.com/sian-io/datagen/internal/config"
	"github.com/sian-io/datagen/internal/engine"
)

type appPhase int

const (
	phaseWizard appPhase = iota
	phaseRunning
)

// AppModel unifies the configuration wizard and live metrics dashboard inside a
// single Bubble Tea v2 program with consistent header, footer, theme, and resize handling.
type AppModel struct {
	phase     appPhase
	cfg       *config.Config
	form      *huh.Form
	dashboard DashboardModel
	theme     Theme
	width     int
	height    int
	showHelp  bool
	err       error

	cancel   context.CancelFunc
	startJob func(cfg config.Config, metrics *engine.Metrics)
}

func NewAppModel(cfg *config.Config, cancel context.CancelFunc, startJob func(cfg config.Config, metrics *engine.Metrics)) *AppModel {
	if cfg == nil {
		d := config.DefaultConfig()
		cfg = &d
	}
	theme := NewTheme(true)
	form := newWizardFormWithTheme(cfg, theme.FixedHuhTheme(), false)
	m := &AppModel{
		phase:    phaseWizard,
		cfg:      cfg,
		form:     form,
		theme:    theme,
		cancel:   cancel,
		startJob: startJob,
	}
	m.applyFormBounds()
	return m
}

func (m *AppModel) Init() tea.Cmd {
	return tea.Batch(m.form.Init(), tea.RequestBackgroundColor)
}

func (m *AppModel) applyFormBounds() {
	w, h := effectiveDims(m.width, m.height)
	pad := outerPad(w)
	inner := max(24, w-pad*2)

	var formW, formH int
	if w >= wideThreshold {
		railW := 30
		sepW := 3
		formW = min(72, max(36, inner-railW-sepW-1))
		// Header (2) + top gap (1) + footer (2) + bottom breathing (1)
		formH = max(10, h-6)
	} else {
		formW = max(24, inner)
		// Header (2) + step strip (2) + footer (2)
		formH = max(10, h-6)
	}
	m.form.WithWidth(formW).WithHeight(formH)
}

func (m *AppModel) activeFieldKey() string {
	if m.form == nil {
		return ""
	}
	f := m.form.GetFocusedField()
	if f == nil {
		return ""
	}
	return f.GetKey()
}

func (m *AppModel) currentStepIndex() int {
	return wizardStepForFieldKey(m.activeFieldKey())
}

func (m *AppModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.width = msg.Width
		m.height = msg.Height
		if m.phase == phaseWizard {
			m.applyFormBounds()
		} else {
			m.dashboard.SetSize(msg.Width, msg.Height)
		}
		return m, nil

	case tea.BackgroundColorMsg:
		m.theme = NewTheme(msg.IsDark())
		if m.phase == phaseWizard {
			m.form.WithTheme(m.theme.FixedHuhTheme())
		} else {
			m.dashboard.SetTheme(m.theme)
		}
		// Forward to active child as well.
	}

	if m.phase == phaseRunning {
		next, cmd := m.dashboard.Update(msg)
		m.dashboard = next.(DashboardModel)
		if m.dashboard.err != nil {
			m.err = m.dashboard.err
		}
		return m, cmd
	}

	// Wizard phase input handling.
	if km, ok := msg.(tea.KeyPressMsg); ok {
		keyStr := km.String()
		if m.showHelp {
			switch keyStr {
			case "esc", "?", "f1":
				m.showHelp = false
				return m, nil
			case "ctrl+c":
				m.err = huh.ErrUserAborted
				return m, tea.Quit
			}
			return m, nil
		}

		if keyStr == "f1" || (keyStr == "?" && !isTextFieldKey(m.activeFieldKey())) {
			m.showHelp = true
			return m, nil
		}
	}

	nextForm, cmd := m.form.Update(msg)
	if f, ok := nextForm.(*huh.Form); ok {
		m.form = f
	}

	switch m.form.State {
	case huh.StateAborted:
		m.err = huh.ErrUserAborted
		return m, tea.Quit
	case huh.StateCompleted:
		return m.transitionToRunning()
	}

	return m, cmd
}

func (m *AppModel) transitionToRunning() (tea.Model, tea.Cmd) {
	cfg := *m.cfg
	cfg.ResolveDefaults()
	if err := cfg.Validate(); err != nil {
		m.err = err
		return m, tea.Quit
	}
	*m.cfg = cfg

	var target int64
	if cfg.Mode == "batch" {
		target = cfg.Rows
	}
	metrics := engine.NewMetrics(target, time.Now())
	m.dashboard = NewDashboardModel(cfg, metrics, m.cancel)
	m.dashboard.SetTheme(m.theme)
	m.dashboard.SetSize(m.width, m.height)
	m.phase = phaseRunning
	m.showHelp = false

	cmds := []tea.Cmd{m.dashboard.Init()}
	if m.startJob != nil {
		start := m.startJob
		cmds = append(cmds, func() tea.Msg {
			start(cfg, metrics)
			return nil
		})
	}
	return m, tea.Batch(cmds...)
}

func (m *AppModel) wizardFooterHints(width int) []keyHint {
	if isTextFieldKey(m.activeFieldKey()) {
		return []keyHint{
			{Key: "enter", Desc: "next"},
			{Key: "shift+tab", Desc: "back"},
			{Key: "f1", Desc: "help"},
			{Key: "ctrl+c", Desc: "quit"},
		}
	}
	if width < wideThreshold {
		return []keyHint{
			{Key: "↑/↓", Desc: "nav"},
			{Key: "enter", Desc: "select"},
			{Key: "?", Desc: "help"},
			{Key: "ctrl+c", Desc: "quit"},
		}
	}
	return []keyHint{
		{Key: "↑/↓", Desc: "move"},
		{Key: "enter", Desc: "select"},
		{Key: "shift+tab", Desc: "back"},
		{Key: "?", Desc: "help"},
		{Key: "ctrl+c", Desc: "quit"},
	}
}

func (m *AppModel) wizardHelpGroups() []helpGroup {
	return []helpGroup{
		{
			Title: "Form Navigation",
			Hints: []keyHint{
				{Key: "↑ / ↓", Desc: "Move between options"},
				{Key: "enter / tab", Desc: "Confirm and advance"},
				{Key: "shift+tab", Desc: "Go to previous field or step"},
				{Key: "/", Desc: "Filter select options"},
			},
		},
		{
			Title: "General",
			Hints: []keyHint{
				{Key: "? / f1", Desc: "Toggle this help"},
				{Key: "ctrl+c", Desc: "Cancel and exit"},
			},
		},
	}
}

func (m *AppModel) View() tea.View {
	if m.phase == phaseRunning {
		return m.dashboard.View()
	}

	w, h := effectiveDims(m.width, m.height)
	t := m.theme

	if m.width > 0 && m.height > 0 && (m.width < minTermWidth || m.height < minTermHeight) {
		v := tea.NewView(renderTooSmall(t, w, h))
		v.AltScreen = true
		return v
	}

	stepIdx := m.currentStepIndex()
	stepBadge := t.PillMuted.Render(fmt.Sprintf("Step %d of %d", stepIdx+1, len(wizardSteps)))
	if w < wideThreshold {
		stepBadge = t.PillMuted.Render(fmt.Sprintf("%d/%d", stepIdx+1, len(wizardSteps)))
	}
	header := renderHeader(t, w, "Configure", stepBadge)

	statusLeft := fmt.Sprintf("%s · %d/%d", wizardSteps[stepIdx].Label, stepIdx+1, len(wizardSteps))
	footer := renderFooter(t, w, statusLeft, m.wizardFooterHints(w))

	bodyH := max(1, h-lipgloss.Height(header)-lipgloss.Height(footer))
	if m.showHelp {
		overlay := renderHelpModal(t, w, bodyH, m.wizardHelpGroups())
		v := tea.NewView(renderShell(w, h, header, overlay, footer))
		v.AltScreen = true
		return v
	}

	body := m.renderWizardBody(w, bodyH, stepIdx)
	v := tea.NewView(renderShell(w, h, header, body, footer))
	v.AltScreen = true
	return v
}

func (m *AppModel) renderWizardBody(width, bodyH, activeStep int) string {
	t := m.theme
	pad := outerPad(width)
	inner := max(24, width-pad*2)
	indent := strings.Repeat(" ", pad)

	formView := m.form.View()

	if width >= wideThreshold {
		railW := 30
		rail := m.renderSidebar(railW, activeStep)

		formPaneW := max(36, inner-railW-3)
		formPane := lipgloss.NewStyle().
			Width(formPaneW).
			PaddingLeft(2).
			Render(formView)

		contentH := max(lipgloss.Height(rail), lipgloss.Height(formPane))
		contentH = min(contentH, max(1, bodyH-1))
		divLines := make([]string, contentH)
		for i := range divLines {
			divLines[i] = t.Rule.Render(" │ ")
		}

		split := lipgloss.JoinHorizontal(
			lipgloss.Top,
			lipgloss.NewStyle().Width(railW).Render(rail),
			strings.Join(divLines, "\n"),
			formPane,
		)
		return "\n" + lipgloss.NewStyle().PaddingLeft(pad).Render(split)
	}

	// Compact narrow layout (< 96 cols): single-line step strip above full-width form.
	strip := indent + m.renderCompactStepStrip(activeStep, inner)
	formBlock := lipgloss.NewStyle().PaddingLeft(pad).Render(formView)
	return strip + "\n\n" + formBlock
}

func (m *AppModel) renderSidebar(railW, activeStep int) string {
	t := m.theme
	var lines []string

	lines = append(lines, t.SectionTitle.Render("STEPS"), "")
	for _, s := range wizardSteps {
		var prefix string
		var label string
		switch {
		case s.Index < activeStep:
			prefix = t.SuccessStyle.Render("✓ ")
			label = t.Body.Render(fmt.Sprintf("%d  %s", s.Index+1, s.Label))
		case s.Index == activeStep:
			prefix = t.AccentStyle.Render("▸ ")
			label = t.AccentStyle.Render(fmt.Sprintf("%d  %s", s.Index+1, s.Label))
		default:
			prefix = "  "
			label = t.MutedStyle.Render(fmt.Sprintf("%d  %s", s.Index+1, s.Label))
		}
		lines = append(lines, prefix+label)
	}

	lines = append(lines, "", renderRule(t, railW-2), "", t.SectionTitle.Render("SUMMARY"), "")

	labelW := 9
	lines = append(lines,
		renderKVRow(t, "mode", m.cfg.Mode, labelW, railW, t.Body),
		renderKVRow(t, "preset", m.cfg.Preset, labelW, railW, t.Body),
	)
	if m.cfg.Mode == "stream" {
		lines = append(lines,
			renderKVRow(t, "rate", fmt.Sprintf("%.0f/s", m.cfg.Rate), labelW, railW, t.Body),
		)
		dur := m.cfg.Duration.String()
		if m.cfg.Duration == 0 {
			dur = "30s"
		}
		lines = append(lines, renderKVRow(t, "duration", dur, labelW, railW, t.Body))
	} else {
		lines = append(lines, renderKVRow(t, "rows", formatInt(m.cfg.Rows), labelW, railW, t.Body))
	}

	seedLabel := "random"
	if m.cfg.SeedSet {
		seedLabel = fmt.Sprintf("%d", m.cfg.Seed)
	}
	lines = append(lines, renderKVRow(t, "seed", seedLabel, labelW, railW, t.MutedStyle))

	chaosDesc := m.chaosSummary()
	chaosStyle := t.MutedStyle
	if chaosDesc != "off" {
		chaosStyle = t.WarningStyle
	}
	lines = append(lines, renderKVRow(t, "chaos", chaosDesc, labelW, railW, chaosStyle))

	outDesc := m.cfg.Output.Format
	if m.cfg.Output.Compression != "" && m.cfg.Output.Compression != "none" {
		outDesc += "/" + m.cfg.Output.Compression
	}
	lines = append(lines, renderKVRow(t, "output", outDesc, labelW, railW, t.Body))

	target := truncatePathLeft(m.cfg.Output.Target, max(6, railW-labelW-1))
	lines = append(lines, renderKVRow(t, "target", target, labelW, railW, t.MutedStyle))

	return strings.Join(lines, "\n")
}

func (m *AppModel) renderCompactStepStrip(activeStep, maxW int) string {
	t := m.theme
	sep := t.Rule.Render("  ·  ")
	parts := make([]string, 0, len(wizardSteps))
	for _, s := range wizardSteps {
		switch {
		case s.Index < activeStep:
			parts = append(parts, t.SuccessStyle.Render("✓")+" "+t.MutedStyle.Render(s.Label))
		case s.Index == activeStep:
			parts = append(parts, t.AccentStyle.Render(fmt.Sprintf("▸ %d %s", s.Index+1, s.Label)))
		default:
			parts = append(parts, t.MutedStyle.Render(fmt.Sprintf("%d %s", s.Index+1, s.Label)))
		}
	}
	joined := strings.Join(parts, sep)
	if lipgloss.Width(joined) <= maxW {
		return joined
	}
	// Ultra-compact fallback if narrow (< 60 cols).
	return t.AccentStyle.Render(fmt.Sprintf("▸ Step %d/%d · %s", activeStep+1, len(wizardSteps), wizardSteps[activeStep].Label))
}

func (m *AppModel) chaosSummary() string {
	var parts []string
	if m.cfg.Chaos.DuplicateRate > 0 {
		parts = append(parts, "dup "+formatPct(m.cfg.Chaos.DuplicateRate))
	}
	if m.cfg.Chaos.LateRate > 0 {
		parts = append(parts, "late "+formatPct(m.cfg.Chaos.LateRate))
	}
	if m.cfg.Chaos.NullRate > 0 {
		parts = append(parts, "null "+formatPct(m.cfg.Chaos.NullRate))
	}
	if len(parts) == 0 {
		return "off"
	}
	return strings.Join(parts, ", ")
}

func RunInteractive(ctx context.Context, runFn RunFunc, out io.Writer) error {
	cfg := config.DefaultConfig()
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var p *tea.Program
	doneCh := make(chan error, 1)
	started := false
	var finalCfg config.Config

	startJob := func(resolved config.Config, metrics *engine.Metrics) {
		started = true
		finalCfg = resolved
		go func() {
			err := runFn(runCtx, resolved, metrics, func(ctrl StreamControl) {
				p.Send(ctrlMsg{ctrl: ctrl})
			})
			doneCh <- err
			p.Send(doneMsg{err: err})
		}()
	}

	app := NewAppModel(&cfg, cancel, startJob)
	p = tea.NewProgram(app, tea.WithContext(ctx))

	finalModel, err := p.Run()
	cancel()

	var runErr error
	if started {
		runErr = <-doneCh
	}

	if err != nil {
		return err
	}
	if am, ok := finalModel.(*AppModel); ok && am.err != nil {
		return am.err
	}
	if runErr != nil {
		return runErr
	}
	if started {
		fmt.Fprintf(out, "\nReproducible command:\n  %s\n", ExportCLI(finalCfg))
	}
	return nil
}
