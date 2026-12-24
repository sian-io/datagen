package tui

import (
	"context"
	"fmt"
	"strings"
	"time"

	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"

	"github.com/sian-io/datagen/internal/config"
	"github.com/sian-io/datagen/internal/engine"
)

type StreamControl interface {
	TogglePause() bool
	IsPaused() bool
	TriggerSpike(dur time.Duration)
	InSpike() bool
}

type RunFunc func(ctx context.Context, cfg config.Config, metrics *engine.Metrics, setCtrl func(StreamControl)) error

type tickMsg time.Time

type doneMsg struct {
	err error
}

type ctrlMsg struct {
	ctrl StreamControl
}

const maxRateHistory = 60

type DashboardModel struct {
	cfg      config.Config
	metrics  *engine.Metrics
	snap     engine.MetricsSnapshot
	cancel   context.CancelFunc
	ctrl     StreamControl
	done     bool
	err      error
	width    int
	height   int
	theme    Theme
	showHelp bool

	rateHistory []float64
	peakRate    float64
}

func NewDashboardModel(cfg config.Config, metrics *engine.Metrics, cancel context.CancelFunc) DashboardModel {
	snap := metrics.Snapshot(time.Now())
	return DashboardModel{
		cfg:         cfg,
		metrics:     metrics,
		snap:        snap,
		cancel:      cancel,
		theme:       NewTheme(true),
		rateHistory: make([]float64, 0, maxRateHistory),
	}
}

func (m *DashboardModel) SetStreamControl(ctrl StreamControl) {
	m.ctrl = ctrl
}

func (m *DashboardModel) SetSize(width, height int) {
	m.width = width
	m.height = height
}

func (m *DashboardModel) SetTheme(theme Theme) {
	m.theme = theme
}

func (m DashboardModel) Init() tea.Cmd {
	return tea.Batch(tickCmd(), tea.RequestBackgroundColor)
}

func tickCmd() tea.Cmd {
	return tea.Tick(100*time.Millisecond, func(t time.Time) tea.Msg {
		return tickMsg(t)
	})
}

func (m *DashboardModel) recordRateSample(rate float64) {
	if rate > m.peakRate {
		m.peakRate = rate
	}
	if len(m.rateHistory) >= maxRateHistory {
		copy(m.rateHistory, m.rateHistory[1:])
		m.rateHistory[len(m.rateHistory)-1] = rate
		return
	}
	m.rateHistory = append(m.rateHistory, rate)
}

func (m DashboardModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.width = msg.Width
		m.height = msg.Height
		return m, nil
	case tea.BackgroundColorMsg:
		m.theme = NewTheme(msg.IsDark())
		return m, nil
	case tickMsg:
		m.snap = m.metrics.Snapshot(time.Time(msg))
		m.recordRateSample(m.snap.EventsPerSec)
		if m.done {
			return m, tea.Quit
		}
		return m, tickCmd()
	case ctrlMsg:
		m.ctrl = msg.ctrl
		return m, nil
	case doneMsg:
		m.done = true
		m.err = msg.err
		m.snap = m.metrics.Snapshot(time.Now())
		m.recordRateSample(m.snap.EventsPerSec)
		return m, tea.Quit
	case tea.KeyPressMsg:
		if m.showHelp {
			switch msg.String() {
			case "esc", "?", "f1":
				m.showHelp = false
				return m, nil
			case "q", "ctrl+c":
				if m.cancel != nil {
					m.cancel()
				}
				return m, tea.Quit
			}
			return m, nil
		}

		switch msg.String() {
		case "q", "ctrl+c":
			if m.cancel != nil {
				m.cancel()
			}
			return m, tea.Quit
		case "?", "f1":
			m.showHelp = true
			return m, nil
		case "p":
			if m.ctrl != nil {
				m.ctrl.TogglePause()
			}
		case "s":
			if m.ctrl != nil {
				dur := m.cfg.Chaos.SpikeDur
				if dur <= 0 {
					dur = 10 * time.Second
				}
				m.ctrl.TriggerSpike(dur)
			}
		}
	}
	return m, nil
}

func (m DashboardModel) statusBadges() string {
	t := m.theme
	if m.err != nil {
		return t.PillError.Render("✗ ERROR")
	}
	if m.done {
		return t.PillDone.Render("✓ DONE")
	}
	var parts []string
	if m.ctrl != nil {
		if m.ctrl.IsPaused() {
			parts = append(parts, t.PillWarn.Render("|| [PAUSED]"))
		}
		if m.ctrl.InSpike() {
			parts = append(parts, t.PillWarn.Render("! [SPIKE]"))
		}
	}
	if len(parts) > 0 {
		return strings.Join(parts, " ")
	}
	return t.PillLive.Render("● LIVE")
}

func (m DashboardModel) footerHints() []keyHint {
	if m.ctrl != nil {
		pauseDesc := "pause"
		if m.ctrl.IsPaused() {
			pauseDesc = "resume"
		}
		return []keyHint{
			{Key: "p", Desc: pauseDesc},
			{Key: "s", Desc: "spike"},
			{Key: "?", Desc: "help"},
			{Key: "q", Desc: "quit"},
		}
	}
	return []keyHint{
		{Key: "?", Desc: "help"},
		{Key: "q", Desc: "quit"},
	}
}

func (m DashboardModel) helpGroups() []helpGroup {
	controls := []keyHint{
		{Key: "q / ctrl+c", Desc: "Stop job and exit"},
		{Key: "? / f1", Desc: "Toggle this help"},
	}
	if m.ctrl != nil {
		controls = append([]keyHint{
			{Key: "p", Desc: "Pause or resume stream"},
			{Key: "s", Desc: "Trigger temporary volume spike"},
		}, controls...)
	}
	return []helpGroup{
		{Title: "Live Controls", Hints: controls},
	}
}

func (m DashboardModel) View() tea.View {
	w, h := effectiveDims(m.width, m.height)
	t := m.theme

	if m.width > 0 && m.height > 0 && (m.width < minTermWidth || m.height < minTermHeight) {
		v := tea.NewView(renderTooSmall(t, w, h))
		v.AltScreen = true
		return v
	}

	modeLabel := "Live Batch"
	if m.cfg.Mode == "stream" {
		modeLabel = "Live Stream"
	}
	headerCtx := modeLabel
	if m.cfg.Preset != "" {
		headerCtx += " · " + m.cfg.Preset
	}
	header := renderHeader(t, w, headerCtx, m.statusBadges())

	elapsedStr := m.snap.Elapsed.Round(100 * time.Millisecond).String()
	statusLeft := fmt.Sprintf("%s · %s · %s", m.cfg.Mode, m.cfg.Preset, elapsedStr)
	footer := renderFooter(t, w, statusLeft, m.footerHints())

	if m.showHelp {
		bodyH := max(1, h-lipgloss.Height(header)-lipgloss.Height(footer))
		overlay := renderHelpModal(t, w, bodyH, m.helpGroups())
		v := tea.NewView(renderShell(w, h, header, overlay, footer))
		v.AltScreen = true
		return v
	}

	body := m.renderBody(w, h-lipgloss.Height(header)-lipgloss.Height(footer))
	v := tea.NewView(renderShell(w, h, header, body, footer))
	v.AltScreen = true
	return v
}

func (m DashboardModel) renderBody(width, availH int) string {
	t := m.theme
	pad := outerPad(width)
	inner := max(20, width-pad*2)
	indent := strings.Repeat(" ", pad)

	// 1. Primary KPI strip (4 aligned columns).
	eventsVal := formatInt(m.snap.Events)
	if m.snap.Target > 0 {
		eventsVal = fmt.Sprintf("%s / %s", formatInt(m.snap.Events), formatInt(m.snap.Target))
	}
	rateVal := fmt.Sprintf("%.0f events/s", m.snap.EventsPerSec)
	bwVal := fmt.Sprintf("%.2f MB/s", m.snap.MBPerSec)
	elapsedVal := m.snap.Elapsed.Round(100 * time.Millisecond).String()
	if m.cfg.Mode == "stream" && m.cfg.Duration > 0 {
		elapsedVal += " / " + m.cfg.Duration.String()
	}

	kpiCols := []struct {
		label string
		value string
		style lipgloss.Style
	}{
		{"EVENTS", eventsVal, t.Title},
		{"THROUGHPUT", rateVal, t.AccentStyle},
		{"BANDWIDTH", bwVal, t.Body},
		{"ELAPSED", elapsedVal, t.Body},
	}

	colW := inner / len(kpiCols)
	kpiRendered := make([]string, 0, len(kpiCols))
	for i, c := range kpiCols {
		cw := colW
		if i == len(kpiCols)-1 {
			cw = inner - colW*(len(kpiCols)-1)
		}
		block := lipgloss.JoinVertical(
			lipgloss.Left,
			t.SectionTitle.Render(truncatePlain(c.label, cw-1)),
			c.style.Render(truncatePlain(c.value, cw-1)),
		)
		kpiRendered = append(kpiRendered, lipgloss.NewStyle().Width(cw).Render(block))
	}
	kpiRow := lipgloss.NewStyle().PaddingLeft(pad).Render(
		lipgloss.JoinHorizontal(lipgloss.Top, kpiRendered...),
	)

	// 2. Progress bar (batch or timed stream) & live throughput sparkline.
	var meters []string
	labelCol := 9
	if ratio, pctLabel, ok := m.progressState(); ok {
		barW := max(10, inner-labelCol-lipgloss.Width(pctLabel)-3)
		line := indent +
			t.MutedStyle.Render(fmt.Sprintf("%-*s", labelCol, "Progress")) + " " +
			renderProgressBar(t, ratio, barW) + "  " +
			t.Body.Render(pctLabel)
		meters = append(meters, line)
	}

	peakStr := fmt.Sprintf("peak %.0f/s", m.peakRate)
	sparkW := max(10, min(48, inner-labelCol-lipgloss.Width(peakStr)-3))
	sparkLine := indent +
		t.MutedStyle.Render(fmt.Sprintf("%-*s", labelCol, "Activity")) + " " +
		renderSparkline(t, m.rateHistory, sparkW) + "  " +
		t.MutedStyle.Render(peakStr)
	meters = append(meters, sparkLine)

	// 3. Chaos Telemetry + Job Profile 2-column split.
	sepCol := 3
	leftColW := (inner - sepCol) / 2
	rightColW := inner - sepCol - leftColW

	chaosCol := m.renderChaosColumn(leftColW, width >= wideThreshold)
	profileCol := m.renderProfileColumn(rightColW, width >= wideThreshold)

	colH := max(lipgloss.Height(chaosCol), lipgloss.Height(profileCol))
	dividerLines := make([]string, colH)
	for i := range dividerLines {
		dividerLines[i] = t.Rule.Render(" │ ")
	}
	vRule := strings.Join(dividerLines, "\n")

	splitSection := lipgloss.NewStyle().PaddingLeft(pad).Render(
		lipgloss.JoinHorizontal(
			lipgloss.Top,
			lipgloss.NewStyle().Width(leftColW).Render(chaosCol),
			vRule,
			lipgloss.NewStyle().Width(rightColW).Render(profileCol),
		),
	)

	sections := []string{
		"",
		kpiRow,
		"",
		strings.Join(meters, "\n"),
		"",
		indent + renderRule(t, inner),
		"",
		splitSection,
	}

	// 4. On taller terminals, show live reproducible CLI command preview wrapped cleanly.
	if availH >= 24 {
		cmdBlock := lipgloss.NewStyle().
			PaddingLeft(pad).
			Width(width - pad).
			Foreground(t.Muted).
			Render(ExportCLI(m.cfg))
		sections = append(sections,
			"",
			indent+renderRule(t, inner),
			"",
			indent+t.SectionTitle.Render("REPRODUCIBLE COMMAND"),
			cmdBlock,
		)
	}

	return strings.Join(sections, "\n")
}

func (m DashboardModel) progressState() (float64, string, bool) {
	if m.snap.Target > 0 {
		ratio := float64(m.snap.Events) / float64(m.snap.Target)
		if ratio > 1 {
			ratio = 1
		}
		return ratio, fmt.Sprintf("%5.1f%%", ratio*100), true
	}
	if m.cfg.Mode == "stream" && m.cfg.Duration > 0 {
		ratio := m.snap.Elapsed.Seconds() / m.cfg.Duration.Seconds()
		if ratio > 1 {
			ratio = 1
		}
		return ratio, fmt.Sprintf("%5.1f%%", ratio*100), true
	}
	return 0, "", false
}

func (m DashboardModel) renderChaosColumn(colW int, spacious bool) string {
	t := m.theme
	countStyle := func(n int64) lipgloss.Style {
		if n > 0 {
			return t.WarningStyle
		}
		return t.Body
	}
	formatChaosVal := func(count int64, rate float64) string {
		if rate > 0 {
			return fmt.Sprintf("%s  (%s)", formatInt(count), formatPct(rate))
		}
		return formatInt(count)
	}

	spikeVal := "normal"
	spikeStyle := t.MutedStyle
	if m.ctrl != nil && m.ctrl.InSpike() {
		spikeVal = "active (!)"
		spikeStyle = t.WarningStyle
	} else if m.cfg.Chaos.SpikeEvery > 0 {
		spikeVal = fmt.Sprintf("every %s (x%.1f)", m.cfg.Chaos.SpikeEvery, m.cfg.Chaos.SpikeMult)
		spikeStyle = t.Body
	}

	labelW := 12
	rows := []string{t.SectionTitle.Render("CHAOS TELEMETRY")}
	if spacious {
		rows = append(rows, "")
	}
	rows = append(rows,
		renderKVRow(t, "Duplicates", formatChaosVal(m.snap.Duplicates, m.cfg.Chaos.DuplicateRate), labelW, colW, countStyle(m.snap.Duplicates)),
		renderKVRow(t, "Late", formatChaosVal(m.snap.Late, m.cfg.Chaos.LateRate), labelW, colW, countStyle(m.snap.Late)),
		renderKVRow(t, "Nulls", formatChaosVal(m.snap.Nulls, m.cfg.Chaos.NullRate), labelW, colW, countStyle(m.snap.Nulls)),
		renderKVRow(t, "Malformed", formatChaosVal(m.snap.Malformed, m.cfg.Chaos.MalformedRate), labelW, colW, countStyle(m.snap.Malformed)),
		renderKVRow(t, "Spike", spikeVal, labelW, colW, spikeStyle),
	)
	return strings.Join(rows, "\n")
}

func (m DashboardModel) renderProfileColumn(colW int, spacious bool) string {
	t := m.theme
	labelW := 9

	outDesc := m.cfg.Output.Format
	if m.cfg.Output.Compression != "" && m.cfg.Output.Compression != "none" {
		outDesc += " · " + m.cfg.Output.Compression
	}
	if m.cfg.Output.Sink != "" && m.cfg.Output.Sink != "file" {
		outDesc = m.cfg.Output.Sink + " · " + outDesc
	}

	targetDisplay := m.cfg.Output.Target
	if targetDisplay == "" {
		targetDisplay = m.cfg.Output.Sink
	}
	availTarget := max(6, colW-labelW-1)
	targetDisplay = truncatePathLeft(targetDisplay, availTarget)

	seedStr := "random"
	if m.cfg.SeedSet {
		seedStr = fmt.Sprintf("%d", m.cfg.Seed)
	}

	rows := []string{t.SectionTitle.Render("JOB PROFILE")}
	if spacious {
		rows = append(rows, "")
	}
	rows = append(rows,
		renderKVRow(t, "Mode", m.cfg.Mode, labelW, colW, t.Body),
		renderKVRow(t, "Preset", m.cfg.Preset, labelW, colW, t.Body),
		renderKVRow(t, "Output", outDesc, labelW, colW, t.Body),
		renderKVRow(t, "Target", targetDisplay, labelW, colW, t.Body),
		renderKVRow(t, "Seed", seedStr, labelW, colW, t.MutedStyle),
	)
	return strings.Join(rows, "\n")
}
