package tui

import (
	"context"
	"fmt"
	"io"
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

var (
	titleStyle = lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("205"))
	labelStyle = lipgloss.NewStyle().Foreground(lipgloss.Color("245"))
	badgeStyle = lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("220"))
)

type DashboardModel struct {
	cfg     config.Config
	metrics *engine.Metrics
	snap    engine.MetricsSnapshot
	cancel  context.CancelFunc
	ctrl    StreamControl
	done    bool
	err     error
}

func NewDashboardModel(cfg config.Config, metrics *engine.Metrics, cancel context.CancelFunc) DashboardModel {
	return DashboardModel{
		cfg:     cfg,
		metrics: metrics,
		snap:    metrics.Snapshot(time.Now()),
		cancel:  cancel,
	}
}

func (m *DashboardModel) SetStreamControl(ctrl StreamControl) {
	m.ctrl = ctrl
}

func (m DashboardModel) Init() tea.Cmd {
	return tickCmd()
}

func tickCmd() tea.Cmd {
	return tea.Tick(100*time.Millisecond, func(t time.Time) tea.Msg {
		return tickMsg(t)
	})
}

func (m DashboardModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tickMsg:
		m.snap = m.metrics.Snapshot(time.Time(msg))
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
		return m, tea.Quit
	case tea.KeyPressMsg:
		switch msg.String() {
		case "q", "ctrl+c":
			if m.cancel != nil {
				m.cancel()
			}
			return m, tea.Quit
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

func (m DashboardModel) View() tea.View {
	var b strings.Builder
	b.WriteString(titleStyle.Render("datagen — Live Metrics"))
	if m.ctrl != nil {
		if m.ctrl.IsPaused() {
			b.WriteString("  " + badgeStyle.Render("[PAUSED]"))
		}
		if m.ctrl.InSpike() {
			b.WriteString("  " + badgeStyle.Render("[SPIKE]"))
		}
	}
	b.WriteString("\n\n")

	fmt.Fprintf(&b, "%s %d", labelStyle.Render("Events:"), m.snap.Events)
	if m.snap.Target > 0 {
		pct := float64(m.snap.Events) / float64(m.snap.Target) * 100
		fmt.Fprintf(&b, " / %d (%.1f%%)", m.snap.Target, pct)
	}
	b.WriteString("\n")
	fmt.Fprintf(&b, "%s %.0f events/s   %.2f MB/s\n", labelStyle.Render("Rate:"), m.snap.EventsPerSec, m.snap.MBPerSec)
	fmt.Fprintf(&b, "%s duplicates=%d late=%d nulls=%d malformed=%d\n",
		labelStyle.Render("Chaos:"), m.snap.Duplicates, m.snap.Late, m.snap.Nulls, m.snap.Malformed)
	fmt.Fprintf(&b, "%s %s\n\n", labelStyle.Render("Elapsed:"), m.snap.Elapsed.Round(100*time.Millisecond))

	if m.ctrl != nil {
		b.WriteString(labelStyle.Render("Keys: [p] pause/resume  [s] spike  [q] quit"))
	} else {
		b.WriteString(labelStyle.Render("Keys: [q] quit"))
	}
	b.WriteString("\n")

	return tea.NewView(b.String())
}

func RunInteractive(ctx context.Context, runFn RunFunc, out io.Writer) error {
	cfg := config.DefaultConfig()
	form := NewWizardForm(&cfg)
	if err := form.Run(); err != nil {
		return err
	}

	cfg.ResolveDefaults()
	if err := cfg.Validate(); err != nil {
		return err
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var target int64
	if cfg.Mode == "batch" {
		target = cfg.Rows
	}
	metrics := engine.NewMetrics(target, time.Now())
	model := NewDashboardModel(cfg, metrics, cancel)
	p := tea.NewProgram(model)

	done := make(chan error, 1)
	go func() {
		err := runFn(runCtx, cfg, metrics, func(ctrl StreamControl) {
			p.Send(ctrlMsg{ctrl: ctrl})
		})
		done <- err
		p.Send(doneMsg{err: err})
	}()

	finalModel, err := p.Run()
	cancel()
	runErr := <-done
	if err != nil {
		return err
	}
	if runErr != nil {
		return runErr
	}
	if dm, ok := finalModel.(DashboardModel); ok && dm.err != nil {
		return dm.err
	}

	fmt.Fprintf(out, "\nReproducible command:\n  %s\n", ExportCLI(cfg))
	return nil
}
