package tui

import (
	"image/color"

	"charm.land/huh/v2"
	"charm.land/lipgloss/v2"
)

// Theme centralizes all semantic colors and derived styles for both Bubble Tea
// views and embedded Huh forms. Bg stays transparent (lipgloss.NoColor) so the
// user's terminal background and transparency are preserved.
//
// Neutral tokens use pure achromatic hex values that match the xterm-256
// grayscale ramp cleanly so there is zero chromatic hue shift in 256-color
// terminals (such as tmux or SSH) as well as truecolor terminals.
type Theme struct {
	IsDark bool

	// Semantic palette tokens.
	Bg           color.Color
	Surface      color.Color
	Text         color.Color
	Muted        color.Color
	Accent       color.Color
	AccentFg     color.Color
	BorderActive color.Color
	BorderSubtle color.Color
	Success      color.Color
	Warning      color.Color
	Error        color.Color

	// Pre-built semantic styles.
	Brand         lipgloss.Style
	Title         lipgloss.Style
	SectionTitle  lipgloss.Style
	Body          lipgloss.Style
	MutedStyle    lipgloss.Style
	AccentStyle   lipgloss.Style
	SuccessStyle  lipgloss.Style
	WarningStyle  lipgloss.Style
	ErrorStyle    lipgloss.Style
	Rule          lipgloss.Style
	KeyStyle      lipgloss.Style
	KeyDescStyle  lipgloss.Style
	PillLive      lipgloss.Style
	PillWarn      lipgloss.Style
	PillError     lipgloss.Style
	PillDone      lipgloss.Style
	PillMuted     lipgloss.Style
	ModalFrame    lipgloss.Style
	ProgressFill  lipgloss.Style
	ProgressTrack lipgloss.Style
	SparkStyle    lipgloss.Style
}

// NewTheme constructs the adaptive semantic palette for dark or light terminals.
func NewTheme(isDark bool) Theme {
	ld := lipgloss.LightDark(isDark)

	t := Theme{
		IsDark:       isDark,
		Bg:           lipgloss.NoColor{},
		Surface:      ld(lipgloss.Color("#E4E4E4"), lipgloss.Color("#262626")),
		Text:         ld(lipgloss.Color("#1C1C1C"), lipgloss.Color("#EEEEEE")),
		Muted:        ld(lipgloss.Color("#626262"), lipgloss.Color("#8A8A8A")),
		Accent:       ld(lipgloss.Color("#2563EB"), lipgloss.Color("#5FAFFF")),
		AccentFg:     ld(lipgloss.Color("#FFFFFF"), lipgloss.Color("#121212")),
		BorderActive: ld(lipgloss.Color("#2563EB"), lipgloss.Color("#5FAFFF")),
		BorderSubtle: ld(lipgloss.Color("#C6C6C6"), lipgloss.Color("#3A3A3A")),
		Success:      ld(lipgloss.Color("#15803D"), lipgloss.Color("#5FD787")),
		Warning:      ld(lipgloss.Color("#B45309"), lipgloss.Color("#FFAF00")),
		Error:        ld(lipgloss.Color("#B91C1C"), lipgloss.Color("#FF5F5F")),
	}

	t.Brand = lipgloss.NewStyle().Bold(true).Foreground(t.Text)
	t.Title = lipgloss.NewStyle().Bold(true).Foreground(t.Text)
	t.SectionTitle = lipgloss.NewStyle().Bold(true).Foreground(t.Muted)
	t.Body = lipgloss.NewStyle().Foreground(t.Text)
	t.MutedStyle = lipgloss.NewStyle().Foreground(t.Muted)
	t.AccentStyle = lipgloss.NewStyle().Bold(true).Foreground(t.Accent)
	t.SuccessStyle = lipgloss.NewStyle().Bold(true).Foreground(t.Success)
	t.WarningStyle = lipgloss.NewStyle().Bold(true).Foreground(t.Warning)
	t.ErrorStyle = lipgloss.NewStyle().Bold(true).Foreground(t.Error)
	t.Rule = lipgloss.NewStyle().Foreground(t.BorderSubtle)
	t.KeyStyle = lipgloss.NewStyle().Bold(true).Foreground(t.Text)
	t.KeyDescStyle = lipgloss.NewStyle().Foreground(t.Muted)

	t.PillLive = lipgloss.NewStyle().
		Bold(true).
		Foreground(t.Success).
		Background(t.Surface).
		Padding(0, 1)
	t.PillWarn = lipgloss.NewStyle().
		Bold(true).
		Foreground(t.Warning).
		Background(t.Surface).
		Padding(0, 1)
	t.PillError = lipgloss.NewStyle().
		Bold(true).
		Foreground(t.Error).
		Background(t.Surface).
		Padding(0, 1)
	t.PillDone = lipgloss.NewStyle().
		Bold(true).
		Foreground(t.Accent).
		Background(t.Surface).
		Padding(0, 1)
	t.PillMuted = lipgloss.NewStyle().
		Foreground(t.Muted).
		Background(t.Surface).
		Padding(0, 1)

	t.ModalFrame = lipgloss.NewStyle().
		Border(lipgloss.RoundedBorder()).
		BorderForeground(t.BorderActive).
		Padding(1, 3)

	t.ProgressFill = lipgloss.NewStyle().Foreground(t.Accent)
	t.ProgressTrack = lipgloss.NewStyle().Foreground(t.BorderSubtle)
	t.SparkStyle = lipgloss.NewStyle().Foreground(t.Accent)

	return t
}

// HuhStyles builds a huh.Styles derived directly from this Theme's semantic tokens.
func (t Theme) HuhStyles() *huh.Styles {
	s := huh.ThemeBase(t.IsDark)

	activeRail := lipgloss.Border{Left: "▎"}
	subtleRail := lipgloss.Border{Left: "│"}

	s.Form.Base = lipgloss.NewStyle()
	s.Group.Base = lipgloss.NewStyle()
	s.Group.Title = lipgloss.NewStyle().Bold(true).Foreground(t.Text)
	s.Group.Description = lipgloss.NewStyle().Foreground(t.Muted).MarginBottom(1)
	s.FieldSeparator = lipgloss.NewStyle().SetString("\n\n")

	// Focused field: crisp left accent rail + high-contrast typography.
	s.Focused.Base = lipgloss.NewStyle().
		PaddingLeft(1).
		Border(activeRail, false, false, false, true).
		BorderForeground(t.BorderActive)
	s.Focused.Card = s.Focused.Base
	s.Focused.Title = lipgloss.NewStyle().Bold(true).Foreground(t.Text)
	s.Focused.NoteTitle = lipgloss.NewStyle().Bold(true).Foreground(t.Text).MarginBottom(1)
	s.Focused.Description = lipgloss.NewStyle().Foreground(t.Muted)
	s.Focused.ErrorIndicator = lipgloss.NewStyle().Foreground(t.Error).SetString(" !")
	s.Focused.ErrorMessage = lipgloss.NewStyle().Foreground(t.Error).Bold(true)

	s.Focused.SelectSelector = lipgloss.NewStyle().Bold(true).Foreground(t.Accent).SetString("▸ ")
	s.Focused.Option = lipgloss.NewStyle().Foreground(t.Text)
	s.Focused.SelectedOption = lipgloss.NewStyle().Bold(true).Foreground(t.Accent)
	s.Focused.UnselectedOption = lipgloss.NewStyle().Foreground(t.Text)
	s.Focused.NextIndicator = lipgloss.NewStyle().Foreground(t.Accent).MarginLeft(1).SetString("→")
	s.Focused.PrevIndicator = lipgloss.NewStyle().Foreground(t.Accent).MarginRight(1).SetString("←")

	s.Focused.MultiSelectSelector = lipgloss.NewStyle().Bold(true).Foreground(t.Accent).SetString("▸ ")
	s.Focused.SelectedPrefix = lipgloss.NewStyle().Foreground(t.Success).SetString("✓ ")
	s.Focused.UnselectedPrefix = lipgloss.NewStyle().Foreground(t.Muted).SetString("· ")

	// Style TextInput.Prompt without SetString because bubbles/textinput supplies the prompt text.
	s.Focused.TextInput.Prompt = lipgloss.NewStyle().Bold(true).Foreground(t.Accent)
	s.Focused.TextInput.Text = lipgloss.NewStyle().Foreground(t.Text)
	s.Focused.TextInput.Cursor = lipgloss.NewStyle().Foreground(t.Accent)
	s.Focused.TextInput.CursorText = lipgloss.NewStyle().Foreground(t.AccentFg)
	s.Focused.TextInput.Placeholder = lipgloss.NewStyle().Foreground(t.Muted)

	s.Focused.FocusedButton = lipgloss.NewStyle().
		Padding(0, 2).
		MarginRight(1).
		Bold(true).
		Foreground(t.AccentFg).
		Background(t.Accent)
	s.Focused.BlurredButton = lipgloss.NewStyle().
		Padding(0, 2).
		MarginRight(1).
		Foreground(t.Text).
		Background(t.Surface)
	s.Focused.Next = s.Focused.FocusedButton

	// Blurred field: quiet subtle hairline, muted label, readable current selection.
	s.Blurred = s.Focused
	s.Blurred.Base = lipgloss.NewStyle().
		PaddingLeft(1).
		Border(subtleRail, false, false, false, true).
		BorderForeground(t.BorderSubtle)
	s.Blurred.Card = s.Blurred.Base
	s.Blurred.Title = lipgloss.NewStyle().Foreground(t.Muted)
	s.Blurred.SelectSelector = lipgloss.NewStyle().Foreground(t.Muted).SetString("· ")
	s.Blurred.SelectedOption = lipgloss.NewStyle().Foreground(t.Text)
	s.Blurred.UnselectedOption = lipgloss.NewStyle().Foreground(t.Muted)
	s.Blurred.Option = lipgloss.NewStyle().Foreground(t.Muted)
	s.Blurred.NextIndicator = lipgloss.NewStyle()
	s.Blurred.PrevIndicator = lipgloss.NewStyle()
	s.Blurred.TextInput.Prompt = lipgloss.NewStyle().Foreground(t.Muted)
	s.Blurred.TextInput.Text = lipgloss.NewStyle().Foreground(t.Muted)
	s.Blurred.TextInput.Placeholder = lipgloss.NewStyle().Foreground(t.Muted)

	s.Help.ShortKey = t.KeyStyle
	s.Help.ShortDesc = t.KeyDescStyle
	s.Help.ShortSeparator = t.Rule

	return s
}

// FixedHuhTheme returns a huh.Theme pinned to this Theme's resolved palette.
// Use inside AppModel where Theme is recreated on tea.BackgroundColorMsg so
// terminals without OSC 11 support still render the intended dark default.
func (t Theme) FixedHuhTheme() huh.Theme {
	return huh.ThemeFunc(func(bool) *huh.Styles {
		return t.HuhStyles()
	})
}

// AdaptiveHuhTheme returns a huh.Theme that adapts dynamically to Huh's isDark flag.
func AdaptiveHuhTheme() huh.Theme {
	return huh.ThemeFunc(func(isDark bool) *huh.Styles {
		return NewTheme(isDark).HuhStyles()
	})
}
