package tui

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"charm.land/lipgloss/v2"
)

const (
	minTermWidth  = 52
	minTermHeight = 16
	wideThreshold = 96
	defaultWidth  = 80
	defaultHeight = 24
)

type keyHint struct {
	Key  string
	Desc string
}

type helpGroup struct {
	Title string
	Hints []keyHint
}

// effectiveDims resolves zero/unset dimensions (e.g., headless tests before
// WindowSizeMsg) to the universal 80x24 baseline.
func effectiveDims(w, h int) (int, int) {
	if w <= 0 {
		w = defaultWidth
	}
	if h <= 0 {
		h = defaultHeight
	}
	return w, h
}

// outerPad returns horizontal screen margin adapted to terminal width.
func outerPad(width int) int {
	if width >= 80 {
		return 2
	}
	return 1
}

// renderRule draws a crisp horizontal hairline of width n.
func renderRule(t Theme, width int) string {
	if width <= 0 {
		return ""
	}
	return t.Rule.Render(strings.Repeat("─", width))
}

// renderHeader renders the top 2-line macro header: brand + context on the
// left, status badge on the right, separated by a thin hairline rule.
func renderHeader(t Theme, width int, context string, rightBadge string) string {
	pad := outerPad(width)
	inner := max(1, width-pad*2)

	left := t.Brand.Render("datagen")
	if context != "" {
		sep := t.Rule.Render("  ·  ")
		if width < wideThreshold {
			sep = t.Rule.Render(" · ")
		}
		left += sep + t.MutedStyle.Render(context)
	}

	leftW := lipgloss.Width(left)
	rightW := lipgloss.Width(rightBadge)

	// Truncate context if header would overflow on narrow terminals.
	if rightW > 0 && leftW+2+rightW > inner {
		avail := max(1, inner-rightW-2)
		plain := "datagen"
		if context != "" {
			plain += " · " + context
		}
		left = t.Brand.Render(truncatePlain(plain, avail))
		leftW = lipgloss.Width(left)
	}

	gap := max(1, inner-leftW-rightW)
	row := strings.Repeat(" ", pad) + left + strings.Repeat(" ", gap) + rightBadge
	rule := strings.Repeat(" ", pad) + renderRule(t, inner)
	return row + "\n" + rule
}

// renderFooter renders the docked 2-line bottom bar: thin hairline rule above,
// contextual status on the left, prioritized key hints on the right.
func renderFooter(t Theme, width int, status string, hints []keyHint) string {
	pad := outerPad(width)
	inner := max(1, width-pad*2)

	left := t.MutedStyle.Render(status)
	leftW := lipgloss.Width(left)

	sep := t.Rule.Render("  ·  ")
	if width < wideThreshold {
		sep = t.Rule.Render(" · ")
	}
	sepW := lipgloss.Width(sep)

	// Fit as many key hints as possible without wrapping.
	budget := inner - leftW - 2
	if budget < 0 {
		budget = 0
	}
	var rendered []string
	used := 0
	for _, h := range hints {
		part := t.KeyStyle.Render(h.Key) + " " + t.KeyDescStyle.Render(h.Desc)
		pw := lipgloss.Width(part)
		needed := pw
		if len(rendered) > 0 {
			needed += sepW
		}
		if used+needed > budget {
			break
		}
		rendered = append(rendered, part)
		used += needed
	}

	right := strings.Join(rendered, sep)
	rightW := lipgloss.Width(right)

	// If even left alone overflows inner, truncate left cleanly.
	if leftW > inner {
		left = t.MutedStyle.Render(truncatePlain(status, inner))
		leftW = lipgloss.Width(left)
		right = ""
		rightW = 0
	}

	gap := max(0, inner-leftW-rightW)
	row := strings.Repeat(" ", pad) + left + strings.Repeat(" ", gap) + right
	rule := strings.Repeat(" ", pad) + renderRule(t, inner)
	return rule + "\n" + row
}

// renderShell composes header, body, and docked footer into an exact width x height canvas.
func renderShell(width, height int, header, body, footer string) string {
	headerH := lipgloss.Height(header)
	footerH := lipgloss.Height(footer)
	bodyH := max(1, height-headerH-footerH)

	fittedBody := lipgloss.NewStyle().
		Width(width).
		Height(bodyH).
		MaxHeight(bodyH).
		Render(body)

	return lipgloss.JoinVertical(lipgloss.Left, header, fittedBody, footer)
}

// renderTooSmall renders a polite minimum-size notice centered in the terminal.
func renderTooSmall(t Theme, width, height int) string {
	msg := lipgloss.JoinVertical(
		lipgloss.Center,
		t.Title.Render("Terminal too small"),
		t.MutedStyle.Render(fmt.Sprintf("Current %dx%d · Minimum %dx%d", width, height, minTermWidth, minTermHeight)),
		"",
		t.KeyDescStyle.Render("Resize window or press ctrl+c to quit"),
	)
	return lipgloss.Place(width, height, lipgloss.Center, lipgloss.Center, msg)
}

// renderHelpModal renders a single-border centered help overlay for the current screen.
func renderHelpModal(t Theme, width, height int, groups []helpGroup) string {
	var lines []string
	lines = append(lines, t.Title.Render("Keyboard Shortcuts"))

	keyColW := 13
	for _, g := range groups {
		lines = append(lines, "", t.SectionTitle.Render(strings.ToUpper(g.Title)))
		for _, h := range g.Hints {
			kPad := max(1, keyColW-lipgloss.Width(h.Key))
			lines = append(lines,
				t.AccentStyle.Render(h.Key)+strings.Repeat(" ", kPad)+t.Body.Render(h.Desc),
			)
		}
	}

	lines = append(lines, "", t.MutedStyle.Render("Press esc, ?, or f1 to close"))
	content := strings.Join(lines, "\n")

	maxModalW := min(54, max(32, width-6))
	box := t.ModalFrame.MaxWidth(maxModalW).Render(content)
	return lipgloss.Place(width, height, lipgloss.Center, lipgloss.Center, box)
}

// renderKVRow renders a single aligned key-value pair that never exceeds maxW.
// Values always start at column labelW+1 so adjacent rows align strictly on a grid.
func renderKVRow(t Theme, label string, value string, labelW, maxW int, valStyle lipgloss.Style) string {
	lbl := truncatePlain(label, labelW)
	pad := max(1, labelW-lipgloss.Width(lbl)+1)
	availVal := max(1, maxW-labelW-1)
	val := truncatePlain(value, availVal)
	return t.MutedStyle.Render(lbl) + strings.Repeat(" ", pad) + valStyle.Render(val)
}

// renderProgressBar draws a sleek horizontal progress bar using thick/thin lines.
func renderProgressBar(t Theme, ratio float64, barWidth int) string {
	if barWidth <= 0 {
		return ""
	}
	if ratio < 0 {
		ratio = 0
	}
	if ratio > 1 {
		ratio = 1
	}
	filled := int(math.Round(ratio * float64(barWidth)))
	if filled > barWidth {
		filled = barWidth
	}
	empty := barWidth - filled
	return t.ProgressFill.Render(strings.Repeat("━", filled)) +
		t.ProgressTrack.Render(strings.Repeat("─", empty))
}

// renderSparkline renders a compact Unicode sparkline from recent throughput samples.
func renderSparkline(t Theme, samples []float64, width int) string {
	if width <= 0 {
		return ""
	}
	bars := []rune{'▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'}

	// Keep the most recent `width` samples.
	if len(samples) > width {
		samples = samples[len(samples)-width:]
	}

	maxVal := 0.0
	minVal := math.MaxFloat64
	for _, v := range samples {
		if v > maxVal {
			maxVal = v
		}
		if v > 0 && v < minVal {
			minVal = v
		}
	}

	// Keep slight headroom above steady-state max so flat throughput reads as a
	// calm mid-high line and sudden spikes jump visibly to full block height.
	scaleMax := maxVal * 1.25
	if minVal < math.MaxFloat64 && maxVal > minVal*1.2 {
		scaleMax = maxVal
	}

	var b strings.Builder
	// Left-pad track when fewer samples than width have been collected yet.
	padLeft := width - len(samples)
	if padLeft > 0 {
		b.WriteString(t.ProgressTrack.Render(strings.Repeat("·", padLeft)))
	}

	var active strings.Builder
	for _, v := range samples {
		if scaleMax <= 0 || v <= 0 {
			active.WriteRune('▁')
			continue
		}
		idx := int(math.Round((v / scaleMax) * float64(len(bars)-1)))
		if idx < 0 {
			idx = 0
		}
		if idx >= len(bars) {
			idx = len(bars) - 1
		}
		active.WriteRune(bars[idx])
	}
	b.WriteString(t.SparkStyle.Render(active.String()))
	return b.String()
}

// truncatePlain truncates plain text to fit within maxW terminal display columns,
// appending an ellipsis when truncated. Uses lipgloss.Width for display-width accuracy.
func truncatePlain(s string, maxW int) string {
	if maxW <= 0 {
		return ""
	}
	if lipgloss.Width(s) <= maxW {
		return s
	}
	if maxW == 1 {
		return "…"
	}
	target := maxW - 1
	var out strings.Builder
	curW := 0
	for _, r := range s {
		rs := string(r)
		rw := lipgloss.Width(rs)
		if curW+rw > target {
			break
		}
		out.WriteRune(r)
		curW += rw
	}
	out.WriteRune('…')
	return out.String()
}

// truncatePathLeft truncates long file paths from the left so the filename remains visible.
func truncatePathLeft(s string, maxW int) string {
	if maxW <= 0 {
		return ""
	}
	if lipgloss.Width(s) <= maxW {
		return s
	}
	if maxW == 1 {
		return "…"
	}
	runes := []rune(s)
	target := maxW - 1
	curW := 0
	start := len(runes)
	for i := len(runes) - 1; i >= 0; i-- {
		rw := lipgloss.Width(string(runes[i]))
		if curW+rw > target {
			break
		}
		curW += rw
		start = i
	}
	return "…" + string(runes[start:])
}

// formatInt formats non-negative integers with comma thousands separators for >= 1,000.
func formatInt(n int64) string {
	if n < 0 {
		return "-" + formatInt(-n)
	}
	s := strconv.FormatInt(n, 10)
	if len(s) <= 3 {
		return s
	}
	var b strings.Builder
	rem := len(s) % 3
	if rem > 0 {
		b.WriteString(s[:rem])
		if len(s) > rem {
			b.WriteByte(',')
		}
	}
	for i := rem; i < len(s); i += 3 {
		if i > rem {
			b.WriteByte(',')
		}
		b.WriteString(s[i : i+3])
	}
	return b.String()
}

// formatPct formats a [0, 1] probability rate concisely (e.g. 0.02 -> "2%").
func formatPct(rate float64) string {
	pct := rate * 100
	if pct == 0 {
		return "0%"
	}
	if pct == math.Trunc(pct) {
		return fmt.Sprintf("%.0f%%", pct)
	}
	return fmt.Sprintf("%.1f%%", pct)
}
