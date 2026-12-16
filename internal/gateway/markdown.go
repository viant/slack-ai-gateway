package gateway

import (
	"strings"
	"unicode/utf8"

	"github.com/clipperhouse/uax29/v2/graphemes"
)

const MaxMarkdownCharacters = 12000

type codeFence struct{ marker, opening string }

// renderFencedMarkdown retains the original fence while closing and reopening
// it at multipart boundaries. The structural renderer calls it only for a
// complete, top-level fenced-code construct.
func renderFencedMarkdown(text string) []ReplyPart {
	remaining := []rune(text)
	var parts []ReplyPart
	var fence codeFence
	prefix := ""
	lineStart := true
	for len(remaining) > 0 {
		end := min(len(remaining), MaxMarkdownCharacters-utf8.RuneCountInString(prefix))
		if end < len(remaining) {
			boundary := markdownBoundary(remaining, end)
			// A long first code line must not emit an empty code part just
			// because the opening delimiter is its only earlier newline.
			if fence.marker != "" || markdownPrefixHasContent(string(remaining[:boundary])) {
				end = boundary
			}
			end = markdownGraphemeBoundary(remaining, end)
			if end == 0 {
				return RenderText(text)
			}
		}
		var next codeFence
		var suffix string
		for {
			next = advanceFence(string(remaining[:end]), fence, lineStart)
			suffix = ""
			if next.marker != "" {
				suffix = "\n" + next.marker
			}
			overflow := utf8.RuneCountInString(prefix) + end + utf8.RuneCountInString(suffix) - MaxMarkdownCharacters
			if overflow <= 0 {
				break
			}
			end = markdownGraphemeBoundary(remaining, end-overflow)
			if end == 0 {
				return RenderText(text)
			}
		}
		part := prefix + string(remaining[:end]) + suffix
		parts = append(parts, ReplyPart{Text: part, Format: ReplyMarkdown})
		lineStart = remaining[end-1] == '\n'
		remaining = remaining[end:]
		fence = next
		prefix = ""
		if fence.marker != "" {
			prefix = fence.opening + "\n"
		}
	}
	return parts
}

// Keep normal graphemes intact at hard code cuts. A single grapheme larger than
// the entire payload budget cannot be represented by a Markdown part; the
// caller then retains its literal source through the existing plain renderer.
func markdownGraphemeBoundary(text []rune, end int) int {
	if end >= len(text) {
		return len(text)
	}
	if end <= 0 {
		return 0
	}
	// Only the next rune is needed to decide whether the proposed boundary
	// continues a cluster. Avoid copying the complete remaining code payload.
	iterator := graphemes.FromString(string(text[:min(len(text), end+1)]))
	count, boundary := 0, 0
	for iterator.Next() {
		count += utf8.RuneCountInString(iterator.Value())
		if count > end {
			break
		}
		boundary = count
	}
	return boundary
}

func markdownBoundary(text []rune, end int) int {
	// Prefer complete paragraphs, then lines; a very long line splits by rune.
	for i := end - 1; i > 0; i-- {
		if text[i] == '\n' && text[i-1] == '\n' {
			return i + 1
		}
	}
	for i := end - 1; i >= 0; i-- {
		if text[i] == '\n' {
			return i + 1
		}
	}
	return end
}

func advanceFence(text string, state codeFence, lineStart bool) codeFence {
	return advanceFenceWithLimit(text, state, lineStart, MaxMarkdownCharacters)
}

func advanceFenceWithLimit(text string, state codeFence, lineStart bool, framingLimit int) codeFence {
	for _, line := range strings.SplitAfter(text, "\n") {
		if lineStart {
			value := strings.TrimRight(line, "\r\n")
			trimmed := strings.TrimLeft(value, " ")
			if len(value)-len(trimmed) <= 3 && len(trimmed) >= 3 && (trimmed[0] == '`' || trimmed[0] == '~') {
				n := 0
				for n < len(trimmed) && trimmed[n] == trimmed[0] {
					n++
				}
				if n >= 3 {
					if state.marker == "" {
						// Backticks in a backtick info string do not open a CommonMark fence.
						if (trimmed[0] != '`' || !strings.Contains(trimmed[n:], "`")) && (framingLimit == 0 || utf8.RuneCountInString(value)+n+2 < framingLimit) {
							// Framing itself must fit with at least one content character.
							// Pathological oversized delimiters/info stay as original text.
							state = codeFence{marker: trimmed[:n], opening: value}
						}
					} else if trimmed[0] == state.marker[0] && n >= len(state.marker) && strings.TrimSpace(trimmed[n:]) == "" {
						state = codeFence{}
					}
				}
			}
		}
		lineStart = strings.HasSuffix(line, "\n")
	}
	return state
}
