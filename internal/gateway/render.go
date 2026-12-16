package gateway

import (
	"html"
	"strings"

	"github.com/clipperhouse/uax29/v2/graphemes"
)

const MaxReplyCharacters = 4000

// RenderText produces persisted, escaped Slack plain-text parts. The sender must
// disable markdown and automatic parsing and preserve this single escaped layer.
// Each source rune is one indivisible unit, including its escaped representation.
func RenderText(text string) []ReplyPart {
	if strings.TrimSpace(text) == "" {
		text = "The query completed without a text response."
	}
	return renderText(text, MaxReplyCharacters)
}

// SplitRenderedText reuses the plain renderer at a smaller wire-format limit.
// Input already carries RenderText's escaped layer. Decode exactly that layer
// before reusing the same indivisible rune/escape units; do not substitute empty
// response text because a persisted interior part can contain only whitespace.
// New wire boundaries preserve whole grapheme clusters whenever one cluster
// fits the limit; the durable RenderText serialization remains unchanged.
func SplitRenderedText(text string, limit int) []ReplyPart {
	if limit <= 0 {
		return nil
	}
	source := html.UnescapeString(text)
	iterator := graphemes.FromString(source)
	var parts []ReplyPart
	start, count := 0, 0
	flush := func(end int) {
		if end > start {
			parts = append(parts, renderText(source[start:end], limit)...)
		}
		start, count = end, 0
	}
	for iterator.Next() {
		width := 0
		for _, r := range iterator.Value() {
			_, n := renderedTextRune(r)
			width += n
		}
		if width > limit {
			flush(iterator.Start())
			// An individual cluster larger than the entire section cannot
			// remain atomic. Reuse the existing rune/escape-unit splitter.
			flush(iterator.End())
			continue
		}
		if count+width > limit {
			flush(iterator.Start())
		}
		count += width
	}
	flush(len(source))
	return parts
}

func renderedTextRune(r rune) (string, int) {
	switch r {
	case '&':
		return "&amp;", 5
	case '<':
		return "&lt;", 4
	case '>':
		return "&gt;", 4
	default:
		return string(r), 1
	}
}

func renderText(text string, limit int) []ReplyPart {
	if limit <= 0 {
		return nil
	}
	var parts []ReplyPart
	var part strings.Builder
	count := 0
	for _, r := range text {
		s, size := renderedTextRune(r)
		if size > limit {
			break
		}
		if count+size > limit {
			parts = append(parts, ReplyPart{Text: part.String(), Format: ReplyPlain})
			part.Reset()
			count = 0
		}
		part.WriteString(s)
		count += size
	}
	if part.Len() > 0 {
		parts = append(parts, ReplyPart{Text: part.String(), Format: ReplyPlain})
	}
	return parts
}
