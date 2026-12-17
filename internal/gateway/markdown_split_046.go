package gateway

import (
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/clipperhouse/uax29/v2/graphemes"
	"github.com/yuin/goldmark"
	"github.com/yuin/goldmark/ast"
	"github.com/yuin/goldmark/extension"
	tableast "github.com/yuin/goldmark/extension/ast"
	"github.com/yuin/goldmark/parser"
	goldtext "github.com/yuin/goldmark/text"
)

// SplitMarkdown makes one lossless emergency split after Slack rejects a
// Markdown part. It returns exactly two smaller Markdown parts, or no proposal.
// It does not enforce recovery depth or decide when to fall back to plain text.
func SplitMarkdown(source string) ([]ReplyPart, bool) {
	if !utf8.ValidString(source) || strings.TrimSpace(source) == "" {
		return nil, false
	}
	characters := utf8.RuneCountInString(source)
	// Two valid wire parts cannot carry more than this, even before framing.
	if characters > 2*MaxMarkdownCharacters {
		return nil, false
	}
	context := parser.NewContext()
	document := goldmark.New(goldmark.WithExtensions(extension.GFM)).Parser().Parse(goldtext.NewReader([]byte(source)), parser.WithContext(context))
	if len(context.References()) != 0 {
		// Definitions must not be separated from uses or rewritten into links.
		return nil, false
	}
	s := newMarkdownSource(source)
	constructs, ok := s.constructs(document)
	if !ok {
		return nil, false
	}
	if len(constructs) == 1 {
		switch node := constructs[0].node.(type) {
		case *ast.FencedCodeBlock:
			return s.splitFencedMarkdown()
		case *tableast.Table:
			return s.splitMarkdownTable(constructs[0], node)
		}
	}
	for _, c := range constructs {
		if !supportedMarkdownConstruct(c.node) {
			return nil, false
		}
	}
	// Use the same rich-run/structural-block cost as the preventive renderer.
	// Prefix and suffix arrays avoid reparsing each possible source boundary.
	prefixCharacters := make([]int, len(constructs)+1)
	prefixBlocks, suffixBlocks := make([]int, len(constructs)+1), make([]int, len(constructs)+1)
	for i, c := range constructs {
		prefixCharacters[i+1] = prefixCharacters[i] + utf8.RuneCountInString(source[c.start:c.end])
		cost := 1 + c.extraBlocks
		if i > 0 && c.rich && constructs[i-1].rich {
			cost--
		}
		prefixBlocks[i+1] = prefixBlocks[i] + cost
	}
	for i := len(constructs) - 1; i >= 0; i-- {
		c := constructs[i]
		cost := 1 + c.extraBlocks
		if i+1 < len(constructs) && c.rich && constructs[i+1].rich {
			cost--
		}
		suffixBlocks[i] = suffixBlocks[i+1] + cost
	}
	choice := markdownSplitChoice{parent: characters, limit: MaxMarkdownCharacters}
	for i := 1; i < len(constructs); i++ {
		previous, next := constructs[i-1], constructs[i]
		if previous.opaqueEnd {
			// Native AST spans can leave a nested closing fence/underline in the
			// following interval. Keep that envelope with its owning container.
			continue
		}
		if _, heading := previous.node.(*ast.Heading); heading {
			if _, followingHeading := next.node.(*ast.Heading); !followingHeading {
				// Keep the first complete body construct with its heading,
				// regardless of whether Slack counts it as a rich run.
				continue
			}
		}
		choice.consider(previous.end, prefixCharacters[i], characters-prefixCharacters[i], prefixBlocks[i], suffixBlocks[i])
	}
	if !choice.found {
		return nil, false
	}
	return markdownSplitPair(source, source[:choice.cut], source[choice.cut:])
}

// A normalized sum gives character and structural balance equal weight. Visit
// candidates in source order and retain the earlier one on an exact tie.
type markdownSplitChoice struct {
	parent, limit int
	cut           int
	imbalance     int64
	weight        int64
	found         bool
}

func (c *markdownSplitChoice) consider(cut, leftCharacters, rightCharacters, leftBlocks, rightBlocks int) {
	if leftCharacters <= 0 || rightCharacters <= 0 || leftCharacters >= c.parent || rightCharacters >= c.parent ||
		leftCharacters > c.limit || rightCharacters > c.limit || leftBlocks > maxMarkdownBlocks || rightBlocks > maxMarkdownBlocks {
		return
	}
	// Compare exact normalized scores so mathematically equal boundaries
	// always retain the earlier one. Wire character/block limits bound these
	// products well within int64, including during the cross multiplication.
	blocks := int64(leftBlocks + rightBlocks)
	imbalance := int64(markdownSplitDistance(leftCharacters, rightCharacters))*blocks +
		int64(markdownSplitDistance(leftBlocks, rightBlocks))*int64(c.parent)
	weight := int64(c.parent) * blocks
	if !c.found || imbalance*c.weight < c.imbalance*weight {
		c.cut, c.imbalance, c.weight, c.found = cut, imbalance, weight, true
	}
}

func markdownSplitDistance(a, b int) int {
	if a > b {
		return a - b
	}
	return b - a
}

func markdownSplitPair(source, left, right string) ([]ReplyPart, bool) {
	parent := utf8.RuneCountInString(source)
	for _, text := range []string{left, right} {
		n := utf8.RuneCountInString(text)
		if strings.TrimSpace(text) == "" || n >= parent || n > MaxMarkdownCharacters {
			return nil, false
		}
	}
	return []ReplyPart{{Text: left, Format: ReplyMarkdown}, {Text: right, Format: ReplyMarkdown}}, true
}

func (s markdownSource) splitMarkdownTable(c markdownConstruct, table *tableast.Table) ([]ReplyPart, bool) {
	layout, ok := s.tableLayout(c, table)
	if !ok || len(layout.rows) < 3 {
		return nil, false // Both halves must retain at least one complete data row.
	}
	characters, headerCharacters := utf8.RuneCountInString(s.text), utf8.RuneCountInString(layout.header)
	choice := markdownSplitChoice{parent: characters, limit: maxMarkdownTableCharacters}
	leftCharacters := utf8.RuneCountInString(layout.prefix) + headerCharacters
	for i := 1; i+1 < len(layout.rows); i++ {
		leftCharacters += utf8.RuneCountInString(s.line(layout.rows[i]))
		if i+1 > maxMarkdownTableRows || len(layout.rows)-i > maxMarkdownTableRows {
			continue
		}
		cut := s.lineStarts[layout.rows[i+1]]
		choice.consider(cut, leftCharacters, characters-leftCharacters+headerCharacters, 1, 1)
	}
	if !choice.found {
		return nil, false
	}
	return markdownSplitPair(s.text, s.text[:choice.cut], layout.header+s.text[choice.cut:])
}

func (s markdownSource) splitFencedMarkdown() ([]ReplyPart, bool) {
	opening := 0
	for opening < len(s.lineStarts) && strings.TrimSpace(s.line(opening)) == "" {
		opening++
	}
	if opening == len(s.lineStarts) {
		return nil, false
	}
	framing := advanceFenceWithLimit(s.line(opening), codeFence{}, true, 0)
	if framing.marker == "" || !strings.HasSuffix(s.line(opening), "\n") {
		return nil, false
	}
	bodyStart, bodyEnd := s.lineEnd(opening), len(s.text)
	closed := false
	for line := opening + 1; line < len(s.lineStarts); line++ {
		if advanceFenceWithLimit(s.line(line), framing, true, 0).marker == "" {
			bodyEnd, closed = s.lineStarts[line], true
			break
		}
	}
	body := s.text[bodyStart:bodyEnd]
	if strings.TrimSpace(body) == "" {
		return nil, false
	}
	firstContent := len(body) - len(strings.TrimLeftFunc(body, unicode.IsSpace))
	lastContent := len(strings.TrimRightFunc(body, unicode.IsSpace))
	characters := utf8.RuneCountInString(s.text)
	prefixCharacters := utf8.RuneCountInString(s.text[:bodyStart])
	reopening := s.line(opening)
	reopeningCharacters := utf8.RuneCountInString(reopening)
	tail := ""
	if !closed {
		tail = markdownFenceClosing(s.text, framing.marker)
	}
	tailCharacters := utf8.RuneCountInString(tail)
	choice := markdownSplitChoice{parent: characters, limit: MaxMarkdownCharacters}
	consider := func(offset, bodyCharacters int) {
		if offset <= firstContent || offset >= lastContent {
			return
		}
		cut := bodyStart + offset
		leftCharacters := prefixCharacters + bodyCharacters
		closingCharacters := len(framing.marker) // Fence markers contain only ASCII.
		if !strings.HasSuffix(s.text[:cut], "\n") {
			closingCharacters++
		}
		choice.consider(cut, leftCharacters+closingCharacters,
			characters-leftCharacters+reopeningCharacters+tailCharacters, 1, 1)
	}
	offset, bodyCharacters := 0, 0
	for _, line := range strings.SplitAfter(body, "\n") {
		offset += len(line)
		bodyCharacters += utf8.RuneCountInString(line)
		if strings.HasSuffix(line, "\n") {
			consider(offset, bodyCharacters)
		}
	}
	if !choice.found {
		// Mid-line continuation beneath an indented opening could lose leading
		// source spaces through the parser's fence dedentation. Keep it atomic.
		if len(framing.opening) != len(strings.TrimLeft(framing.opening, " ")) {
			return nil, false
		}
		iterator := graphemes.FromString(body)
		bodyCharacters = 0
		for iterator.Next() {
			bodyCharacters += utf8.RuneCountInString(iterator.Value())
			consider(iterator.End(), bodyCharacters)
		}
	}
	if !choice.found {
		return nil, false
	}
	left := s.text[:choice.cut] + markdownFenceClosing(s.text[:choice.cut], framing.marker)
	right := reopening + s.text[choice.cut:] + tail
	return markdownSplitPair(s.text, left, right)
}

func markdownFenceClosing(prefix, marker string) string {
	if strings.HasSuffix(prefix, "\n") {
		return marker
	}
	return "\n" + marker
}
