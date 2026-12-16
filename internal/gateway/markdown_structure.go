package gateway

import (
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/yuin/goldmark"
	"github.com/yuin/goldmark/ast"
	"github.com/yuin/goldmark/extension"
	tableast "github.com/yuin/goldmark/extension/ast"
	"github.com/yuin/goldmark/parser"
	goldtext "github.com/yuin/goldmark/text"
)

const maxMarkdownBlocks = 50
const maxMarkdownTableCharacters = 10000
const maxMarkdownTableRows = 100
const maxMarkdownTableColumns = 20

// A construct owns an exact, nonoverlapping interval of the original source.
// Parser segments identify content, not lexical envelopes: physical line ranges
// also retain list/quote markers, Setext underlines and fence delimiters.
type markdownConstruct struct {
	start, end  int
	node        ast.Node
	rich        bool
	extraBlocks int
	opaqueEnd   bool
}

type markdownSource struct {
	text       string
	lineStarts []int
}

func newMarkdownSource(text string) markdownSource {
	s := markdownSource{text: text, lineStarts: []int{0}}
	for i := 0; i < len(text); i++ {
		if text[i] == '\n' && i+1 < len(text) {
			s.lineStarts = append(s.lineStarts, i+1)
		}
	}
	return s
}
func (s markdownSource) lineAt(offset int) int {
	return max(0, sort.Search(len(s.lineStarts), func(i int) bool { return s.lineStarts[i] > offset })-1)
}
func (s markdownSource) lineEnd(line int) int {
	if line+1 < len(s.lineStarts) {
		return s.lineStarts[line+1]
	}
	return len(s.text)
}
func (s markdownSource) line(line int) string { return s.text[s.lineStarts[line]:s.lineEnd(line)] }

// RenderMarkdown retains standard Markdown where a complete construct can be
// represented safely. Literal plain parts preserve constructs that cannot fit;
// callers persist and send the returned format rather than assuming Markdown.
func RenderMarkdown(source string) []ReplyPart {
	if strings.TrimSpace(source) == "" {
		return RenderText(source)
	}
	context := parser.NewContext()
	document := goldmark.New(goldmark.WithExtensions(extension.GFM)).Parser().Parse(goldtext.NewReader([]byte(source)), parser.WithContext(context))
	s := newMarkdownSource(source)
	constructs, ok := s.constructs(document)
	if !ok {
		return RenderText(source)
	}
	var parts []ReplyPart
	var pending strings.Builder
	characters, blocks := 0, 0
	lastRich := false
	lastOpaqueEnd, unsafeSplit := false, false
	flush := func() {
		if pending.Len() > 0 {
			unsafeSplit = unsafeSplit || lastOpaqueEnd
			parts = append(parts, ReplyPart{Text: pending.String(), Format: ReplyMarkdown})
			pending.Reset()
		}
		characters, blocks, lastRich = 0, 0, false
		lastOpaqueEnd = false
	}
	cost := func(c markdownConstruct, rich bool) int {
		if c.rich && rich {
			return c.extraBlocks
		}
		return 1 + c.extraBlocks
	}
	for i, c := range constructs {
		original := source[c.start:c.end]
		n := utf8.RuneCountInString(original)
		if table, yes := c.node.(*tableast.Table); yes {
			flush()
			parts = append(parts, s.tableParts(c, table)...)
			continue
		}
		if n > MaxMarkdownCharacters || c.extraBlocks+1 > maxMarkdownBlocks || !supportedMarkdownConstruct(c.node) {
			flush()
			unsafeSplit = unsafeSplit || c.opaqueEnd
			if _, yes := c.node.(*ast.FencedCodeBlock); yes && n > MaxMarkdownCharacters && fenceCanFrame(original) {
				parts = append(parts, renderFencedMarkdown(original)...)
			} else {
				parts = append(parts, RenderText(original)...)
			}
			continue
		}
		// Keep a heading with the following rich construct whenever both fit. A
		// block limit must not orphan B04's final heading from its body.
		reserveCharacters, reserveBlocks := n, cost(c, lastRich)
		if _, heading := c.node.(*ast.Heading); heading && i+1 < len(constructs) && constructs[i+1].rich {
			following := constructs[i+1]
			followingSize := utf8.RuneCountInString(source[following.start:following.end])
			if n+followingSize <= MaxMarkdownCharacters && 2+following.extraBlocks <= maxMarkdownBlocks {
				reserveCharacters += followingSize
				reserveBlocks += 1 + following.extraBlocks
			}
		}
		if pending.Len() > 0 && (characters+reserveCharacters > MaxMarkdownCharacters || blocks+reserveBlocks > maxMarkdownBlocks) {
			flush()
		}
		blocks += cost(c, lastRich)
		characters += n
		lastRich = c.rich
		lastOpaqueEnd = c.opaqueEnd
		pending.WriteString(original)
	}
	flush()
	// Native segments omit nested closing fences and Setext underlines. If a
	// container ends in such a block, its lexical suffix can belong to the
	// next source interval. Keep it in the same message, or use the complete
	// original document as literal text; never guess container-prefix grammar.
	if unsafeSplit {
		return RenderText(source)
	}
	// Reference definitions are outside some AST content spans. Do not separate
	// their uses or invent a reference-to-inline reserializer.
	if len(context.References()) > 0 && (len(parts) != 1 || parts[0].Format != ReplyMarkdown) {
		return RenderText(source)
	}
	return parts
}

func supportedMarkdownConstruct(node ast.Node) bool {
	switch node.(type) {
	case *ast.Paragraph, *ast.TextBlock, *ast.Heading, *ast.ThematicBreak, *ast.FencedCodeBlock, *ast.CodeBlock, *ast.List, *ast.Blockquote:
		return !containsMarkdownTable(node)
	}
	return false
}
func containsMarkdownTable(node ast.Node) bool {
	for child := node.FirstChild(); child != nil; child = child.NextSibling() {
		if _, ok := child.(*tableast.Table); ok {
			return true
		}
		if containsMarkdownTable(child) {
			return true
		}
	}
	return false
}
func contentSpan(node ast.Node) (start, end int, ok bool) {
	start, end = -1, -1
	ast.Walk(node, func(n ast.Node, entering bool) (ast.WalkStatus, error) {
		if !entering || n.Type() == ast.TypeInline {
			return ast.WalkContinue, nil
		}
		lines := n.Lines()
		for i := 0; i < lines.Len(); i++ {
			segment := lines.At(i)
			if start < 0 || segment.Start < start {
				start = segment.Start
			}
			end = max(end, segment.Stop)
		}
		if block, ok := n.(*ast.HTMLBlock); ok && block.HasClosure() {
			segment := block.ClosureLine
			if start < 0 || segment.Start < start {
				start = segment.Start
			}
			end = max(end, segment.Stop)
		}
		return ast.WalkContinue, nil
	})
	return start, end, start >= 0 && end >= start
}
func nestedStructuralBlocks(node ast.Node) int {
	count := 0
	for n := node.FirstChild(); n != nil; n = n.NextSibling() {
		switch n.(type) {
		case *ast.Heading, *ast.ThematicBreak, *tableast.Table:
			count++
		}
		count += nestedStructuralBlocks(n)
	}
	return count
}

func opaqueContainerEnd(node ast.Node) bool {
	switch node.(type) {
	case *ast.List, *ast.Blockquote:
	default:
		return false
	}
	for {
		switch node.(type) {
		case *ast.FencedCodeBlock, *ast.Heading, *ast.ThematicBreak, *tableast.Table, *ast.HTMLBlock:
			return true
		}
		var last ast.Node
		for child := node.FirstChild(); child != nil; child = child.NextSibling() {
			if child.Type() != ast.TypeInline {
				last = child
			}
		}
		if last == nil {
			return false
		}
		node = last
	}
}

func (s markdownSource) constructs(document ast.Node) ([]markdownConstruct, bool) {
	var result []markdownConstruct
	cursor := 0
	for node := document.FirstChild(); node != nil; node = node.NextSibling() {
		first, last, hasContent := contentSpan(node)
		// Native reference-definition removal can leave an empty TextBlock.
		// It contributes no rendered content; retain its source in the gap
		// owned by the next construct (or the final source suffix).
		if _, empty := node.(*ast.TextBlock); empty && !hasContent {
			continue
		}
		end := 0
		switch node.(type) {
		case *ast.FencedCodeBlock:
			opening := -1
			for i := s.lineAt(cursor); i < len(s.lineStarts); i++ {
				if s.lineStarts[i] < cursor {
					continue
				}
				if advanceFenceWithLimit(s.line(i), codeFence{}, true, 0).marker != "" {
					opening = i
					break
				}
				if strings.TrimSpace(s.line(i)) != "" {
					return nil, false
				}
			}
			if opening < 0 {
				return nil, false
			}
			fence := advanceFenceWithLimit(s.line(opening), codeFence{}, true, 0)
			end = len(s.text)
			for i := opening + 1; i < len(s.lineStarts); i++ {
				next := advanceFenceWithLimit(s.line(i), fence, true, 0)
				if next.marker == "" {
					end = s.lineEnd(i)
					break
				}
				fence = next
			}
		case *ast.ThematicBreak:
			found := false
			for i := s.lineAt(cursor); i < len(s.lineStarts); i++ {
				if s.lineStarts[i] < cursor {
					continue
				}
				line := s.line(i)
				if strings.TrimSpace(line) == "" {
					continue
				}
				if thematicSourceLine(line) {
					end = s.lineEnd(i)
					found = true
				}
				break
			}
			if !found {
				return nil, false
			}
		default:
			if !hasContent || first < cursor || last > len(s.text) {
				return nil, false
			}
			end = s.lineEnd(s.lineAt(max(first, last-1)))
			if _, heading := node.(*ast.Heading); heading {
				firstLine := s.lineAt(first)
				if !atxSourceLine(s.line(firstLine)) {
					underline := s.lineAt(max(first, last-1)) + 1
					if underline >= len(s.lineStarts) || !setextSourceLine(s.line(underline)) {
						return nil, false
					}
					end = s.lineEnd(underline)
				}
			}
		}
		// Keep inter-construct blank separators with the preceding source
		// interval, preserving paragraph boundaries at the end of a part.
		for line := s.lineAt(max(0, end-1)) + 1; line < len(s.lineStarts) && s.lineStarts[line] == end && strings.TrimSpace(s.line(line)) == ""; line++ {
			end = s.lineEnd(line)
		}
		if end <= cursor || end > len(s.text) {
			return nil, false
		}
		rich := true
		switch node.(type) {
		case *ast.Heading, *ast.ThematicBreak, *tableast.Table:
			rich = false
		}
		result = append(result, markdownConstruct{start: cursor, end: end, node: node, rich: rich, extraBlocks: nestedStructuralBlocks(node), opaqueEnd: opaqueContainerEnd(node)})
		cursor = end
	}
	if len(result) == 0 {
		return nil, false
	}
	result[len(result)-1].end = len(s.text)
	// The final interval includes every remaining lexical suffix through EOF.
	result[len(result)-1].opaqueEnd = false
	return result, true
}
func thematicSourceLine(line string) bool {
	line = strings.TrimRight(line, "\r\n")
	trimmed := strings.TrimLeft(line, " ")
	if len(line)-len(trimmed) > 3 || len(trimmed) == 0 {
		return false
	}
	marker := trimmed[0]
	if marker != '*' && marker != '-' && marker != '_' {
		return false
	}
	count := 0
	for _, r := range trimmed {
		if r == rune(marker) {
			count++
		} else if r != ' ' && r != '\t' {
			return false
		}
	}
	return count >= 3
}
func setextSourceLine(line string) bool {
	line = strings.TrimRight(line, "\r\n")
	trimmed := strings.TrimLeft(line, " ")
	if len(line)-len(trimmed) > 3 || len(trimmed) == 0 {
		return false
	}
	trimmed = strings.TrimRight(trimmed, " \t")
	marker := trimmed[0]
	return (marker == '-' || marker == '=') && strings.Trim(trimmed, string(marker)) == ""
}
func atxSourceLine(line string) bool {
	line = strings.TrimLeft(line, " ")
	n := 0
	for n < len(line) && line[n] == '#' {
		n++
	}
	return n > 0 && n <= 6 && (n == len(line) || line[n] == ' ' || line[n] == '\t' || line[n] == '\r' || line[n] == '\n')
}
func fenceCanFrame(source string) bool {
	for _, line := range strings.SplitAfter(source, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		state := advanceFenceWithLimit(line, codeFence{}, true, MaxMarkdownCharacters)
		return state.marker != ""
	}
	return false
}
