package gateway

import (
	"strings"
	"unicode/utf8"

	"github.com/yuin/goldmark/ast"
	tableast "github.com/yuin/goldmark/extension/ast"
)

type markdownTableLayout struct {
	prefix, header, trailing string
	rows                     []int // Physical source lines, including the header.
}

// tableParts keeps source rows intact, including escaped pipes and inline code.
// Limits are checked on complete source text (a conservative cell-text bound).
// Any unknown envelope or overwide row degrades the WHOLE table to literal text.
func (s markdownSource) tableParts(c markdownConstruct, table *tableast.Table) []ReplyPart {
	original := s.text[c.start:c.end]
	plain := func() []ReplyPart { return RenderText(original) }
	layout, ok := s.tableLayout(c, table)
	if !ok {
		return plain()
	}
	header, prefix, trailing, rowLines := layout.header, layout.prefix, layout.trailing, layout.rows
	if len(rowLines) <= maxMarkdownTableRows && utf8.RuneCountInString(original) <= maxMarkdownTableCharacters {
		return []ReplyPart{{Text: original, Format: ReplyMarkdown}}
	}
	headerCharacters := utf8.RuneCountInString(header)
	if headerCharacters >= maxMarkdownTableCharacters {
		return plain()
	}
	// Preflight before returning any chunks: an unsplittable row must not cause
	// a duplicated prefix followed by a fallback of the complete original table.
	for _, line := range rowLines[1:] {
		if headerCharacters+utf8.RuneCountInString(s.line(line)) > maxMarkdownTableCharacters {
			return plain()
		}
	}
	var parts []ReplyPart
	var pending strings.Builder
	pending.WriteString(prefix)
	pending.WriteString(header)
	characters := utf8.RuneCountInString(prefix) + headerCharacters
	rows := 1
	if characters > maxMarkdownTableCharacters {
		return plain()
	}
	for _, line := range rowLines[1:] {
		row := s.line(line)
		n := utf8.RuneCountInString(row)
		if rows >= maxMarkdownTableRows || characters+n > maxMarkdownTableCharacters {
			parts = append(parts, ReplyPart{Text: pending.String(), Format: ReplyMarkdown})
			pending.Reset()
			pending.WriteString(header)
			characters = headerCharacters
			rows = 1
		}
		pending.WriteString(row)
		characters += n
		rows++
	}
	if characters+utf8.RuneCountInString(trailing) > maxMarkdownTableCharacters {
		return plain()
	}
	pending.WriteString(trailing)
	if pending.Len() > 0 {
		parts = append(parts, ReplyPart{Text: pending.String(), Format: ReplyMarkdown})
	}
	return parts
}

// tableLayout is shared by the preventive renderer and emergency splitter.
// Goldmark owns table recognition; this only verifies its complete lexical
// source envelope so slicing cannot omit cells, row separators or suffixes.
func (s markdownSource) tableLayout(c markdownConstruct, table *tableast.Table) (markdownTableLayout, bool) {
	invalid := func() (markdownTableLayout, bool) { return markdownTableLayout{}, false }
	if len(table.Alignments) > maxMarkdownTableColumns {
		return invalid()
	}
	var rowLines []int
	for row := table.FirstChild(); row != nil; row = row.NextSibling() {
		first, last, ok := contentSpan(row)
		if !ok {
			return invalid()
		}
		line := s.lineAt(first)
		if s.lineAt(max(first, last-1)) != line {
			return invalid()
		}
		if len(rowLines) > 0 && line <= rowLines[len(rowLines)-1] {
			return invalid()
		}
		if !tableRowRetained(s, row, line) {
			return invalid()
		}
		rowLines = append(rowLines, line)
	}
	if len(rowLines) == 0 {
		return invalid()
	}
	headerLine := rowLines[0]
	delimiterLine := headerLine + 1
	if delimiterLine >= len(s.lineStarts) {
		return invalid()
	}
	header := s.text[s.lineStarts[headerLine]:s.lineEnd(delimiterLine)]
	// Goldmark confirms table semantics; this only verifies its physical source
	// envelope before slicing, not a second table parser.
	if !strings.ContainsAny(s.line(delimiterLine), "-") {
		return invalid()
	}
	for i, line := range rowLines[1:] {
		if line != delimiterLine+1+i {
			return invalid()
		}
	}
	prefix := s.text[c.start:s.lineStarts[headerLine]]
	lastLine := delimiterLine
	if len(rowLines) > 1 {
		lastLine = rowLines[len(rowLines)-1]
	}
	trailing := s.text[s.lineEnd(lastLine):c.end]
	return markdownTableLayout{prefix: prefix, header: header, trailing: trailing, rows: rowLines}, true
}

// Goldmark's GFM parser intentionally ignores cells after the declared header
// width. Check that the unconsumed source suffix contains at most the optional
// closing pipe, otherwise Slack could silently omit those additional cells too.
func tableRowRetained(s markdownSource, row ast.Node, line int) bool {
	_, end, ok := contentSpan(row)
	if !ok || end > s.lineEnd(line) {
		return false
	}
	suffix := strings.TrimSpace(s.text[end:s.lineEnd(line)])
	return suffix == "" || suffix == "|"
}
