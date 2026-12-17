package gateway

import (
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/yuin/goldmark"
	"github.com/yuin/goldmark/ast"
	"github.com/yuin/goldmark/extension"
	tableast "github.com/yuin/goldmark/extension/ast"
	goldtext "github.com/yuin/goldmark/text"
)

func TestMarkdownSplit046BalancesCompleteSections(t *testing.T) {
	var sections []string
	for i := 1; i <= 6; i++ {
		sections = append(sections, fmt.Sprintf("### Section %d\n\nFirst paragraph with **bold** and a [link](https://example.test/%d).\n\nSecond paragraph.\n\n", i, i))
	}
	source := strings.Join(sections, "")
	parts, ok := SplitMarkdown(source)
	if !ok || len(parts) != 2 || parts[0].Text != strings.Join(sections[:3], "") || parts[1].Text != strings.Join(sections[3:], "") {
		t.Fatalf("did not choose the balanced section boundary: %+v", parts)
	}
	markdown046AssertPair(t, source, parts)
	for _, part := range parts {
		if strings.HasSuffix(strings.TrimSpace(part.Text), "### Section 3") || strings.HasPrefix(part.Text, "First paragraph") {
			t.Fatal("heading was separated from its body")
		}
	}
}

func TestMarkdownSplit046EarlierTieAndStructuralBalance(t *testing.T) {
	source := "AAA\n\nBBB\n\nCCC\n\n"
	parts, ok := SplitMarkdown(source)
	if !ok || parts[0].Text != "AAA\n\n" {
		t.Fatalf("the earlier equal candidate must win: %+v", parts)
	}
	markdown046AssertPair(t, source, parts)
	// All possible cuts follow an indivisible large paragraph. Balancing only
	// characters would cut before the heading run; include its structural cost.
	source = strings.Repeat("a", 1000) + "\n\n"
	for i := 1; i <= 10; i++ {
		source += fmt.Sprintf("# H%02d\n\n", i)
	}
	source += strings.Repeat("z", 100) + "\n\n"
	parts, ok = SplitMarkdown(source)
	if !ok || !strings.HasPrefix(parts[1].Text, "# H06\n\n") {
		t.Fatalf("did not balance the structural block cost: %+v", parts)
	}
	markdown046AssertPair(t, source, parts)
}

func TestMarkdownSplit046KeepsHeadingWithEveryBodyConstruct(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		safePrefix bool
	}{
		{"code", "```go\nfirst()\nsecond()\n```\n", true},
		{"table", "| A | B |\n| --- | --- |\n| one | two |\n| three | four |\n", false},
		{"list", "- first item\n- second item\n", true},
		{"quote", "> first quoted line\n> second quoted line\n", true},
		{"thematic break", "---\n", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := "### Heading\n\n" + tc.body
			if parts, ok := SplitMarkdown(source); ok || len(parts) != 0 {
				t.Fatalf("heading and its only body must remain atomic: %+v", parts)
			}
			if !tc.safePrefix {
				return
			}
			prefix := "Earlier independent paragraph.\n\n"
			parts, ok := SplitMarkdown(prefix + source)
			if !ok || len(parts) != 2 || parts[0].Text != prefix || parts[1].Text != source {
				t.Fatalf("the earlier safe boundary should preserve heading and body: %+v", parts)
			}
			markdown046AssertPair(t, prefix+source, parts)
		})
	}
}

func TestMarkdownSplit046KeepsAtomicAndReferenceConstructs(t *testing.T) {
	for _, source := range []string{
		"",
		"\r\n \t\n",
		"\xffinvalid UTF-8\n\nsecond paragraph",
		"A single paragraph with **bold** and a [link](https://example.test/path).",
		"# Heading\n\nThe body stays with its heading.\n",
		"- first item\n- second item\n\n  continuation\n",
		"> a quote\n> continued quote\n",
		"[label][ref]\n\nFirst paragraph.\n\nSecond paragraph.\n\n[ref]: https://example.test/\n",
		"<div>opaque HTML</div>\n\nsecond paragraph.\n",
		"```\n\n\n```\n",
		"```\na\n```\n",
		"```text\n👩‍💻\n```\n",
		"```text\na\u0301\n```\n",
		"| A | B |\n| --- | --- |\n| one | two |\n",
		"| A | B |\n| --- | --- |\n| one | two | omitted |\n| three | four | omitted |\n",
		strings.Repeat("x", 2*MaxMarkdownCharacters+1),
	} {
		if parts, ok := SplitMarkdown(source); ok || len(parts) != 0 {
			t.Fatalf("unsafe/atomic source should have no split proposal: %q => %+v", source[:min(len(source), 100)], parts)
		}
	}
	for _, source := range []string{
		"A paragraph.\n\n- list with [link](https://example.test/long/path)\n  - nested item\n\nFinal paragraph.\n",
		"A paragraph.\n\n> quote\nlazy continuation\n\nFinal paragraph.\n",
		"Title\r\n---\r\n\r\nBody paragraph.\r\n\r\nNext paragraph.\r\n",
	} {
		parts, ok := SplitMarkdown(source)
		if !ok {
			t.Fatalf("complete supported constructs have a safe boundary: %q", source)
		}
		markdown046AssertPair(t, source, parts)
		if strings.Join([]string{parts[0].Text, parts[1].Text}, "") != source {
			t.Fatal("ordinary container split must retain literal source without framing")
		}
	}
}

func TestMarkdownSplit046NestedOpaqueSuffix(t *testing.T) {
	for _, container := range []string{
		"- item\n\n  ```\n  code\n  ```\n\n",
		"> item\n>\n> ```\n> code\n> ```\n\n",
		"- item\n\n  nested title\n  ---\n\n",
		"> nested title\n> ---\n\n",
	} {
		// The boundary directly after this container could leave its closing
		// lexical suffix in the right child. A later boundary remains usable.
		source := container + "paragraph after the container\n\n# Next\n\nBody\n"
		parts, ok := SplitMarkdown(source)
		if !ok || strings.HasPrefix(parts[1].Text, "  ```") || strings.HasPrefix(parts[1].Text, "> ```") ||
			strings.HasPrefix(parts[1].Text, "  ---") || strings.HasPrefix(parts[1].Text, "> ---") {
			t.Fatalf("unsafe nested closing suffix at split: %q => %+v", source, parts)
		}
		markdown046AssertPair(t, source, parts)
	}
}

func TestMarkdownSplit046FencesUseLinesAndPreserveFraming(t *testing.T) {
	for _, tc := range []struct {
		opening, closing, eol string
	}{
		{"```go", "```", "\n"},
		{"~~~~python", "~~~~~", "\n"},
		{"  ```text", "```", "\r\n"},
	} {
		var lines []string
		for i := 1; i <= 20; i++ {
			lines = append(lines, fmt.Sprintf("line-%02d α 👩‍💻 a\u0301", i))
		}
		source := tc.opening + tc.eol + strings.Join(lines, tc.eol) + tc.eol + tc.closing + tc.eol
		parts, ok := SplitMarkdown(source)
		if !ok {
			t.Fatalf("standalone fenced code should split: %q", source)
		}
		markdown046AssertPair(t, source, parts)
		if !strings.HasPrefix(parts[1].Text, tc.opening+tc.eol+"line-11") {
			t.Fatalf("code split should prefer the middle complete line: %+v", parts)
		}
		leftDoc := markdown046Document(parts[0].Text)
		rightDoc := markdown046Document(parts[1].Text)
		left, leftOK := leftDoc.FirstChild().(*ast.FencedCodeBlock)
		right, rightOK := rightDoc.FirstChild().(*ast.FencedCodeBlock)
		if !leftOK || !rightOK || leftDoc.ChildCount() != 1 || rightDoc.ChildCount() != 1 {
			t.Fatal("both children must remain standalone fenced code")
		}
		if left.Lines().Len() == 0 || right.Lines().Len() == 0 {
			t.Fatal("code-only framing is not a useful child")
		}
	}
	// One very long line uses the same grapheme segmentation as the existing
	// renderer rather than splitting a joined emoji or a combining sequence.
	source := "```text\n" + strings.Repeat("👩‍💻a\u0301", 100) + "\n```\n"
	parts, ok := SplitMarkdown(source)
	if !ok {
		t.Fatal("standalone long code line should have grapheme boundaries")
	}
	markdown046AssertPair(t, source, parts)
	for _, p := range parts {
		if strings.Contains(p.Text, "👩\n```") || strings.Contains(p.Text, "👩‍\n```") || strings.Contains(p.Text, "a\n```") ||
			strings.HasPrefix(strings.TrimPrefix(p.Text, "```text\n"), "\u0301") || strings.HasPrefix(strings.TrimPrefix(p.Text, "```text\n"), "\u200d") {
			t.Fatal("split bisected a code grapheme")
		}
	}
	for _, source := range []string{"```go\n" + strings.Repeat("abc", 20), "```go\nfirst line\nsecond line\n"} {
		parts, ok := SplitMarkdown(source)
		if !ok {
			t.Fatal("unclosed standalone code should gain safe closing fences")
		}
		markdown046AssertPair(t, source, parts)
		for _, p := range parts {
			if !strings.HasSuffix(p.Text, "```") {
				t.Fatal("unclosed code child has no closing fence")
			}
		}
	}
}

func TestMarkdownSplit046TablesRetainEveryCell(t *testing.T) {
	for _, eol := range []string{"\n", "\r\n"} {
		header := "| Name | Value |" + eol + "| :--- | ---: |" + eol
		source := eol + header
		for i := 1; i <= 8; i++ {
			source += fmt.Sprintf("| row-%02d | value-%02d 👩‍💻 a\u0301 \\| `a\\|b` |%s", i, i, eol)
		}
		source += eol
		parts, ok := SplitMarkdown(source)
		if !ok {
			t.Fatal("multi-row standalone table should split")
		}
		markdown046AssertPair(t, source, parts)
		if !strings.HasPrefix(parts[1].Text, header) {
			t.Fatal("the exact original table header must be repeated")
		}
		for _, p := range parts {
			doc := markdown046Document(p.Text)
			table, ok := doc.FirstChild().(*tableast.Table)
			// Goldmark 1.4.13 keeps a stale cached document child count after
			// its paragraph-to-table transform; inspect the actual sibling chain.
			if !ok || table.NextSibling() != nil {
				t.Fatalf("expected a standalone table: %q", p.Text)
			}
			if table.ChildCount() != 5 {
				t.Fatalf("expected header + four whole rows, got %d: %q", table.ChildCount(), p.Text)
			}
		}
		for i := 1; i <= 8; i++ {
			if strings.Count(parts[0].Text+parts[1].Text, fmt.Sprintf("row-%02d", i)) != 1 {
				t.Fatalf("data row %d was lost or duplicated", i)
			}
		}
	}
	// A large repeated header must not produce a child as large as its parent.
	header := "| " + strings.Repeat("long", 200) + " | B |\n| --- | --- |\n"
	parts, ok := SplitMarkdown(header + "| one | 1 |\n| two | 2 |\n")
	if !ok {
		t.Fatal("a repeated header is allowed when both complete children are smaller")
	}
	markdown046AssertPair(t, header+"| one | 1 |\n| two | 2 |\n", parts)
}

func TestMarkdownSplit046CorpusAndRecursiveProgress(t *testing.T) {
	for _, f := range markdown044Corpus(t) {
		t.Run(f.ID, func(t *testing.T) {
			for _, source := range RenderMarkdown(f.Source) {
				if source.Format != ReplyMarkdown {
					continue
				}
				parts, ok := SplitMarkdown(source.Text)
				if !ok {
					if len(parts) != 0 {
						t.Fatal("unsplittable result must not carry partial output")
					}
					continue
				}
				markdown046AssertPair(t, source.Text, parts)
			}
		})
	}
	var visit func(string, int)
	visit = func(source string, depth int) {
		if depth == 0 {
			return
		}
		parts, ok := SplitMarkdown(source)
		if !ok {
			return
		}
		markdown046AssertPair(t, source, parts)
		for _, p := range parts {
			visit(p.Text, depth-1)
		}
	}
	visit(strings.Repeat("A paragraph with **bold** and 👩‍💻.\n\n", 256), 10)
}

func markdown046Document(source string) ast.Node {
	return goldmark.New(goldmark.WithExtensions(extension.GFM)).Parser().Parse(goldtext.NewReader([]byte(source)))
}

// Reconstruct exact source, permitting only the known repeated fence/header
// and closing-fence syntax. This does not regenerate prose from an AST.
func markdown046AssertPair(t *testing.T, source string, parts []ReplyPart) {
	t.Helper()
	if len(parts) != 2 {
		t.Fatalf("expected exactly two parts, got %d", len(parts))
	}
	for _, p := range parts {
		if p.Format != ReplyMarkdown || strings.TrimSpace(p.Text) == "" || !utf8.ValidString(p.Text) ||
			utf8.RuneCountInString(p.Text) >= utf8.RuneCountInString(source) || utf8.RuneCountInString(p.Text) > MaxMarkdownCharacters {
			t.Fatalf("not a smaller useful Markdown child: %+v", parts)
		}
	}
	left, right := parts[0].Text, parts[1].Text
	if left+right == source {
		return
	}
	lines := strings.SplitAfter(source, "\n")
	prefixes, suffixes := []string{""}, []string{""}
	for i, line := range lines {
		value := strings.TrimRight(line, "\r\n")
		trim := strings.TrimLeft(value, " ")
		if len(trim) >= 3 && (trim[0] == '`' || trim[0] == '~') {
			n := 0
			for n < len(trim) && trim[n] == trim[0] {
				n++
			}
			if n >= 3 {
				prefixes = append(prefixes, line)
				suffixes = append(suffixes, trim[:n], "\n"+trim[:n])
			}
		}
		if i+1 < len(lines) && strings.Contains(line, "|") && strings.Contains(lines[i+1], "|") && strings.Contains(lines[i+1], "-") && strings.Trim(lines[i+1], " |-:\t\r\n") == "" {
			prefixes = append(prefixes, line+lines[i+1])
		}
	}
	for _, closing := range suffixes {
		if !strings.HasSuffix(left, closing) {
			continue
		}
		originalLeft := strings.TrimSuffix(left, closing)
		if !strings.HasPrefix(source, originalLeft) {
			continue
		}
		rest := source[len(originalLeft):]
		for _, reopening := range prefixes {
			for _, finalClosing := range suffixes {
				if right == reopening+rest+finalClosing {
					return
				}
			}
		}
	}
	t.Fatalf("split lost or rewrote source: source=%q left=%q right=%q", source[:min(len(source), 180)], left[:min(len(left), 180)], right[:min(len(right), 180)])
}
