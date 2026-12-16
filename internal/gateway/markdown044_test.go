package gateway

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"html"
	"os"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/yuin/goldmark"
	"github.com/yuin/goldmark/ast"
	"github.com/yuin/goldmark/extension"
	tableast "github.com/yuin/goldmark/extension/ast"
	goldtext "github.com/yuin/goldmark/text"
)

type markdown044Fixture struct {
	ID          string `json:"id"`
	Description string `json:"description"`
	SHA256      string `json:"sha256"`
	Source      string `json:"source"`
}

func markdown044Corpus(t *testing.T) []markdown044Fixture {
	t.Helper()
	data, err := os.ReadFile("testdata/markdown044/mb2.json")
	if err != nil {
		t.Fatal(err)
	}
	var result []markdown044Fixture
	if err = json.Unmarshal(data, &result); err != nil {
		t.Fatal(err)
	}
	if len(result) != 112 {
		t.Fatalf("frozen corpus has %d cases", len(result))
	}
	return result
}

// This checks a source prefix, never reconstructs source by parsing/serializing
// Markdown. Only known fence framing and original table headers may be synthetic.
func markdown044RoundTrip(t *testing.T, source string, parts []ReplyPart) {
	t.Helper()
	var openings, closings, headers []string
	lines := strings.SplitAfter(source, "\n")
	for i, line := range lines {
		value := strings.TrimRight(line, "\r\n")
		trim := strings.TrimLeft(value, " ")
		if len(trim) >= 3 && (trim[0] == '`' || trim[0] == '~') {
			n := 0
			for n < len(trim) && trim[n] == trim[0] {
				n++
			}
			if n >= 3 {
				openings = append(openings, value+"\n")
				closings = append(closings, "\n"+trim[:n])
			}
		}
		if i+1 < len(lines) && strings.Contains(line, "|") && strings.Contains(lines[i+1], "|") && strings.Trim(lines[i+1], " |-:\t\r\n") == "" && strings.Contains(lines[i+1], "-") {
			headers = append(headers, line+lines[i+1])
		}
	}
	remaining := source
	for i, part := range parts {
		if part.Text == "" || !utf8.ValidString(part.Text) {
			t.Fatalf("invalid part%d", i+1)
		}
		limit := MaxMarkdownCharacters
		if part.Format == ReplyPlain {
			limit = MaxReplyCharacters
		}
		if utf8.RuneCountInString(part.Text) > limit {
			t.Fatalf("part%d exceeds %s budget", i+1, part.Format)
		}
		actual := part.Text
		if part.Format == ReplyPlain {
			actual = html.UnescapeString(actual)
		}
		if !strings.HasPrefix(remaining, actual) {
			// A continuation's opening fence/header is added only when it is not
			// already the next bytes of the original source.
			for _, prefix := range append(append([]string{}, openings...), headers...) {
				if strings.HasPrefix(actual, prefix) && !strings.HasPrefix(remaining, prefix) {
					candidate := strings.TrimPrefix(actual, prefix)
					if len(candidate) > 0 && strings.HasPrefix(remaining, candidate[:min(len(candidate), 32)]) {
						actual = candidate
						break
					}
				}
			}
		}
		common := 0
		for common < len(actual) && common < len(remaining) && actual[common] == remaining[common] {
			common++
		}
		suffix := actual[common:]
		if suffix != "" {
			permitted := false
			for _, closing := range closings {
				if suffix == closing {
					permitted = true
					break
				}
			}
			if !permitted {
				t.Fatalf("part%d is not the next source interval: unmatched %q; next source %q", i+1, suffix[:min(len(suffix), 150)], remaining[common:min(len(remaining), common+100)])
			}
		}
		remaining = remaining[common:]
	}
	if remaining != "" {
		t.Fatalf("lost %d source bytes starting %q", len(remaining), remaining[:min(len(remaining), 100)])
	}
}

func TestMarkdown044MB2SourcePreservation(t *testing.T) {
	for _, f := range markdown044Corpus(t) {
		t.Run(f.ID, func(t *testing.T) {
			sum := sha256.Sum256([]byte(f.Source))
			if hex.EncodeToString(sum[:]) != f.SHA256 {
				t.Fatal("frozen source hash changed")
			}
			markdown044RoundTrip(t, f.Source, RenderMarkdown(f.Source))
		})
	}
}

func markdown044Blocks(text string) (blocks, headings int) {
	doc := goldmark.New(goldmark.WithExtensions(extension.GFM)).Parser().Parse(goldtext.NewReader([]byte(text)))
	rich := false
	for n := doc.FirstChild(); n != nil; n = n.NextSibling() {
		switch n.(type) {
		case *ast.Heading:
			headings++
			blocks++
			rich = false
		case *ast.ThematicBreak, *tableast.Table:
			blocks++
			rich = false
		default:
			if !rich {
				blocks++
				rich = true
			}
		}
	}
	return
}
func TestMarkdown044BlockBoundaries(t *testing.T) {
	for _, count := range []int{49, 50, 51} {
		for _, kind := range []string{"heading", "divider"} {
			t.Run(fmt.Sprintf("%s/%d", kind, count), func(t *testing.T) {
				var source strings.Builder
				for i := 1; i <= count; i++ {
					if kind == "heading" {
						fmt.Fprintf(&source, "### Title %d\n\n", i)
					} else {
						source.WriteString("---\n\n")
					}
				}
				parts := RenderMarkdown(source.String())
				want := 1
				if count > 50 {
					want = 2
				}
				if len(parts) != want {
					t.Fatalf("got%dparts want%d", len(parts), want)
				}
				total := 0
				for _, p := range parts {
					if p.Format != ReplyMarkdown {
						t.Fatal("ordinary boundary degraded to plain")
					}
					b, _ := markdown044Blocks(p.Text)
					if b > 50 {
						t.Fatalf("%d blocks", b)
					}
					total += b
				}
				if total != count {
					t.Fatalf("got%d blocks want%d", total, count)
				}
				markdown044RoundTrip(t, source.String(), parts)
			})
		}
	}
	for _, f := range markdown044Corpus(t) {
		if f.ID != "MB2-002" {
			continue
		}
		parts := RenderMarkdown(f.Source)
		if len(parts) != 2 {
			t.Fatalf("B04 got%dparts", len(parts))
		}
		headings := 0
		for _, p := range parts {
			if p.Format != ReplyMarkdown {
				t.Fatal("B04 must preserve Markdown")
			}
			blocks, h := markdown044Blocks(p.Text)
			if blocks > 50 {
				t.Fatalf("B04 oversized%dblocks", blocks)
			}
			headings += h
		}
		if headings != 25 || strings.Count(parts[0].Text+parts[1].Text, "View full response") != 1 {
			t.Fatal("B04 lost sections/link")
		}
		if strings.HasSuffix(strings.TrimSpace(parts[0].Text), "### Sekcja 25") {
			t.Fatal("heading orphaned from its body")
		}
	}
}

func TestMarkdown044TablesPreserveEveryCell(t *testing.T) {
	for _, f := range markdown044Corpus(t) {
		if f.ID != "MB2-097" && f.ID != "MB2-100" && f.ID != "MB2-106" && f.ID != "MB2-107" {
			continue
		}
		t.Run(f.ID, func(t *testing.T) {
			parts := RenderMarkdown(f.Source)
			markdown044RoundTrip(t, f.Source, parts)
			if f.ID == "MB2-100" {
				for _, p := range parts {
					if p.Format != ReplyPlain {
						t.Fatal("21columns must remain literal plain")
					}
				}
				return
			}
			totalDataRows := 0
			for _, p := range parts {
				doc := goldmark.New(goldmark.WithExtensions(extension.GFM)).Parser().Parse(goldtext.NewReader([]byte(p.Text)))
				for n := doc.FirstChild(); n != nil; n = n.NextSibling() {
					if table, ok := n.(*tableast.Table); ok {
						if table.ChildCount() > 100 || len(table.Alignments) > 20 || utf8.RuneCountInString(p.Text) > 10000 {
							t.Fatal("oversized table")
						}
						totalDataRows += table.ChildCount() - 1
					}
				}
			}
			want := 70
			if f.ID == "MB2-097" {
				want = 100
			}
			if totalDataRows != want {
				t.Fatalf("data rows got%d want%d", totalDataRows, want)
			}
		})
	}
	for _, source := range []string{
		"| A | B |\n| --- | --- |\n| 1 | 2 | 3 |\n",
		"| A | B |\n| --- | --- |\n| 1 | 2 ||\n",
		"| A | B |\n| --- | --- |\n| " + strings.Repeat("x", 10001) + " | 2 |\n",
	} {
		parts := RenderMarkdown(source)
		for _, p := range parts {
			if p.Format != ReplyPlain {
				t.Fatal("unsplittable table should stay literal")
			}
		}
		markdown044RoundTrip(t, source, parts)
	}
}
func TestMarkdown044AtomicAndReferenceBoundaries(t *testing.T) {
	for _, source := range []string{
		"[label](https://example.test/" + strings.Repeat("a", 13000) + ")",
		"**" + strings.Repeat("bold ", 2800) + "**",
		"- " + strings.Repeat("entry ", 2400) + "\n  - continuation",
		"> " + strings.Repeat("quoted ", 2200) + "\nlazy continuation",
		"[label][reference]\n\n" + strings.Repeat("paragraph\n\n", 1500) + "[reference]: https://example.test/path\n",
	} {
		parts := RenderMarkdown(source)
		for _, p := range parts {
			if p.Format != ReplyPlain {
				t.Fatal("unsafe atomic/reference splitting kept Markdown")
			}
		}
		markdown044RoundTrip(t, source, parts)
	}
	for _, source := range []string{
		"\r\nTitle\r\n---\r\n\r\nparagraph\r\n",
		"```\n```\n\n# Heading\n",
		"~~~\r\n~~~\r\n\r\nparagraph\r\n",
		"| | B |\r\n| --- | --- |\r\n| | |\r\n",
		"[label][ref]\n\n[ref]: https://example.test\n",
	} {
		markdown044RoundTrip(t, source, RenderMarkdown(source))
	}
}

func TestMarkdown044SupportedSmallConstructsStayMarkdown(t *testing.T) {
	for _, f := range markdown044Corpus(t) {
		if f.ID > "MB2-080" {
			continue
		}
		t.Run(f.ID, func(t *testing.T) {
			for _, part := range RenderMarkdown(f.Source) {
				if part.Format != ReplyMarkdown {
					t.Fatalf("supported small construct unexpectedly became plain: %s", f.Description)
				}
			}
		})
	}
	for _, source := range []string{"```\n```\n\n# Heading\n", "~~~\r\n~~~\r\n\r\nparagraph\r\n", "| | B |\r\n| --- | --- |\r\n| | |\r\n"} {
		for _, part := range RenderMarkdown(source) {
			if part.Format != ReplyMarkdown {
				t.Fatalf("native empty construct became plain: %q", source)
			}
		}
	}
}

func TestMarkdown044FencedHardCutsKeepGraphemes(t *testing.T) {
	const opening = "```text\n"
	source := opening + strings.Repeat("👩‍💻a\u0301", 6000) + "\n```\n"
	parts := RenderMarkdown(source)
	if len(parts) < 2 {
		t.Fatal("did not exercise hard cuts")
	}
	for i, p := range parts {
		if p.Format != ReplyMarkdown || !strings.HasPrefix(p.Text, opening) {
			t.Fatal("fenced code lost Markdown framing")
		}
		body := strings.TrimPrefix(p.Text, opening)
		if i+1 < len(parts) {
			body = strings.TrimSuffix(body, "\n```")
		}
		if body == "" {
			t.Fatal("opening delimiter produced an empty code-only message")
		}
		if strings.HasSuffix(body, "👩") || strings.HasSuffix(body, "👩\u200d") || strings.HasSuffix(body, "a") || strings.HasPrefix(body, "\u200d") || strings.HasPrefix(body, "\u0301") {
			t.Fatal("code cut bisected a grapheme")
		}
	}
	markdown044RoundTrip(t, source, parts)
}

func markdown044HeaderPrefix(count int) string {
	var prefix strings.Builder
	for i := 1; i <= count; i++ {
		fmt.Fprintf(&prefix, "# Heading %d\n\n", i)
	}
	return prefix.String()
}

func TestMarkdown044NestedOpaqueEndNeverBecomesNextMessageOpening(t *testing.T) {
	for _, tc := range []struct {
		name, container string
		headers         int
	}{
		{"list_fence", "- item\n\n  ```\n  code\n  ```\n\n", 49},
		{"list_empty_fence", "- item\n\n  ```\n  ```\n\n", 49},
		{"quote_fence", "> item\n>\n> ```\n> code\n> ```\n\n", 49},
		{"list_setext", "- item\n\n  nested title\n  ---\n\n", 48},
		{"quote_setext", "> nested title\n> ---\n\n", 48},
		{"quote_thematic", "> item\n>\n> ---\n\n", 48},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := markdown044HeaderPrefix(tc.headers) + tc.container + "# next\n\nbody\n"
			parts := RenderMarkdown(source)
			var literal strings.Builder
			for _, p := range parts {
				if p.Format != ReplyPlain {
					t.Fatal("opaque nested delimiter at a multipart cut must retain the full document as literal text")
				}
				literal.WriteString(html.UnescapeString(p.Text))
			}
			if literal.String() != source {
				t.Fatal("literal fallback lost source")
			}
			// The final top-level heading cannot become the body of a newly opened
			// fence/Setext construct in a later Markdown message.
			if strings.Count(literal.String(), "# next\n\nbody\n") != 1 {
				t.Fatal("next heading/body hidden or duplicated")
			}
			short := tc.container + "# next\n\nbody\n"
			shortParts := RenderMarkdown(short)
			if len(shortParts) != 1 || shortParts[0].Format != ReplyMarkdown || shortParts[0].Text != short {
				t.Fatal("an intact single-message nested construct need not degrade")
			}
		})
	}
}

func TestMarkdown044NestedOpaqueEndAtCharacterCutIsLiteral(t *testing.T) {
	container := "- item\n\n  ```\n  code\n  ```\n\n"
	// A preceding complete paragraph fills the character budget through the
	// final nested content line, forcing a boundary before its closing fence.
	source := strings.Repeat("a", 11960) + "\n\n" + container + "# next\n\n" + strings.Repeat("body ", 100)
	parts := RenderMarkdown(source)
	for _, p := range parts {
		if p.Format != ReplyPlain {
			t.Fatal("character-budget cut exposed a nested lexical suffix")
		}
	}
	markdown044RoundTrip(t, source, parts)
}

func TestMarkdown044SafeContainerBoundariesKeepMarkdown(t *testing.T) {
	for _, container := range []string{"- item\n  continuation\n\n", "> quote\nlazy continuation\n\n"} {
		source := markdown044HeaderPrefix(49) + container + "# next\n\nbody\n"
		parts := RenderMarkdown(source)
		if len(parts) < 2 {
			t.Fatal("did not force a structural split")
		}
		for _, p := range parts {
			if p.Format != ReplyMarkdown {
				t.Fatal("ordinary container does not have an opaque closing suffix")
			}
		}
		markdown044RoundTrip(t, source, parts)
	}
	// An opaque suffix joined to its following source interval remains intact;
	// unrelated later boundaries must not cause a whole-document degradation.
	source := "- item\n\n  ```\n  code\n  ```\n\nparagraph after the fence\n\n" + markdown044HeaderPrefix(51)
	parts := RenderMarkdown(source)
	if len(parts) < 2 {
		t.Fatal("did not exercise the unrelated later boundary")
	}
	for _, p := range parts {
		if p.Format != ReplyMarkdown {
			t.Fatal("safe nested envelope need not become literal")
		}
	}
	markdown044RoundTrip(t, source, parts)
}
