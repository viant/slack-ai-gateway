package gateway

import (
	"html"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestRenderedSections044PreserveGraphemesAndSource(t *testing.T) {
	for _, tc := range []struct{ name, suffix string }{
		{"ZWJ", "👩‍💻tail"},
		{"combining", "a\u0301tail"},
		{"regional_indicators", "🇵🇱tail"},
		{"variation_selector", "✈️tail"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := strings.Repeat("x", 2999) + tc.suffix
			persisted := RenderText(source)
			if len(persisted) != 1 {
				t.Fatal("fixture must stay inside one legacy durable part")
			}
			sections := SplitRenderedText(persisted[0].Text, 3000)
			if len(sections) != 2 || sections[0].Text != strings.Repeat("x", 2999) || html.UnescapeString(sections[1].Text) != tc.suffix {
				t.Fatalf("new wire boundary bisected a grapheme: %#v", sections)
			}
			checkRenderedSections044(t, persisted[0].Text, sections)
		})
	}
}

func TestRenderedSections044PreserveEntitiesWhitespaceAndLegacyRows(t *testing.T) {
	for _, source := range []string{
		strings.Repeat("x", 2999) + "<&>&amp; &lt; &#128512; &copy; tail",
		strings.Repeat("x", 2997) + "&tail",
		strings.Repeat("x", 2996) + "<tail",
		strings.Repeat("x", 2996) + ">tail",
		strings.Repeat(" ", 4000),
		strings.Repeat("\r\n\t ", 1000),
		"&amp; &lt; &gt; &#128512; &copy; &AMP; &notit; <@U123> <!here>",
	} {
		// Bypass the response-level empty-result substitution intentionally: an
		// interior persisted part of a longer answer may consist only of spaces.
		persisted := renderText(source, MaxReplyCharacters)
		for _, p := range persisted {
			sections := SplitRenderedText(p.Text, 3000)
			checkRenderedSections044(t, p.Text, sections)
			var decoded strings.Builder
			for _, section := range sections {
				decoded.WriteString(html.UnescapeString(section.Text))
			}
			if decoded.String() != html.UnescapeString(p.Text) {
				t.Fatal("literal entity decoded twice or whitespace substituted")
			}
		}
	}
}

func TestRenderedSections044OversizeClusterUsesBoundedRuneUnits(t *testing.T) {
	for _, cluster := range []string{"a" + strings.Repeat("\u0301", 6500), "&" + strings.Repeat("\u0301", 6500)} {
		// A larger legacy row also exercises transport segmentation without
		// changing its existing persisted representation or durable message count.
		persisted := renderText("before "+cluster+" after", 20000)[0].Text
		sections := SplitRenderedText(persisted, 3000)
		if len(sections) < 3 {
			t.Fatal("did not exercise oversized-cluster fallback")
		}
		checkRenderedSections044(t, persisted, sections)
	}
	for _, limit := range []int{0, -1} {
		if SplitRenderedText("body", limit) != nil {
			t.Fatal("nonpositive section budget must remain empty")
		}
	}
}

func TestRenderedSections044DoesNotChangeDurable4000Boundaries(t *testing.T) {
	source := strings.Repeat("x", 3999) + "&<a\u0301👩‍💻"
	persisted := RenderText(source)
	if len(persisted) != 2 || persisted[0].Text != strings.Repeat("x", 3999) || persisted[1].Text != "&amp;&lt;a\u0301👩‍💻" {
		t.Fatalf("transport refinement changed durable serialization: %#v", persisted)
	}
	// Existing rows may already have a split grapheme. Do not repair or move
	// bytes across separate durable messages when segmenting either row.
	for _, p := range RenderText(strings.Repeat("x", 3999) + "👩‍💻tail") {
		checkRenderedSections044(t, p.Text, SplitRenderedText(p.Text, 3000))
	}
}

func checkRenderedSections044(t *testing.T, persisted string, sections []ReplyPart) {
	t.Helper()
	if len(sections) == 0 {
		t.Fatal("lost nonempty persisted text")
	}
	var joined strings.Builder
	for _, s := range sections {
		if s.Format != ReplyPlain || s.Text == "" || !utf8.ValidString(s.Text) || utf8.RuneCountInString(s.Text) > 3000 {
			t.Fatalf("invalid section: %#v", s)
		}
		if strings.HasSuffix(s.Text, "&") || strings.HasSuffix(s.Text, "&am") || strings.HasSuffix(s.Text, "&lt") {
			t.Fatal("wire boundary split an escape unit")
		}
		joined.WriteString(s.Text)
	}
	if joined.String() != persisted {
		t.Fatal("wire sections changed persisted escape layer/source")
	}
}
