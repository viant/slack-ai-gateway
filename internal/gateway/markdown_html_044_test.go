package gateway

import (
	"html"
	"strings"
	"testing"
)

func TestMarkdown044HTMLClosuresRemainWithTheirLiteralBlock(t *testing.T) {
	for _, block := range []string{"<script>\nwindow.fixture = '<&>';\n</script>\n\n", "<!-- fixture comment\nretained literal content\n-->\n\n"} {
		source := block + "# After\n\nVisible paragraph.\n"
		parts := RenderMarkdown(source)
		if len(parts) != 2 || parts[0].Format != ReplyPlain || parts[1].Format != ReplyMarkdown {
			t.Fatalf("unsupported HTML and following heading should retain their own formats: %+v", parts)
		}
		if got := html.UnescapeString(parts[0].Text); got != block {
			t.Fatalf("literal HTML lost its native closing source line: got %q, want %q", got, block)
		}
		if !strings.HasPrefix(parts[1].Text, "# After\n") {
			t.Fatal("closing HTML leaked into the following Markdown interval")
		}
		markdown044RoundTrip(t, source, parts)
	}
}
