package gateway

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestConversationTitle(t *testing.T) {
	for _, tc := range []struct{ name, query, want string }{
		{"empty", "", ""},
		{"whitespace", " \t\r\n\u00a0", ""},
		{"short", "Troubleshoot order 123", "Troubleshoot order 123"},
		{"multiline", "  Sprawdź\n\tzażółć\r\ngęślą\u00a0🙂  ", "Sprawdź zażółć gęślą 🙂"},
		{"boundary", strings.Repeat("ą", 200), strings.Repeat("ą", 200)},
		{"long", strings.Repeat("ą", 201), strings.Repeat("ą", 199) + "…"},
		{"emoji", strings.Repeat("🙂", 201), strings.Repeat("🙂", 199) + "…"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := conversationTitle(tc.query)
			if got != tc.want || !utf8.ValidString(got) || utf8.RuneCountInString(got) > 200 {
				t.Fatalf("title = %q, want %q", got, tc.want)
			}
		})
	}
}
