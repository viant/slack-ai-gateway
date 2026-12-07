package gateway

import "testing"

func TestQualifyGeneratedFileLinks(t *testing.T) {
	const destination = "/v1/api/generated-files/opaque-file-id/download"
	for _, test := range []struct {
		name    string
		text    string
		baseURL string
		want    string
	}{
		{
			name:    "localhost",
			text:    "[Download CSV](" + destination + ")",
			baseURL: "http://localhost:8080",
			want:    "[Download CSV](http://localhost:8080" + destination + ")",
		},
		{
			name:    "https base preserves path prefix",
			text:    "[Download CSV](" + destination + ")",
			baseURL: "https://gateway.example.test/agently",
			want:    "[Download CSV](https://gateway.example.test/agently" + destination + ")",
		},
		{
			name:    "trailing slashes",
			text:    "[Download CSV](" + destination + ")",
			baseURL: "https://gateway.example.test/agently///",
			want:    "[Download CSV](https://gateway.example.test/agently" + destination + ")",
		},
		{
			name:    "opaque raw identifier query and fragment",
			text:    "[Download](/v1/api/generated-files/a%2Fb%20c%25/download?name=Q%202.csv&mode=raw#row%2Fone)",
			baseURL: "https://gateway.example.test",
			want:    "[Download](https://gateway.example.test/v1/api/generated-files/a%2Fb%20c%25/download?name=Q%202.csv&mode=raw#row%2Fone)",
		},
		{
			name:    "unicode label",
			text:    "[Pobierz zażółć 日本語 📥](" + destination + ")",
			baseURL: "https://gateway.example.test",
			want:    "[Pobierz zażółć 日本語 📥](https://gateway.example.test" + destination + ")",
		},
		{
			name:    "prose label and colon before download",
			text:    "Formats [CSV]: [Download](" + destination + ")",
			baseURL: "https://gateway.example.test",
			want:    "Formats [CSV]: [Download](https://gateway.example.test" + destination + ")",
		},
		{
			name:    "inline code in label",
			text:    "[Download `CSV`](" + destination + ")",
			baseURL: "https://gateway.example.test",
			want:    "[Download `CSV`](https://gateway.example.test" + destination + ")",
		},
		{
			name:    "escaped brackets in label",
			text:    `[Download \[final\]](` + destination + ")",
			baseURL: "https://gateway.example.test",
			want:    `[Download \[final\]](https://gateway.example.test` + destination + ")",
		},
		{
			name:    "nested brackets in label",
			text:    "[Download [final]](" + destination + ")",
			baseURL: "https://gateway.example.test",
			want:    "[Download [final]](https://gateway.example.test" + destination + ")",
		},
		{
			name:    "angle destination and title",
			text:    "[Download](<" + destination + `> "Download CSV")`,
			baseURL: "https://gateway.example.test",
			want:    "[Download](<https://gateway.example.test" + destination + `> "Download CSV")`,
		},
		{
			name:    "angle destination preserves literal parentheses",
			text:    "[Download](</v1/api/generated-files/id(1)/download?name=report(2).csv#cell(3)>)",
			baseURL: "https://gateway.example.test",
			want:    "[Download](<https://gateway.example.test/v1/api/generated-files/id(1)/download?name=report(2).csv#cell(3)>)",
		},
		{
			name:    "plain destination and title",
			text:    "[Download](" + destination + ` "Download CSV")`,
			baseURL: "https://gateway.example.test",
			want:    "[Download](https://gateway.example.test" + destination + ` "Download CSV")`,
		},
		{
			name:    "multiple links retain prose and formatting",
			text:    "# Exports\n\n**Ready:** [one](" + destination + "), then [two](/v1/api/generated-files/second/download).\n",
			baseURL: "https://gateway.example.test",
			want:    "# Exports\n\n**Ready:** [one](https://gateway.example.test" + destination + "), then [two](https://gateway.example.test/v1/api/generated-files/second/download).\n",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			got := qualifyGeneratedFileLinks(test.text, test.baseURL)
			if got != test.want {
				t.Fatalf("qualified text:\n got: %q\nwant: %q", got, test.want)
			}
			if again := qualifyGeneratedFileLinks(got, test.baseURL); again != got {
				t.Fatalf("qualification is not idempotent:\nfirst: %q\nagain: %q", got, again)
			}
		})
	}
}

func TestQualifyGeneratedFileLinksLeavesOtherTextUnchanged(t *testing.T) {
	const destination = "/v1/api/generated-files/opaque-file-id/download"
	for _, test := range []struct {
		name string
		text string
	}{
		{"absolute external link", "[Download](https://files.example.test" + destination + ")"},
		{"already absolute link", "[Download](https://gateway.example.test" + destination + ")"},
		{"protocol relative link", "[Download](//files.example.test" + destination + ")"},
		{"other scheme", "[Download](custom:" + destination + ")"},
		{"relative path", "[Download](v1/api/generated-files/id/download)"},
		{"dot relative path", "[Download](./v1/api/generated-files/id/download)"},
		{"other API route", "[Download](/v1/api/files/id/download)"},
		{"missing identifier", "[Download](/v1/api/generated-files//download)"},
		{"multiple identifier segments", "[Download](/v1/api/generated-files/one/two/download)"},
		{"different route case", "[Download](/v1/api/Generated-files/id/download)"},
		{"trailing path slash", "[Download](" + destination + "/)"},
		{"trailing path segment", "[Download](" + destination + "/extra)"},
		{"different suffix", "[Download](" + destination + ".csv)"},
		{"download only in query", "[Download](/v1/api/generated-files/id?next=/download)"},
		{"bare path", "Download at " + destination + " when ready."},
		{"angle autolink", "<" + destination + ">"},
		{"reference link", "[Download][export]\n\n[export]: " + destination},
		{"absolute link title containing link example", `[Help](https://docs.example.test "[Download](` + destination + `)")`},
		{"reference definition title containing link example", "[Help][docs]\n\n[docs]: https://docs.example.test \"[Download](" + destination + ")\""},
		{"image", "![Download](" + destination + ")"},
		{"image with inline code in label", "![Download `CSV`](" + destination + ")"},
		{"escaped link example", `\[Download](` + destination + ")"},
		{"incomplete link", "[Download](" + destination},
		{"blank paragraph in label", "[Download\n\n](" + destination + ")"},
		{"blank paragraph in destination", "[Download](\n \t\n" + destination + ")"},
		{"unclosed label separated by fence", "[Download\n```text\nexample\n```\n](" + destination + ")"},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := qualifyGeneratedFileLinks(test.text, "https://gateway.example.test"); got != test.text {
				t.Fatalf("unrelated text changed:\n got: %q\nwant: %q", got, test.text)
			}
		})
	}

	t.Run("empty base", func(t *testing.T) {
		text := "[Download](" + destination + ")"
		if got := qualifyGeneratedFileLinks(text, ""); got != text {
			t.Fatalf("empty base changed text:\n got: %q\nwant: %q", got, text)
		}
	})
}

func TestQualifyGeneratedFileLinksPreservesCode(t *testing.T) {
	const link = "[Download](/v1/api/generated-files/id/download)"
	const qualifiedLink = "[Download](https://gateway.example.test/v1/api/generated-files/id/download)"
	for _, test := range []struct {
		name string
		code string
	}{
		{"inline code", "`" + link + "`"},
		{"multiline inline code", "`example\n" + link + "\nend`"},
		{"double backtick inline code", "``example ` " + link + "``"},
		{"backtick fence", "```markdown\n" + link + "\n```"},
		{"tilde fence", "~~~markdown\n" + link + "\n~~~"},
		{"four space indented code", "    " + link},
		{"tab indented code", "\t" + link},
	} {
		t.Run(test.name, func(t *testing.T) {
			text := test.code + "\n\n" + link
			want := test.code + "\n\n" + qualifiedLink
			if got := qualifyGeneratedFileLinks(text, "https://gateway.example.test"); got != want {
				t.Fatalf("code or following link changed incorrectly:\n got: %q\nwant: %q", got, want)
			}
		})
	}
}
