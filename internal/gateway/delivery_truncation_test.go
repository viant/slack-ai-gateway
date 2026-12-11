package gateway

import (
	"html"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestDeliveryShorteningPreservesFormatBudgetAndCompleteFooter(t *testing.T) {
	for _, tc := range []struct {
		name string
		part ReplyPart
	}{
		{"markdown", RenderMarkdown(strings.Repeat("ą🙂 paragraph **bold**.\n\n", 700))[0]},
		{"plain_entities", RenderText(strings.Repeat("ą🙂<&> &amp; literal\n", 700))[0]},
		{"backtick_fence", ReplyPart{Text: "```go\n" + strings.Repeat("fmt.Println(\"ą🙂\")\n", 500) + "```", Format: ReplyMarkdown}},
		{"tilde_fence", ReplyPart{Text: "~~~~python\n" + strings.Repeat("print('ą🙂')\n", 700) + "~~~~", Format: ReplyMarkdown}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := SlackOutgoingMessage{Text: tc.part.Text, Format: tc.part.Format, Kind: DeliveryResponse}
			part, ok := ShortenDelivery(d, "https://example.test/prefix/conversation/c?one=1&two=2", "Support & <Ops>")
			if !ok || part.Format != d.Format || !utf8.ValidString(part.Text) || utf8.RuneCountInString(part.Text) > utf8.RuneCountInString(d.Text)/2 {
				t.Fatalf("invalid shortened payload: ok=%v part=%+v", ok, part)
			}
			footer := shortenedFooter(d.Format, "https://example.test/prefix/conversation/c?one=1&two=2", "Support & <Ops>")
			if !strings.HasSuffix(part.Text, footer) || strings.Count(part.Text, shortenedHeading) != 1 {
				t.Fatal("complete footer was lost, truncated or duplicated")
			}
			prefix := strings.TrimSuffix(part.Text, footer)
			if d.Format == ReplyMarkdown {
				if advanceFenceWithLimit(prefix, codeFence{}, true, 0).marker != "" {
					t.Fatal("footer remained inside a code fence")
				}
			} else if !strings.HasPrefix(html.UnescapeString(d.Text), html.UnescapeString(prefix)) || strings.HasSuffix(prefix, "&") || strings.HasSuffix(prefix, "&am") || strings.HasSuffix(prefix, "&lt") {
				t.Fatal("plain prefix was escaped twice or split an entity")
			}
		})
	}
}

func TestDeliveryShorteningUsesDurableKindAndReplacesFooterAfterConfigurationChange(t *testing.T) {
	for _, format := range []ReplyFormat{ReplyPlain, ReplyMarkdown} {
		body := strings.Repeat("original ą🙂 body\n", 500)
		if format == ReplyPlain {
			body = RenderText(body)[0].Text
		}
		d := SlackOutgoingMessage{Text: body, Format: format, Kind: DeliveryResponse}
		first, ok := ShortenDelivery(d, "https://old.example/conversation/c", "Old application")
		if !ok {
			t.Fatal("first shortening failed")
		}
		d.Text, d.Kind = first.Text, DeliveryResponseTruncated
		second, ok := ShortenDelivery(d, "https://new.example/conversation/c", "New application")
		if !ok || strings.Contains(second.Text, "old.example") || strings.Contains(second.Text, "Old application") || strings.Count(second.Text, shortenedHeading) != 1 || !strings.HasSuffix(second.Text, shortenedFooter(format, "https://new.example/conversation/c", "New application")) {
			t.Fatalf("persisted footer was duplicated or tied to old configuration: %+v", second)
		}
		if utf8.RuneCountInString(second.Text) > utf8.RuneCountInString(first.Text)/2 {
			t.Fatal("second shortening did not reduce the entire previous payload budget")
		}
		d.Text = body
		if _, ok := ShortenDelivery(d, "", ""); ok {
			t.Fatal("truncated kind with missing serialization was guessed from text")
		}
	}
}

func TestDeliveryShorteningHandlesSmallBudgetsAndOversizedFences(t *testing.T) {
	for _, text := range []string{"x", strings.Repeat("~", 6000) + "\nbody\n", "```" + strings.Repeat("x", 13000) + "\nbody\n", strings.Repeat("`", 13000) + "\nbody\n"} {
		d := SlackOutgoingMessage{Text: text, Format: ReplyMarkdown, Kind: DeliveryResponse}
		part, ok := ShortenDelivery(d, "", "")
		if !ok {
			continue // An unsafe or meaningless smaller version uses the final notice.
		}
		footer := shortenedFooter(ReplyMarkdown, "", "")
		prefix := strings.TrimSuffix(part.Text, footer)
		if utf8.RuneCountInString(part.Text) > utf8.RuneCountInString(text)/2 || !strings.HasSuffix(part.Text, footer) || advanceFenceWithLimit(prefix, codeFence{}, true, 0).marker != "" || !strings.Contains(prefix, "body") {
			t.Fatal("oversized framing escaped the budget or enclosed the footer")
		}
	}
	if _, ok := ShortenDelivery(SlackOutgoingMessage{Text: strings.Repeat("body ", 100), Format: ReplyPlain, Kind: DeliveryFailureNotice}, "", ""); ok {
		t.Fatal("a failure notice was shortened as a response")
	}
}

func TestDeliveryFailureNoticeUsesExistingNamedOrNeutralLinkWithoutRecursion(t *testing.T) {
	for _, name := range []string{"", "Support & <Ops>"} {
		d := SlackOutgoingMessage{Kind: DeliveryResponse}
		part := DeliveryFailureNoticePart(d, "https://example.test/conversation/c", name)
		if part == nil || part.Format != ReplyMarkdown || part.Text != responseLink(ReplyMarkdown, "https://example.test/conversation/c", name) {
			t.Fatal("linked failure notice should contain only the existing response link, without repeating the terminal status")
		}
		for _, url := range []string{"", " \t\n", "https://example.test/" + strings.Repeat("a", MaxMarkdownCharacters)} {
			withoutLink := DeliveryFailureNoticePart(d, url, name)
			if withoutLink == nil || withoutLink.Format != ReplyMarkdown || withoutLink.Text != "The full response could not be confirmed as delivered to Slack." {
				t.Fatal("failure notice without a usable link lost its warning")
			}
		}
	}
	if DeliveryFailureNoticePart(SlackOutgoingMessage{Kind: DeliveryFailureNotice}, "https://example.test", "") != nil {
		t.Fatal("failure notice recursively generated another notice")
	}
}
