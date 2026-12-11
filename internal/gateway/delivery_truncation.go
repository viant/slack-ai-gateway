package gateway

import (
	"html"
	"strings"
	"unicode/utf8"

	slackpresentation "github.com/viant/agently-core/sdk/slack"
)

const shortenedSeparator = "\n\n────────────────────\n"
const shortenedHeading = "⚠️ RESPONSE SHORTENED"

func responseLink(format ReplyFormat, conversationURL, displayName string) string {
	conversationURL = strings.TrimSpace(conversationURL)
	if conversationURL == "" {
		return ""
	}
	if format == ReplyMarkdown {
		presented, _ := slackpresentation.PresentResponse(slackpresentation.ResponseInput{ConversationURL: conversationURL, DisplayName: displayName})
		return presented.Text
	}
	label := "Open the full response"
	if name := strings.TrimSpace(displayName); name != "" {
		label += " in " + name
	}
	return label + ": " + conversationURL
}

func shortenedFooter(format ReplyFormat, conversationURL, displayName string) string {
	heading := shortenedHeading
	if format == ReplyMarkdown {
		heading = "**" + heading + "**"
	}
	text := shortenedSeparator + heading + "\nThis response was shortened to fit Slack."
	if link := responseLink(format, conversationURL, displayName); link != "" {
		text += "\n" + link
	}
	if format == ReplyPlain {
		parts := RenderText(text)
		var escaped strings.Builder
		for _, part := range parts {
			escaped.WriteString(part.Text)
		}
		return escaped.String()
	}
	return text
}

// ShortenDelivery keeps the format and a prefix of one rejected persisted part.
// The complete new footer and any closing fence share half the prior payload's
// character budget. Only the durable kind permits decoding our previous footer.
func ShortenDelivery(d SlackOutgoingMessage, conversationURL, displayName string) (*ReplyPart, bool) {
	if !ResponseDelivery(d.Kind) || (d.Format != ReplyMarkdown && d.Format != ReplyPlain) {
		return nil, false
	}
	budget := utf8.RuneCountInString(d.Text) / 2
	body := d.Text
	if d.Kind == DeliveryResponseTruncated {
		heading := shortenedHeading
		if d.Format == ReplyMarkdown {
			heading = "**" + heading + "**"
		}
		// The kind identifies this serialization. The fixed prefix, independent
		// of names and URLs, locates its footer even after configuration changes.
		index := strings.LastIndex(body, shortenedSeparator+heading+"\n")
		if index < 0 {
			return nil, false
		}
		body = body[:index]
	}
	footer := shortenedFooter(d.Format, conversationURL, displayName)
	available := budget - utf8.RuneCountInString(footer)
	if available <= 0 || strings.TrimSpace(body) == "" {
		return nil, false
	}
	var prefix string
	if d.Format == ReplyPlain {
		// RenderText owns escaping. Decode exactly its persisted layer before
		// reusing the same indivisible rune/escape units at the smaller budget.
		parts := renderText(html.UnescapeString(body), available)
		if len(parts) == 0 {
			return nil, false
		}
		runes := []rune(parts[0].Text)
		prefix = string(runes[:markdownBoundary(runes, len(runes))])
	} else {
		var ok bool
		prefix, ok = shortenedMarkdownPrefix(body, available)
		if !ok {
			return nil, false
		}
	}
	if strings.TrimSpace(prefix) == "" {
		return nil, false
	}
	return &ReplyPart{Text: prefix + footer, Format: d.Format}, true
}

func shortenedMarkdownPrefix(text string, budget int) (string, bool) {
	runes := []rune(text)
	end := min(len(runes), budget)
	for end > 0 {
		if end < len(runes) {
			end = markdownBoundary(runes, end)
		}
		prefix := string(runes[:end])
		// Unlike multipart framing, a final prefix never needs to reopen a
		// fence. Recognize even oversized delimiters before placing the footer.
		fence := advanceFenceWithLimit(prefix, codeFence{}, true, 0)
		suffix := ""
		if fence.marker != "" {
			suffix = "\n" + fence.marker
		}
		overflow := end + utf8.RuneCountInString(suffix) - budget
		if overflow <= 0 {
			if !markdownPrefixHasContent(prefix) {
				return "", false
			}
			return prefix + suffix, true
		}
		end -= overflow
	}
	return "", false
}

func markdownPrefixHasContent(text string) bool {
	var fence codeFence
	for _, line := range strings.SplitAfter(text, "\n") {
		next := advanceFenceWithLimit(line, fence, true, 0)
		if next.marker == fence.marker && strings.TrimSpace(line) != "" {
			return true
		}
		fence = next
	}
	return false
}

// DeliveryFailureNoticePart uses the same browser-link presentation as responses.
// A usable link stands alone to avoid repeating the terminal status message.
// Notices never generate notices of their own and do not change the response.
func DeliveryFailureNoticePart(d SlackOutgoingMessage, conversationURL, displayName string) *ReplyPart {
	if !ResponseDelivery(d.Kind) {
		return nil
	}
	text := "The full response could not be confirmed as delivered to Slack."
	if link := responseLink(ReplyMarkdown, conversationURL, displayName); link != "" {
		if utf8.RuneCountInString(link) <= MaxMarkdownCharacters {
			text = link
		}
	}
	return &ReplyPart{Text: text, Format: ReplyMarkdown}
}
