package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"reflect"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestDelivery044DefiniteMarkdownRejectionPreservesCompleteSource(t *testing.T) {
	for _, code := range []string{"invalid_blocks", "invalid_blocks_format", "msg_too_long", "msg_blocks_too_long"} {
		for _, attempt := range []int{1, MaxDeliveryAttempts} {
			t.Run(fmt.Sprintf("%s/attempt%d", code, attempt), func(t *testing.T) {
				s := &delivery040Store{d: delivery040Message()}
				s.d.Attempts = attempt
				s.d.Text = "### Full source\n" + strings.Repeat("ą🙂<&> &amp; literal **bold**.\n\n", 300)
				original := s.d
				calls := 0
				w := DeliveryWorker{Store: s, Sender: delivery040Sender(func(_ context.Context, d SlackOutgoingMessage) (string, error) {
					calls++
					if d != original {
						t.Fatal("initial request changed before Slack rejected it")
					}
					return "", &SendError{Kind: SendRejected, Code: code, Diagnostics: &DeliveryDiagnostics{Summary: code, Messages: []string{"original API diagnostic"}}}
				})}
				zero := 0 // Exercise the still-supported direct-to-text configuration.
				w.MaxMarkdownSplitDepth = &zero
				worked, err := w.Step(context.Background())
				var issue *DeliveryIssue
				if !worked || !errors.As(err, &issue) || issue.State != "skipped" || calls != 1 || s.d != original {
					t.Fatalf("fallback performed extra sends, changed source or claimed abandonment: calls=%d issue=%+v err=%v", calls, issue, err)
				}
				r := s.result
				if r == nil || r.Outcome != DeliveryOutcomeRejected || r.Code != code || r.Replacement == nil || r.Replacement.Mode != ReplacementPlainFallback {
					t.Fatalf("missing typed durable recovery: %+v", r)
				}
				parts := r.Replacement.Parts
				if len(parts) < 2 || !reflect.DeepEqual(parts, RenderText(original.Text)) {
					t.Fatal("fallback did not preserve the native complete multipart text representation")
				}
				var text strings.Builder
				for _, part := range parts {
					if part.Format != ReplyPlain || !utf8.ValidString(part.Text) || utf8.RuneCountInString(part.Text) > MaxReplyCharacters {
						t.Fatal("invalid plain fallback part")
					}
					text.WriteString(part.Text)
				}
				if html.UnescapeString(text.String()) != original.Text {
					t.Fatal("fallback omitted source or escaped it twice")
				}
				if r.Diagnostics == nil || r.Diagnostics.Shortening != nil || r.Diagnostics.Recovery == nil || r.Diagnostics.Recovery.SourceOutgoingMessageID != original.ID || r.Diagnostics.Recovery.ReplacementParts != len(parts) || r.Diagnostics.Messages[0] != "original API diagnostic" {
					t.Fatal("lossless recovery was mislabeled as shortening or lost native facts")
				}
			})
		}
	}
}

func TestDelivery044NeverChangesFormatWithoutDefiniteMarkdownResponseRejection(t *testing.T) {
	for _, tc := range []struct {
		name   string
		format ReplyFormat
		kind   string
		err    *SendError
	}{
		{"unknown", ReplyMarkdown, DeliveryResponse, &SendError{Kind: SendUnknown, Code: "invalid_blocks"}},
		{"rate_limit", ReplyMarkdown, DeliveryResponse, &SendError{Kind: SendRateLimited, Code: "invalid_blocks"}},
		{"credentials", ReplyMarkdown, DeliveryResponse, &SendError{Kind: SendCredentials, Code: "invalid_blocks"}},
		{"local_validation", ReplyMarkdown, DeliveryResponse, &SendError{Kind: SendRejected, Code: "invalid_blocks", NotSent: true}},
		{"unrelated_code", ReplyMarkdown, DeliveryResponse, &SendError{Kind: SendRejected, Code: "invalid_arguments"}},
		{"permission", ReplyMarkdown, DeliveryResponse, &SendError{Kind: SendRejected, Code: "missing_scope"}},
		{"plain_does_not_recurse", ReplyPlain, DeliveryResponse, &SendError{Kind: SendRejected, Code: "invalid_blocks"}},
		{"notice_does_not_recurse", ReplyMarkdown, DeliveryFailureNotice, &SendError{Kind: SendRejected, Code: "invalid_blocks"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &delivery040Store{d: delivery040Message()}
			s.d.Format, s.d.Kind = tc.format, tc.kind
			w := DeliveryWorker{Store: s, Sender: delivery040Sender(func(context.Context, SlackOutgoingMessage) (string, error) { return "", tc.err })}
			_, _ = w.Step(context.Background())
			if s.result == nil || s.result.Replacement != nil || s.result.Diagnostics.Recovery != nil {
				t.Fatalf("unconfirmed/unrelated outcome entered format recovery: %+v", s.result)
			}
		})
	}
}

func TestDelivery044RecoveryDiagnosticsAreDetachedAndNotShortening(t *testing.T) {
	original := &DeliveryDiagnostics{Recovery: &DeliveryRecoveryDiagnostics{Mode: string(ReplacementPlainFallback), SourceOutgoingMessageID: 44, ReplacementParts: 3, FirstPartIndex: 2, LastPartIndex: 4}}
	safe := SafeDeliveryDiagnostics(original)
	safe.Recovery.FirstPartIndex = 100
	if original.Recovery.FirstPartIndex != 2 {
		t.Fatal("sanitizer retained caller-owned recovery pointer")
	}
	r := DeliveryResult{Outcome: DeliveryOutcomeRejected, Replacement: &DeliveryReplacement{Mode: ReplacementPlainFallback, Parts: []ReplyPart{{Text: "full", Format: ReplyPlain}}}, Diagnostics: original}
	d := DeliveryResultDiagnostics(r)
	if d.Shortening != nil || strings.Contains(strings.ToLower(d.Summary), "shorten") || !strings.Contains(d.Summary, "plain text") {
		t.Fatal("recovery falsely claims content was shortened")
	}
	var decoded DeliveryDiagnostics
	if err := json.Unmarshal([]byte(DeliveryDiagnosticsJSON(*d)), &decoded); err != nil || !reflect.DeepEqual(decoded.Recovery, original.Recovery) {
		t.Fatal("selected recovery facts did not survive durable JSON")
	}
}
