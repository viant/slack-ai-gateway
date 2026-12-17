package gateway

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestDelivery046DepthBudgetIsIndependentOfPublicationAttempts(t *testing.T) {
	for _, limit := range []int{0, 1, 3, 5, 10} {
		for _, depth := range []int{0, limit, limit + 1} {
			for _, attempt := range []int{1, MaxDeliveryAttempts} {
				s := &delivery040Store{d: delivery040Message()}
				s.d.ParentOutgoingMessageID = 17
				s.d.MarkdownSplitDepth, s.d.Attempts = depth, attempt
				s.d.Text = "### First\n\n" + strings.Repeat("First complete paragraph. ", 40) + "\n\n### Second\n\n" + strings.Repeat("Second complete paragraph. ", 40)
				w := DeliveryWorker{Store: s, MaxMarkdownSplitDepth: &limit, Sender: delivery040Sender(func(context.Context, SlackOutgoingMessage) (string, error) {
					return "", &SendError{Kind: SendRejected, Code: "msg_blocks_too_long"}
				})}
				worked, err := w.Step(context.Background())
				var issue *DeliveryIssue
				if !worked || !errors.As(err, &issue) || issue.State != "skipped" {
					t.Fatalf("limit=%d depth=%d attempt=%d: %v", limit, depth, attempt, err)
				}
				r := s.result
				if r == nil || !r.Replacement.Expands() || r.Replacement.MaxSplitDepth != limit {
					t.Fatal("missing bounded replacement")
				}
				expected := ReplacementPlainFallback
				if depth < limit {
					expected = ReplacementMarkdownSplit
					if len(r.Replacement.Parts) != 2 {
						t.Fatal("emergency Markdown replacement is not binary")
					}
				} else if r.Replacement.Reason != "split_depth_exhausted" {
					t.Fatal("missing depth exhaustion reason")
				}
				if r.Replacement.Mode != expected {
					t.Fatalf("limit=%d depth=%d attempt=%d: mode=%s", limit, depth, attempt, r.Replacement.Mode)
				}
				d := r.Diagnostics.Recovery
				if d == nil || d.SplitDepth != depth || d.ParentOutgoingMessageID != 17 || d.MaxSplitDepth != limit {
					t.Fatalf("missing actual lineage/configuration: %+v", d)
				}
			}
		}
	}
}

func TestDelivery046DefaultAndUnsplittableFallback(t *testing.T) {
	w := DeliveryWorker{}
	d := delivery040Message()
	d.Text = "First paragraph.\n\nSecond paragraph."
	if r := w.markdownRecovery(d); r.Mode != ReplacementMarkdownSplit || r.MaxSplitDepth != 3 {
		t.Fatalf("missing default Markdown recovery: %+v", r)
	}
	d.Text = "[View full response](https://example.test/conversation/existing)"
	r := w.markdownRecovery(d)
	if r.Mode != ReplacementPlainFallback || r.Reason != "no_safe_markdown_split" || len(r.Parts) != 1 {
		t.Fatalf("atomic link was damaged or divided: %+v", r)
	}
	d.Text = "First paragraph.\n\nSecond paragraph."
	d.MarkdownSplitDepth = DefaultMarkdownMaxSplitDepth
	if r := w.markdownRecovery(d); r.Mode != ReplacementPlainFallback || r.Reason != "split_depth_exhausted" {
		t.Fatalf("restart depth was not respected: %+v", r)
	}
}
