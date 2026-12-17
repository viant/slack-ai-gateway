package datly_test

import (
	"context"
	"encoding/json"
	"fmt"
	"html"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func split046Result(t *testing.T, source *gateway.SlackOutgoingMessage, limit int) gateway.DeliveryResult {
	t.Helper()
	r := delivery040Result(gateway.DeliveryOutcomeRejected)
	r.Code, r.Category = "msg_blocks_too_long", "slack_api_error"
	if source.MarkdownSplitDepth < limit {
		parts, ok := gateway.SplitMarkdown(source.Text)
		if !ok {
			t.Fatal("fixture could not split at the intended depth")
		}
		r.Replacement = &gateway.DeliveryReplacement{Mode: gateway.ReplacementMarkdownSplit, Parts: parts, MaxSplitDepth: limit}
	} else {
		r.Replacement = &gateway.DeliveryReplacement{Mode: gateway.ReplacementPlainFallback, Parts: gateway.RenderText(source.Text), MaxSplitDepth: limit, Reason: "split_depth_exhausted"}
	}
	return r
}

func TestDeliverySplit046DepthLineageOrderAndRecovery(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		for _, limit := range []int{0, 1, 3, 5, 10} {
			t.Run(fmt.Sprintf("%s/depth%d", driver, limit), func(t *testing.T) {
				ctx := context.Background()
				var source strings.Builder
				// Short unique paragraphs make the rightmost branch splittable at
				// depth ten while the complete source stays below 12000 runes.
				for i := 0; i < 1<<(limit+1); i++ {
					source.WriteRune(rune(0x3400 + i))
					source.WriteString("\n\n")
				}
				body := source.String()
				f := delivery040New(t, driver, gateway.ReplyPart{Text: "published link", Format: gateway.ReplyMarkdown}, gateway.ReplyPart{Text: body, Format: gateway.ReplyMarkdown}, gateway.ReplyPart{Text: "original tail", Format: gateway.ReplyMarkdown})
				ack := delivery040Result(gateway.DeliveryOutcomeDelivered)
				ack.SlackTS = "460.000001"
				prefix := delivery040Claim(t, f.store)
				storetest.Must(t, f.store.FinishDelivery(ctx, *prefix, ack))
				current := delivery040Claim(t, f.store)
				var emitted strings.Builder
				var parent int64
				for depth := 0; depth <= limit; depth++ {
					if current.MarkdownSplitDepth != depth || current.ParentOutgoingMessageID != parent || current.Format != gateway.ReplyMarkdown {
						t.Fatalf("incorrect durable lineage at depth %d: %+v", depth, current)
					}
					if depth == 1 {
						// A process stop after claiming this child must retry its
						// exact row, including its depth, rather than start a new tree.
						storetest.Must(t, f.root.Recover(ctx))
						delivery040Due(t, f.db, current.ID)
						retried := delivery040Claim(t, f.root.Scope(f.integration))
						if retried.ID != current.ID || retried.MarkdownSplitDepth != depth || retried.ParentOutgoingMessageID != parent || retried.Attempts != 2 {
							t.Fatalf("recovery reset depth/identity: %+v", retried)
						}
						current = retried
					}
					result := split046Result(t, current, limit)
					storetest.Must(t, f.store.FinishDelivery(ctx, *current, result))
					before := delivery040OutgoingRows(t, f.db, f.job.ID)
					storetest.Must(t, f.store.FinishDelivery(ctx, *current, result))
					if !reflect.DeepEqual(before, delivery040OutgoingRows(t, f.db, f.job.ID)) {
						t.Fatal("duplicate acknowledgement created or moved children")
					}
					history := delivery040Attempts(t, f.db, current.ID)
					var diagnostic gateway.DeliveryDiagnostics
					storetest.Must(t, json.Unmarshal([]byte(history[len(history)-1].Details.String), &diagnostic))
					var decision string
					storetest.Must(t, f.db.QueryRow("SELECT decision FROM slack_delivery_attempt WHERE outgoing_message_id=? AND attempt_number=?", current.ID, current.Attempts).Scan(&decision))
					if decision != string(result.Replacement.Mode) || diagnostic.Recovery == nil || diagnostic.Recovery.SplitDepth != depth || diagnostic.Recovery.MaxSplitDepth != limit || diagnostic.Recovery.ParentOutgoingMessageID != parent {
						t.Fatalf("missing recovery decision/depth: %s %+v", decision, diagnostic.Recovery)
					}
					if depth == limit {
						for _, part := range result.Replacement.Parts {
							plain := delivery040Claim(t, f.store)
							if plain.ParentOutgoingMessageID != current.ID || plain.MarkdownSplitDepth != depth || plain.Format != gateway.ReplyPlain || plain.Text != part.Text {
								t.Fatalf("plain fallback lost lineage/order: %+v", plain)
							}
							emitted.WriteString(html.UnescapeString(plain.Text))
							ack.SlackTS = fmt.Sprintf("460.%06d", plain.ID)
							storetest.Must(t, f.store.FinishDelivery(ctx, *plain, ack))
						}
						break
					}
					left := delivery040Claim(t, f.store)
					if left.ParentOutgoingMessageID != current.ID || left.MarkdownSplitDepth != depth+1 || left.Text != result.Replacement.Parts[0].Text || left.Attempts != 1 {
						t.Fatalf("left child has wrong source/depth: %+v", left)
					}
					emitted.WriteString(left.Text)
					ack.SlackTS = fmt.Sprintf("460.%06d", left.ID)
					storetest.Must(t, f.store.FinishDelivery(ctx, *left, ack))
					storetest.Must(t, f.root.Recover(ctx))
					parent = current.ID
					current = delivery040Claim(t, f.store)
					if current.Text != result.Replacement.Parts[1].Text || current.Attempts != 1 {
						t.Fatalf("right child overtaken/regenerated: %+v", current)
					}
				}
				if emitted.String() != body {
					t.Fatal("successive transformations lost or duplicated source")
				}
				tail := delivery040Claim(t, f.store)
				if tail.Text != "original tail" || tail.ParentOutgoingMessageID != 0 || tail.MarkdownSplitDepth != 0 {
					t.Fatalf("original tail overtook or became a child: %+v", tail)
				}
				ack.SlackTS = "460.999999"
				storetest.Must(t, f.store.FinishDelivery(ctx, *tail, ack))
				if status := closure024Job(t, f.root, f.job.ID); status.Phase != "completed" {
					t.Fatalf("replaced ancestors left progress pending: %+v", status)
				}
				delivery040AssertResultKept(t, f)
			})
		}
	}
}

func TestDeliverySplit046RollsBackChildrenLineageAndReceipt(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		for _, stage := range []string{"insert", "history", "position"} {
			t.Run(driver+"/"+stage, func(t *testing.T) {
				f := delivery040New(t, driver, gateway.ReplyPart{Text: "First complete section.\n\nSecond complete section.", Format: gateway.ReplyMarkdown}, gateway.ReplyPart{Text: "original tail", Format: gateway.ReplyMarkdown})
				current := delivery040Claim(t, f.store)
				before := delivery040OutgoingRows(t, f.db, f.job.ID)
				attempts := delivery040Attempts(t, f.db, current.ID)
				table, event, condition := "slack_outgoing_message", "INSERT", "NEW.parent_outgoing_message_id IS NOT NULL"
				if stage == "history" {
					table, event, condition = "slack_delivery_attempt", "UPDATE", "NEW.finished_at IS NOT NULL"
				} else if stage == "position" {
					event, condition = "UPDATE", "NEW.slack_message_index<OLD.slack_message_index"
				}
				delivery040Trigger(t, driver, f.db, "split046_rollback", table, event, condition)
				r := split046Result(t, current, 3)
				if err := f.store.FinishDelivery(context.Background(), *current, r); err == nil {
					t.Fatal("injected failure committed")
				}
				if !reflect.DeepEqual(before, delivery040OutgoingRows(t, f.db, f.job.ID)) || !reflect.DeepEqual(attempts, delivery040Attempts(t, f.db, current.ID)) {
					t.Fatal("failed split partially committed")
				}
				_, err := f.db.Exec("DROP TRIGGER split046_rollback")
				storetest.Must(t, err)
				r.FinishedAt = time.Now().UTC()
				storetest.Must(t, f.store.FinishDelivery(context.Background(), *current, r))
			})
		}
	}
}
