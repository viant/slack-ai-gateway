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

func fallback044Result(source *gateway.SlackOutgoingMessage, code string) gateway.DeliveryResult {
	r := delivery040Result(gateway.DeliveryOutcomeRejected)
	r.Code, r.Category = code, "slack_api_error"
	r.Replacement = &gateway.DeliveryReplacement{Mode: gateway.ReplacementPlainFallback, Parts: gateway.RenderText(source.Text)}
	return r
}

func TestDeliveryFallback044PreservesFullResponseOrderHistoryAndRestart(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			body := strings.Repeat("**full source** ą🙂 <&>\n", 480)
			f := delivery040New(t, driver, gateway.ReplyPart{Text: "published prefix", Format: gateway.ReplyMarkdown}, gateway.ReplyPart{Text: body, Format: gateway.ReplyMarkdown}, gateway.ReplyPart{Text: "unchanged original tail", Format: gateway.ReplyMarkdown})
			nextMessage := f.message
			nextMessage.EventID = "fallback044-followup"
			nextMessage.MessageTS = "400.000044"
			_, nextJob := delivery038Complete(t, f.root, f.integration, nextMessage, false, gateway.ReplyPart{Text: "next job answer", Format: gateway.ReplyMarkdown})
			before := delivery040OutgoingRows(t, f.db, f.job.ID)
			prefix := delivery040Claim(t, f.store)
			ack := delivery040Result(gateway.DeliveryOutcomeDelivered)
			ack.SlackTS = "440.000001"
			storetest.Must(t, f.store.FinishDelivery(ctx, *prefix, ack))
			source := delivery040Claim(t, f.store)
			result := fallback044Result(source, "invalid_blocks")
			storetest.Must(t, f.store.FinishDelivery(ctx, *source, result))
			storetest.Must(t, f.store.FinishDelivery(ctx, *source, result)) // repeated receipt must be idempotent
			rows := delivery040OutgoingRows(t, f.db, f.job.ID)
			n := len(result.Replacement.Parts)
			if n < 3 || len(rows) != len(before)+n || rows[0].ID != prefix.ID || rows[0].State != "delivered" || rows[0].SlackTS != ack.SlackTS {
				t.Fatalf("prefix/part expansion: %+v", rows)
			}
			if rows[1].ID != source.ID || rows[1].State != "skipped" || rows[1].Text.String != body || rows[1].Format != "markdown" || rows[1].Attempts != 1 {
				t.Fatalf("source or its attempts rewritten: %+v", rows[1])
			}
			tail := rows[len(rows)-1]
			if tail.ID != before[2].ID || tail.Text != before[2].Text || tail.State != "pending" || tail.Attempts != 0 || tail.Part != 2+n {
				t.Fatalf("tail changed: %+v", tail)
			}
			history := delivery040Attempts(t, f.db, source.ID)
			if len(history) != 1 || history[0].Outcome != "rejected" || history[0].Code != "invalid_blocks" {
				t.Fatalf("source history: %+v", history)
			}
			var details gateway.DeliveryDiagnostics
			storetest.Must(t, json.Unmarshal([]byte(history[0].Details.String), &details))
			if details.Shortening != nil || details.Recovery == nil || details.Recovery.SourceOutgoingMessageID != source.ID || details.Recovery.ReplacementParts != n || details.Recovery.FirstPartIndex != 2 || details.Recovery.LastPartIndex != 1+n {
				t.Fatalf("incorrect recovery diagnostic: %+v", details)
			}
			storetest.Must(t, f.root.Recover(ctx))
			var emitted strings.Builder
			for i, part := range result.Replacement.Parts {
				discovery := discoveryFor(t, f.root, f.integration, time.Now())
				if !discovery.Outbound.ProbeNow && (discovery.Outbound.NextAt.IsZero() || discovery.Outbound.NextAt.After(time.Now())) {
					t.Fatalf("scheduler missed replacement %d: %+v", i, discovery)
				}
				child := delivery040Claim(t, f.store)
				if child.JobID != f.job.ID || child.Format != gateway.ReplyPlain || child.Text != part.Text || child.Attempts != 1 || child.Part != 2+i {
					t.Fatalf("wrong ordered continuation %d: %+v", i, child)
				}
				if i == 1 {
					// Interrupted publication retries this exact persisted plain
					// child, without re-expanding the skipped Markdown source.
					storetest.Must(t, f.root.Recover(ctx))
					delivery040Due(t, f.db, child.ID)
					retried := delivery040Claim(t, f.store)
					if retried.ID != child.ID || retried.Text != child.Text || retried.Format != gateway.ReplyPlain || retried.Attempts != 2 {
						t.Fatalf("interrupted child regenerated its source: %+v", retried)
					}
					child = retried
				}
				emitted.WriteString(child.Text)
				ack.SlackTS = fmt.Sprintf("440.%06d", i+2)
				storetest.Must(t, f.store.FinishDelivery(ctx, *child, ack))
				storetest.Must(t, f.root.Recover(ctx)) // acknowledged children are not recreated or republished
			}
			if html.UnescapeString(emitted.String()) != body {
				t.Fatal("plain publication lost/doubled/escaped source content")
			}
			afterChildren := delivery040Claim(t, f.store)
			if afterChildren.ID != tail.ID || afterChildren.Text != tail.Text.String || afterChildren.Format != gateway.ReplyMarkdown {
				t.Fatalf("tail failed to follow replacement: %+v", afterChildren)
			}
			ack.SlackTS = "440.999990"
			storetest.Must(t, f.store.FinishDelivery(ctx, *afterChildren, ack))
			if status := closure024Job(t, f.root, f.job.ID); status.Phase != "completed" {
				t.Fatalf("full plain fallback did not complete status: %+v", status)
			}
			next := delivery040Claim(t, f.store)
			if next.JobID != nextJob.ID || next.Text != "next job answer" {
				t.Fatalf("next job overtook original response: %+v", next)
			}
			delivery040AssertResultKept(t, f)
		})
	}
}

func TestDeliveryFallback044IsAtomicAndDoesNotResetSourceBudget(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			for _, stage := range []string{"shift", "insert", "history", "position"} {
				t.Run(stage, func(t *testing.T) {
					ctx := context.Background()
					f := delivery040New(t, driver, gateway.ReplyPart{Text: strings.Repeat("body <&> ą🙂 ", 800), Format: gateway.ReplyMarkdown}, gateway.ReplyPart{Text: "tail one", Format: gateway.ReplyMarkdown}, gateway.ReplyPart{Text: "tail two", Format: gateway.ReplyMarkdown})
					// A definitive third rejection may still be replaced: each new plain row
					// has a finite independent budget and cannot transform again.
					_, err := f.db.Exec("UPDATE slack_outgoing_message SET slack_delivery_attempts=2 WHERE job_id=? AND slack_message_index=0", f.job.ID)
					storetest.Must(t, err)
					source := delivery040Claim(t, f.store)
					result := fallback044Result(source, "msg_blocks_too_long")
					before := delivery040OutgoingRows(t, f.db, f.job.ID)
					history := delivery040Attempts(t, f.db, source.ID)
					table, event, condition := "slack_outgoing_message", "UPDATE", "NEW.slack_message_index<>OLD.slack_message_index"
					if stage == "insert" {
						event = "INSERT"
						condition = "NEW.slack_message_format='plain'"
					}
					if stage == "history" {
						table = "slack_delivery_attempt"
						condition = "NEW.finished_at IS NOT NULL"
					}
					if stage == "position" {
						condition = "NEW.slack_message_index<OLD.slack_message_index"
					}
					name := "reject_fallback044_" + stage
					delivery040Trigger(t, driver, f.db, name, table, event, condition)
					if err := f.store.FinishDelivery(ctx, *source, result); err == nil {
						t.Fatal("injected transactional failure succeeded")
					}
					if !reflect.DeepEqual(before, delivery040OutgoingRows(t, f.db, f.job.ID)) || !reflect.DeepEqual(history, delivery040Attempts(t, f.db, source.ID)) {
						t.Fatal("failed transformation partially committed shifts/children/history")
					}
					_, err = f.db.Exec("DROP TRIGGER " + name)
					storetest.Must(t, err)
					storetest.Must(t, f.store.FinishDelivery(ctx, *source, result))
					rows := delivery040OutgoingRows(t, f.db, f.job.ID)
					if rows[0].ID != source.ID || rows[0].Attempts != 3 || rows[0].State != "skipped" || rows[0].Text != before[0].Text {
						t.Fatalf("source budget/history rewritten: %+v", rows[0])
					}
					first := delivery040Claim(t, f.store)
					if first.Format != gateway.ReplyPlain || first.Attempts != 1 {
						t.Fatalf("new plain row budget: %+v", first)
					}
					// Even supplied replacement instructions cannot recursively convert plain.
					invalid := fallback044Result(first, "invalid_blocks")
					storetest.Must(t, f.store.FinishDelivery(ctx, *first, invalid))
					after := delivery040OutgoingRows(t, f.db, f.job.ID)
					if len(after) != len(rows)+1 {
						t.Fatal("plain row recursively expanded instead of adding only terminal notice")
					}
					for _, row := range after {
						if row.ID == first.ID && row.State != "abandoned" {
							t.Fatal("rejected plain row remained active")
						}
					}
					notice := delivery040Claim(t, f.store)
					if notice.Kind != gateway.DeliveryFailureNotice {
						t.Fatalf("permanent child failure stranded response: %+v", notice)
					}
					delivery040AssertResultKept(t, f)
				})
			}
		})
	}
}

func TestDeliveryFallback044RejectsUnsafeReplacementInstructions(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			for _, code := range []string{"invalid_auth", "missing_scope", "invalid_arguments", "future_code"} {
				t.Run(code, func(t *testing.T) {
					f := delivery040New(t, driver, gateway.ReplyPart{Text: "original **body**", Format: gateway.ReplyMarkdown})
					source := delivery040Claim(t, f.store)
					r := fallback044Result(source, code)
					storetest.Must(t, f.store.FinishDelivery(context.Background(), *source, r))
					rows := delivery040OutgoingRows(t, f.db, f.job.ID)
					if len(rows) != 2 || rows[0].State != "abandoned" || rows[1].Kind != gateway.DeliveryFailureNotice {
						t.Fatalf("unsafe code transformed source: %+v", rows)
					}
				})
			}
		})
	}
}

func TestDeliveryFallback044TechnicalNoticeDoesNotAdvanceResponseAnchor(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			f := delivery040New(t, driver, gateway.ReplyPart{Text: "old sign-in notice", Format: gateway.ReplyPlain}, gateway.ReplyPart{Text: "later response A", Format: gateway.ReplyMarkdown})
			first := delivery040OutgoingRows(t, f.db, f.job.ID)
			_, err := f.db.Exec("UPDATE slack_outgoing_message SET slack_message_index=-1,slack_message_kind='authentication_notice',slack_delivery_state='delivered' WHERE id=?", first[0].ID)
			storetest.Must(t, err)
			followup := f.message
			followup.EventID = "fallback044-between-auth-and-response"
			followup.MessageTS = "440.000099"
			_, jobB := delivery038Complete(t, f.root, f.integration, followup, false, gateway.ReplyPart{Text: "earlier published response B", Format: gateway.ReplyMarkdown})
			second := delivery040OutgoingRows(t, f.db, jobB.ID)
			// Model real publication chronology auth A, response B, then response A;
			// job IDs alone, or MIN(all kinds), would incorrectly choose A first.
			tx, err := f.db.Begin()
			storetest.Must(t, err)
			_, err = tx.Exec("UPDATE slack_outgoing_message SET id=1000000 WHERE id=?", first[1].ID)
			storetest.Must(t, err)
			_, err = tx.Exec("UPDATE slack_outgoing_message SET id=? WHERE id=?", first[1].ID, second[0].ID)
			storetest.Must(t, err)
			_, err = tx.Exec("UPDATE slack_outgoing_message SET id=? WHERE id=1000000", second[0].ID)
			storetest.Must(t, err)
			storetest.Must(t, tx.Commit())
			b := delivery040Claim(t, f.store)
			if b.JobID != jobB.ID {
				t.Fatalf("technical notice promoted a later response: %+v", b)
			}
			ack := delivery040Result(gateway.DeliveryOutcomeDelivered)
			ack.SlackTS = "440.000100"
			storetest.Must(t, f.store.FinishDelivery(ctx, *b, ack))
			a := delivery040Claim(t, f.store)
			if a.JobID != f.job.ID || a.Text != "later response A" {
				t.Fatalf("wrong later response: %+v", a)
			}
			result := fallback044Result(a, "invalid_blocks_format")
			storetest.Must(t, f.store.FinishDelivery(ctx, *a, result))
			child := delivery040Claim(t, f.store)
			if child.JobID != a.JobID || child.Format != gateway.ReplyPlain || child.Text != "later response A" {
				t.Fatalf("technical mixed order stranded fallback: %+v", child)
			}
		})
	}
}

func TestDeliveryFallback044UncertainAndInvalidPartsCannotTransform(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			for _, mode := range []string{"unknown", "not_sent", "altered_parts", "finalize_only"} {
				t.Run(mode, func(t *testing.T) {
					f := delivery040New(t, driver, gateway.ReplyPart{Text: "original **answer**", Format: gateway.ReplyMarkdown})
					if mode == "finalize_only" {
						_, err := f.db.Exec("UPDATE slack_outgoing_message SET slack_delivery_attempts=3 WHERE job_id=?", f.job.ID)
						storetest.Must(t, err)
					}
					source := delivery040Claim(t, f.store)
					r := fallback044Result(source, "invalid_blocks")
					switch mode {
					case "unknown":
						r.Outcome = gateway.DeliveryOutcomeUnknown
					case "not_sent":
						r.Outcome = gateway.DeliveryOutcomeNotSent
					case "altered_parts":
						r.Replacement.Parts[0].Text = "silently changed content"
					}
					storetest.Must(t, f.store.FinishDelivery(context.Background(), *source, r))
					rows := delivery040OutgoingRows(t, f.db, f.job.ID)
					if rows[0].Text.String != "original **answer**" || rows[0].Format != "markdown" || rows[0].State == "skipped" {
						t.Fatalf("invalid transform changed source: %+v", rows)
					}
					for _, row := range rows {
						if row.ID != source.ID && row.Kind == gateway.DeliveryResponse {
							t.Fatal("invalid observation created recovery children")
						}
					}
				})
			}
		})
	}
}

func TestDeliveryFallback044NativeBatchMovesLongSuffixInDescendingOrder(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			parts := []gateway.ReplyPart{{Text: "one plain child", Format: gateway.ReplyMarkdown}}
			for i := 1; i <= 12; i++ {
				parts = append(parts, gateway.ReplyPart{Text: fmt.Sprintf("original tail %d", i), Format: gateway.ReplyMarkdown})
			}
			f := delivery040New(t, driver, parts...)
			before := delivery040OutgoingRows(t, f.db, f.job.ID)
			source := delivery040Claim(t, f.store)
			storetest.Must(t, f.store.FinishDelivery(ctx, *source, fallback044Result(source, "invalid_blocks")))
			after := delivery040OutgoingRows(t, f.db, f.job.ID)
			if len(after) != 14 || after[0].State != "skipped" || after[1].Part != 1 || after[len(after)-1].Part != 13 {
				t.Fatalf("staging indices escaped committed transaction: %+v", after)
			}
			for i := 0; i < 13; i++ {
				row := delivery040Claim(t, f.store)
				if i == 0 {
					if row.Format != gateway.ReplyPlain || row.Text != "one plain child" {
						t.Fatalf("wrong replacement: %+v", row)
					}
				} else if row.ID != before[i].ID || row.Text != parts[i].Text || row.Part != i+1 {
					t.Fatalf("suffix order changed at%d: %+v", i, row)
				}
				ack := delivery040Result(gateway.DeliveryOutcomeDelivered)
				ack.SlackTS = fmt.Sprintf("440.%06d", i+100)
				storetest.Must(t, f.store.FinishDelivery(ctx, *row, ack))
			}
		})
	}
}

func TestDeliveryFallback044RetainsLegacyShortenedSourceFact(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			shortened, ok := gateway.ShortenDelivery(gateway.SlackOutgoingMessage{Text: strings.Repeat("original long **body** <&> ą🙂\n", 400), Format: gateway.ReplyMarkdown, Kind: gateway.DeliveryResponse}, "https://backend.example.test/conversation/existing", "")
			if !ok {
				t.Fatal("missing native legacy shortened fixture")
			}
			f := delivery040New(t, driver, *shortened)
			_, err := f.db.Exec("UPDATE slack_outgoing_message SET slack_message_kind='response_truncated' WHERE job_id=?", f.job.ID)
			storetest.Must(t, err)
			source := delivery040Claim(t, f.store)
			r := fallback044Result(source, "invalid_blocks")
			storetest.Must(t, f.store.FinishDelivery(ctx, *source, r))
			for range len(r.Replacement.Parts) {
				child := delivery040Claim(t, f.store)
				if child.Kind != gateway.DeliveryResponse || child.Format != gateway.ReplyPlain {
					t.Fatalf("fallback child falsely claims legacy footer serialization: %+v", child)
				}
				ack := delivery040Result(gateway.DeliveryOutcomeDelivered)
				ack.SlackTS = fmt.Sprintf("440.%06d", child.Part+300)
				storetest.Must(t, f.store.FinishDelivery(ctx, *child, ack))
			}
			if status := closure024Job(t, f.root, f.job.ID); status.Phase != "completed_shortened" {
				t.Fatalf("legacy shortening fact disappeared: %+v", status)
			}
			history := delivery040Attempts(t, f.db, source.ID)
			var details gateway.DeliveryDiagnostics
			storetest.Must(t, json.Unmarshal([]byte(history[0].Details.String), &details))
			if details.Shortening != nil || details.Recovery == nil {
				t.Fatalf("lossless recovery reported new destructive shortening: %+v", details)
			}
		})
	}
}

// Real expansion produces newer row IDs inside an older response group. An
// uncertain child must block the next response in BOTH the status projection
// and the native claim, while its immutable rejected source/history survive.
func TestDeliveryFallback044LateChildBlockerMatchesStatusAndClaim(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			f := delivery040New(t, driver, gateway.ReplyPart{Text: "confirmed prefix", Format: gateway.ReplyMarkdown}, gateway.ReplyPart{Text: strings.Repeat("full source <&> words.\n", 500), Format: gateway.ReplyMarkdown}, gateway.ReplyPart{Text: "original remaining tail", Format: gateway.ReplyMarkdown})
			nextMessage := f.message
			nextMessage.EventID = "fallback044-blocked-next"
			nextMessage.MessageTS = "440.000451"
			nextStore, nextJob := delivery038Complete(t, f.root, f.integration, nextMessage, false, gateway.ReplyPart{Text: "later answer", Format: gateway.ReplyMarkdown})
			nextRows := delivery040OutgoingRows(t, f.db, nextJob.ID)
			prefix := delivery040Claim(t, f.store)
			ack := delivery040Result(gateway.DeliveryOutcomeDelivered)
			ack.SlackTS = "440.000450"
			storetest.Must(t, f.store.FinishDelivery(ctx, *prefix, ack))
			source := delivery040Claim(t, f.store)
			storetest.Must(t, f.store.FinishDelivery(ctx, *source, fallback044Result(source, "invalid_blocks")))
			child := delivery040Claim(t, f.store)
			if child.JobID != source.JobID || child.ID <= nextRows[0].ID {
				t.Fatalf("fixture did not exercise an appended continuation preceding a lower-ID next response: %+v", child)
			}
			storetest.Must(t, f.store.FinishDelivery(ctx, *child, delivery040Result(gateway.DeliveryOutcomeUnknown)))
			// Model the existing exhausted-unknown finalization boundary without making
			// another POST. Its genuine recorded history remains intact.
			_, err := f.db.Exec("UPDATE slack_outgoing_message SET slack_delivery_state='delivery_unknown',slack_delivery_attempts=3 WHERE id=?", child.ID)
			storetest.Must(t, err)
			now := time.Now().UTC().Truncate(time.Millisecond)
			// Keep the earlier response's own status from competing with the
			// later job whose blocked projection is under test.
			_, err = f.db.Exec("UPDATE gateway_job SET slack_progress_state='skipped',slack_progress_reason='fixture_muted' WHERE id=?", f.job.ID)
			storetest.Must(t, err)
			delivery038SeedStatus(t, f.db, nextJob.ID, "ready", true, now)
			sourceBefore := delivery040OutgoingRows(t, f.db, f.job.ID)
			nextBefore := delivery040OutgoingRows(t, f.db, nextJob.ID)
			sourceHistory := delivery040Attempts(t, f.db, source.ID)
			childHistory := delivery040Attempts(t, f.db, child.ID)
			status, err := nextStore.ClaimStatus(ctx, now, "urgent")
			storetest.Must(t, err)
			if status == nil || status.JobID != nextJob.ID || !status.DeliveryBlocked || status.Phase != "delivery_uncertain" || !status.Terminal {
				t.Fatalf("late-ID uncertain child was not projected as an earlier delivery blocker: %+v", status)
			}
			if !reflect.DeepEqual(sourceBefore, delivery040OutgoingRows(t, f.db, f.job.ID)) || !reflect.DeepEqual(nextBefore, delivery040OutgoingRows(t, f.db, nextJob.ID)) || !reflect.DeepEqual(sourceHistory, delivery040Attempts(t, f.db, source.ID)) || !reflect.DeepEqual(childHistory, delivery040Attempts(t, f.db, child.ID)) {
				t.Fatal("status inspection changed source, continuation or their history")
			}
			claimed := delivery040Claim(t, nextStore)
			if claimed.ID != child.ID || !claimed.FinalizeOnly || claimed.JobID != f.job.ID {
				t.Fatalf("status and authoritative claim disagree about logical blocker: %+v", claimed)
			}
			if !reflect.DeepEqual(sourceHistory, delivery040Attempts(t, f.db, source.ID)) || !reflect.DeepEqual(childHistory, delivery040Attempts(t, f.db, child.ID)) {
				t.Fatal("local-finalization claim changed retained attempt history")
			}
			delivery040AssertResultKept(t, f)
		})
	}
}
