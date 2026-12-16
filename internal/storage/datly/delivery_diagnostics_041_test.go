package datly_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/viant/slack-ai-gateway/internal/buildinfo"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storage"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func delivery041History(t *testing.T, f *delivery040Fixture, id int64) []storage.SlackDeliveryAttemptMetadata {
	t.Helper()
	snapshot, err := f.root.Status(t.Context(), 1000)
	storetest.Must(t, err)
	var result []storage.SlackDeliveryAttemptMetadata
	for _, attempt := range snapshot.SlackDeliveryAttempts {
		if attempt.OutgoingMessageID == id {
			result = append(result, attempt)
		}
	}
	return result
}

func delivery041One(t *testing.T, f *delivery040Fixture, id int64, number int) storage.SlackDeliveryAttemptMetadata {
	t.Helper()
	for _, attempt := range delivery041History(t, f, id) {
		if attempt.AttemptNumber == number {
			return attempt
		}
	}
	t.Fatalf("missing attempt %d for outgoing %d", number, id)
	return storage.SlackDeliveryAttemptMetadata{}
}

func delivery041Value[T any](value *T) T {
	if value != nil {
		return *value
	}
	var zero T
	return zero
}

func delivery041AssertPayload(t *testing.T, attempt storage.SlackDeliveryAttemptMetadata, message *gateway.SlackOutgoingMessage) {
	t.Helper()
	digest := sha256.Sum256([]byte(message.Text))
	if delivery041Value(attempt.Operation) != "chat.postMessage" || delivery041Value(attempt.MaxAttempts) != gateway.MaxDeliveryAttempts ||
		delivery041Value(attempt.PayloadKind) != message.Kind || delivery041Value(attempt.PayloadFormat) != string(message.Format) ||
		delivery041Value(attempt.PayloadCharacters) != utf8.RuneCountInString(message.Text) || delivery041Value(attempt.PayloadBytes) != int64(len(message.Text)) ||
		delivery041Value(attempt.PayloadSHA256) != hex.EncodeToString(digest[:]) || delivery041Value(attempt.ApplicationVersion) != buildinfo.Version() {
		t.Fatalf("claim did not preserve its exact payload/build/budget snapshot: %+v", attempt)
	}
}

func delivery041Details(t *testing.T, attempt storage.SlackDeliveryAttemptMetadata) gateway.DeliveryDiagnostics {
	t.Helper()
	var result gateway.DeliveryDiagnostics
	if attempt.Details == nil || json.Unmarshal([]byte(*attempt.Details), &result) != nil || result.Version != 1 {
		t.Fatalf("missing versioned diagnostic JSON: %+v", attempt)
	}
	return result
}

func TestDeliveryDiagnostics041NativeHistorySurvivesRetryShorteningAndReceipts(t *testing.T) {
	version := buildinfo.Version()
	buildinfo.SetVersion("test-041-build")
	t.Cleanup(func() { buildinfo.SetVersion(version) })
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			f := delivery040New(t, driver, gateway.ReplyPart{Text: strings.Repeat("Długi tekst 🙂 漢字.\n\n", 60), Format: gateway.ReplyMarkdown})
			first := delivery040Claim(t, f.store)
			initial := delivery041One(t, f, first.ID, 1)
			delivery041AssertPayload(t, initial, first)
			if initial.Outcome != "started" || initial.FinishedAt != nil || initial.Decision != nil || initial.NextAttemptAt != nil || initial.Stage != nil || initial.ErrorOrigin != nil {
				t.Fatal("claim fabricated a finished observation or retry decision")
			}

			unknown := delivery040Result(gateway.DeliveryOutcomeUnknown)
			unknown.Stage, unknown.ErrorOrigin, unknown.Category = "send_message", "transport", "timeout"
			unknown.Diagnostics = &gateway.DeliveryDiagnostics{Transport: &gateway.DeliveryTransportDiagnostics{Type: "deadline", Timeout: true}}
			storetest.Must(t, f.store.FinishDelivery(ctx, *first, unknown))
			one := delivery041One(t, f, first.ID, 1)
			delivery041AssertPayload(t, one, first)
			if one.Outcome != "unknown" || delivery041Value(one.Decision) != "retry" || one.NextAttemptAt == nil || *one.NextAttemptAt != unknown.FinishedAt.Add(15*time.Second).UnixMilli() || one.HTTPStatus != nil || one.DurationMS != nil {
				t.Fatalf("unknown observation lost its selected retry or invented HTTP: %+v", one)
			}
			if details := delivery041Details(t, one); details.Transport == nil || !details.Transport.Timeout {
				t.Fatal("structured transport observation did not reach native history")
			}

			delivery040Due(t, f.db, first.ID)
			second := delivery040Claim(t, f.store)
			shorten := delivery040Result(gateway.DeliveryOutcomeRejected)
			shorten.Stage, shorten.ErrorOrigin, shorten.Code, shorten.Category = "send_message", "slack_api", "msg_too_long", "slack_api_error"
			shorten.Replacement = &gateway.DeliveryReplacement{Mode: gateway.ReplacementShorten, Parts: []gateway.ReplyPart{{Text: "Krótszy tekst 🙂", Format: gateway.ReplyMarkdown}}}
			shorten.Diagnostics = &gateway.DeliveryDiagnostics{Messages: []string{"This message exceeds the accepted size."}}
			storetest.Must(t, f.store.FinishDelivery(ctx, *second, shorten))
			two := delivery041One(t, f, first.ID, 2)
			delivery041AssertPayload(t, two, first)
			if delivery041Value(two.Decision) != "shorten_then_retry" || two.NextAttemptAt == nil || *two.NextAttemptAt != shorten.FinishedAt.Add(time.Minute).UnixMilli() {
				t.Fatalf("shortening did not preserve its actual workflow decision: %+v", two)
			}
			details := delivery041Details(t, two)
			if details.Shortening == nil || details.Shortening.FromCharacters != utf8.RuneCountInString(first.Text) || details.Shortening.ToCharacters != utf8.RuneCountInString(shorten.Replacement.Parts[0].Text) {
				t.Fatal("shortening lost controlled old/new character facts")
			}
			if !reflect.DeepEqual(one, delivery041One(t, f, first.ID, 1)) {
				t.Fatal("later replacement rewrote earlier attempt diagnostics")
			}

			delivery040Due(t, f.db, first.ID)
			third := delivery040Claim(t, f.store)
			if third.Kind != gateway.DeliveryResponseTruncated || third.Text != shorten.Replacement.Parts[0].Text {
				t.Fatal("third claim lost persisted shortened payload")
			}
			delivery041AssertPayload(t, delivery041One(t, f, first.ID, 3), third)
			stale := delivery040Result(gateway.DeliveryOutcomeDelivered)
			stale.SlackTS = "410.000001"
			if err := f.store.FinishDelivery(ctx, *first, stale); !errors.Is(err, gateway.ErrConflict) {
				t.Fatalf("stale receipt crossed attempt fencing: %v", err)
			}
			success := delivery040Result(gateway.DeliveryOutcomeDelivered)
			success.SlackTS, success.Stage = "410.000003", "send_message"
			storetest.Must(t, f.store.FinishDelivery(ctx, *third, success))
			final := delivery041One(t, f, first.ID, 3)
			delivery041AssertPayload(t, final, third)
			if final.Outcome != "delivered" || delivery041Value(final.Decision) != "delivered" || final.NextAttemptAt != nil || final.RetryAfterMS != nil || final.SlackRequestID != nil {
				t.Fatalf("success lost its decision or fabricated missing native facts: %+v", final)
			}
			before := delivery041History(t, f, first.ID)
			success.Diagnostics = &gateway.DeliveryDiagnostics{Messages: []string{"late unrelated detail must not replace history"}}
			storetest.Must(t, f.store.FinishDelivery(ctx, *third, success))
			if !reflect.DeepEqual(before, delivery041History(t, f, first.ID)) || !reflect.DeepEqual(two, delivery041One(t, f, first.ID, 2)) {
				t.Fatal("duplicate receipt or later success changed historical observations")
			}
		})
	}
}

func TestDeliveryDiagnostics041NativeRichFailureAndPermanentLocalDisposition(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		for _, local := range []bool{false, true} {
			t.Run(driver+map[bool]string{false: "/slack", true: "/local"}[local], func(t *testing.T) {
				f := delivery040New(t, driver, gateway.ReplyPart{Text: "original", Format: gateway.ReplyMarkdown})
				claim := delivery040Claim(t, f.store)
				result := delivery040Result(gateway.DeliveryOutcomeRejected)
				result.Code, result.Category, result.Stage, result.ErrorOrigin = "invalid_blocks", "slack_api_error", "send_message", "slack_api"
				result.Diagnostics = &gateway.DeliveryDiagnostics{Messages: []string{"Expected a text field in section 2."}, Errors: []gateway.DeliveryDiagnosticError{{Code: "invalid_block", Message: "Invalid block", Pointer: "/blocks/2/text"}}, Warnings: []string{"warning provided by native response"}}
				result.Details = "PRIVATE ignored caller body Authorization: Bearer private-token"
				if local {
					result.Outcome, result.Code, result.Category, result.Stage, result.ErrorOrigin, result.Permanent = gateway.DeliveryOutcomeNotSent, "unsupported_format", "local_validation", "local_validation", "local", true
				}
				storetest.Must(t, f.store.FinishDelivery(t.Context(), *claim, result))
				attempt := delivery041One(t, f, claim.ID, 1)
				if delivery041Value(attempt.Decision) != "abandon" || delivery041Value(attempt.Stage) != result.Stage || delivery041Value(attempt.ErrorOrigin) != result.ErrorOrigin || attempt.NextAttemptAt != nil || attempt.HTTPStatus != nil || attempt.DurationMS != nil {
					t.Fatalf("failure diagnostics or permanent local behavior lost: %+v", attempt)
				}
				details := delivery041Details(t, attempt)
				if len(details.Messages) != 1 || len(details.Errors) != 1 || details.Errors[0].Pointer != "/blocks/2/text" || len(details.Warnings) != 1 || strings.Contains(*attempt.Details, "PRIVATE") || strings.Contains(*attempt.Details, "private-token") {
					t.Fatal("native writer lost useful structured details or persisted arbitrary caller text")
				}
				if local && strings.Contains(details.Summary, "Slack explicitly rejected") {
					t.Fatal("local non-send was described as a server rejection")
				}
				rows := delivery040OutgoingRows(t, f.db, f.job.ID)
				if len(rows) != 2 || rows[0].State != "abandoned" || rows[0].Attempts != 1 || rows[0].Next.Valid || rows[1].Kind != gateway.DeliveryFailureNotice {
					t.Fatalf("permanent failure changed its one-attempt terminal behavior: %+v", rows)
				}
			})
		}
	}
}

func TestDeliveryDiagnostics041Native429KeepsHistoricalDelayAfterSuccess(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			f := delivery040New(t, driver, gateway.ReplyPart{Text: "rate limited original", Format: gateway.ReplyPlain})
			claim := delivery040Claim(t, f.store)
			result := delivery040Result(gateway.DeliveryOutcomeRejected)
			result.Stage, result.ErrorOrigin, result.Code, result.Category, result.HTTPStatus = "send_message", "slack_api", "ratelimited", "rate_limited", 429
			delay := int64(7000)
			result.RetryAfterMS, result.RateLimitedUntil = &delay, result.FinishedAt.Add(7*time.Second)
			storetest.Must(t, f.store.FinishDelivery(t.Context(), *claim, result))
			first := delivery041One(t, f, claim.ID, 1)
			if delivery041Value(first.RetryAfterMS) != delay || first.NextAttemptAt == nil || *first.NextAttemptAt != result.FinishedAt.Add(15*time.Second).UnixMilli() || delivery041Value(first.Decision) != "retry" || delivery041Value(first.HTTPStatus) != 429 {
				t.Fatalf("429 lost received delay, actual retry decision or observed status: %+v", first)
			}
			// Advance the fixture's shared cooldown and row deadline without
			// changing the historical receipt time or sleeping through backoff.
			_, err := f.db.Exec("UPDATE gateway_job SET slack_progress_rate_limited_until=? WHERE id=?", time.Now().UTC().Add(-time.Hour), f.job.ID)
			storetest.Must(t, err)
			delivery040Due(t, f.db, claim.ID)
			next := delivery040Claim(t, f.store)
			success := delivery040Result(gateway.DeliveryOutcomeDelivered)
			success.SlackTS = "410.000002"
			storetest.Must(t, f.store.FinishDelivery(t.Context(), *next, success))
			if !reflect.DeepEqual(first, delivery041One(t, f, claim.ID, 1)) {
				t.Fatal("later success cleared the historical 429 scheduling decision")
			}
		})
	}
}

func TestDeliveryDiagnostics041NativeRecoveryAndLegacyUnknownFacts(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			f := delivery040New(t, driver, gateway.ReplyPart{Text: "recovery 🙂", Format: gateway.ReplyPlain})
			claim := delivery040Claim(t, f.store)
			initial := delivery041One(t, f, claim.ID, 1)
			storetest.Must(t, f.root.Recover(t.Context()))
			recovered := delivery041One(t, f, claim.ID, 1)
			delivery041AssertPayload(t, recovered, claim)
			if recovered.Outcome != "unknown" || recovered.ErrorCode != "interrupted" || delivery041Value(recovered.ErrorOrigin) != "recovery" || delivery041Value(recovered.Stage) != "recovery" || delivery041Value(recovered.Decision) != "retry" || recovered.NextAttemptAt == nil || recovered.DurationMS != nil || recovered.HTTPStatus != nil || recovered.StartedAt != initial.StartedAt {
				t.Fatalf("recovery fabricated facts or lost claim identity: %+v", recovered)
			}
			storetest.Must(t, f.root.Recover(t.Context()))
			if !reflect.DeepEqual(recovered, delivery041One(t, f, claim.ID, 1)) {
				t.Fatal("second recovery rewrote a settled interrupted observation")
			}
			_, err := f.db.Exec("INSERT INTO slack_delivery_attempt(outgoing_message_id,attempt_number,started_at,outcome,details) VALUES(?,99,?,'unknown','legacy description')", claim.ID, time.Now().UTC())
			storetest.Must(t, err)
			legacy := delivery041One(t, f, claim.ID, 99)
			if legacy.Operation != nil || legacy.Stage != nil || legacy.ErrorOrigin != nil || legacy.Decision != nil || legacy.MaxAttempts != nil || legacy.RetryAfterMS != nil || legacy.NextAttemptAt != nil || legacy.PayloadKind != nil || legacy.PayloadFormat != nil || legacy.PayloadCharacters != nil || legacy.PayloadBytes != nil || legacy.PayloadSHA256 != nil || legacy.SlackRequestID != nil || legacy.ApplicationVersion != nil || legacy.Details == nil || *legacy.Details != "legacy description" {
				t.Fatal("new diagnostics projection invented facts or parsed old free descriptions")
			}
		})
	}
}

func TestDeliveryDiagnostics041NativeContentRetentionClearsDetailsWithinPhysicalBudget(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			f := delivery040New(t, driver, gateway.ReplyPart{Text: "response content", Format: gateway.ReplyPlain})
			first := delivery040Claim(t, f.store)
			unknown := delivery040Result(gateway.DeliveryOutcomeUnknown)
			unknown.Stage, unknown.ErrorOrigin = "send_message", "transport"
			unknown.Diagnostics = &gateway.DeliveryDiagnostics{Messages: []string{"description may quote response content"}}
			storetest.Must(t, f.store.FinishDelivery(t.Context(), *first, unknown))
			delivery040Due(t, f.db, first.ID)
			second := delivery040Claim(t, f.store)
			success := delivery040Result(gateway.DeliveryOutcomeDelivered)
			success.SlackTS = "410.000002"
			storetest.Must(t, f.store.FinishDelivery(t.Context(), *second, success))
			before := delivery041History(t, f, first.ID)
			if len(before) != 2 {
				t.Fatal("retention fixture lost publication attempt history")
			}

			// Fixture age/status only: retention still runs through the actual
			// candidate reader, physical owner and generated sparse writer.
			old := time.Now().UTC().Add(-90 * 24 * time.Hour).Truncate(time.Millisecond)
			_, err := f.db.Exec("UPDATE gateway_job SET gateway_execution_finished_at=?,slack_progress_state='settled',slack_progress_phase='completed' WHERE id=?", old, f.job.ID)
			storetest.Must(t, err)
			_, err = f.db.Exec("UPDATE slack_outgoing_message SET updated_at=? WHERE job_id=?", old, f.job.ID)
			storetest.Must(t, err)
			retention := f.root.Scope(0).(gateway.RetentionStore)
			page, err := retention.RetentionCandidates(t.Context(), gateway.RetentionScan{Kind: gateway.RetentionContent, Name: "default", Cutoff: time.Now().Add(-7 * 24 * time.Hour), Limit: 10})
			storetest.Must(t, err)
			if len(page.Candidates) != 1 {
				t.Fatalf("missing retention candidate: %+v", page)
			}
			remaining := func() int {
				var details, parts, job int
				storetest.Must(t, f.db.QueryRow("SELECT COUNT(*) FROM slack_delivery_attempt a JOIN slack_outgoing_message m ON m.id=a.outgoing_message_id WHERE m.job_id=? AND a.details IS NOT NULL", f.job.ID).Scan(&details))
				storetest.Must(t, f.db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE job_id=? AND slack_message_text IS NOT NULL", f.job.ID).Scan(&parts))
				storetest.Must(t, f.db.QueryRow("SELECT COUNT(*) FROM gateway_job WHERE id=? AND content_purged_at IS NULL", f.job.ID).Scan(&job))
				return details + parts + job
			}
			count, done := remaining(), false
			for range 8 {
				result, err := retention.RetentionStep(t.Context(), page.Candidates[0], 1, time.Now())
				storetest.Must(t, err)
				after := remaining()
				if result.Rows > 1 || count-after != result.Rows {
					t.Fatalf("content retention bypassed its physical row budget: result=%+v before=%d after=%d", result, count, after)
				}
				count = after
				if result.Done {
					done = true
					break
				}
			}
			if !done || count != 0 {
				t.Fatal("content retention did not finish clearing descriptions and bodies")
			}
			after := delivery041History(t, f, first.ID)
			if len(after) != len(before) {
				t.Fatal("content retention deleted technical history")
			}
			for i := range before {
				if after[i].Details != nil {
					t.Fatal("content diagnostics survived the content purge marker")
				}
				before[i].Details = nil
			}
			if !reflect.DeepEqual(before, after) {
				t.Fatal("content retention changed payload hashes, codes, timings or other technical facts")
			}
		})
	}
}
