package datly_test

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storage"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

type delivery039Sender struct {
	statuses []gateway.GatewayJobProgress
	texts    []string
	err      error
	empty    bool
}

func (s *delivery039Sender) SendStatus(_ context.Context, status gateway.GatewayJobProgress, text string) (gateway.StatusReceipt, error) {
	s.statuses, s.texts = append(s.statuses, status), append(s.texts, text)
	if s.err != nil || s.empty {
		return gateway.StatusReceipt{}, s.err
	}
	return gateway.StatusReceipt{SlackTS: status.SlackTS}, nil
}

type delivery039UnavailableLifetime struct {
	gateway.Store
	gateway.ThreadContextLifetime
	calls int
}

func (s *delivery039UnavailableLifetime) AcquireContext(context.Context) (context.Context, func(), error) {
	s.calls++
	return nil, nil, gateway.ErrThreadRetiring
}

type delivery039Fixture struct {
	root        storage.Store
	db          *sql.DB
	integration int64
	store       gateway.Store
	job         *gateway.GatewayJob
	priorID     int64
	blockerID   int64
	now         time.Time
}

// The first response has an uncertain part and an unsent part; a later
// completed response waits behind it in the same physical Slack thread.
func delivery039Blocked(t *testing.T, driver string) *delivery039Fixture {
	t.Helper()
	ctx := context.Background()
	root, db := sharedFixture(t, driver)
	id := storetest.RegisterDefault(t, root)
	f := &delivery039Fixture{root: root, db: db, integration: id, now: time.Now().UTC().Truncate(time.Millisecond)}
	first := storetest.Message("status039-first", "390.000001", "alice")
	store, prior := delivery038Complete(t, root, id, first, true,
		gateway.ReplyPart{Text: "earlier first part", Format: gateway.ReplyPlain},
		gateway.ReplyPart{Text: "earlier second part", Format: gateway.ReplyPlain})
	f.priorID = prior.ID
	part, err := store.ClaimDelivery(ctx)
	storetest.Must(t, err)
	if part == nil {
		t.Fatal("fixture did not claim the earlier response")
	}
	f.blockerID = part.ID
	storetest.Must(t, store.DeliveryUnknown(ctx, part.ID))
	// Keep this status-only regression's facts stable under 040 recovery.
	// The exhausted legacy response still awaits the delivery owner's local
	// finalization, which is exercised separately by the 040 retry tests.
	_, err = db.Exec("UPDATE slack_outgoing_message SET slack_delivery_attempts=3 WHERE id=?", part.ID)
	storetest.Must(t, err)
	// An operator-muted first status must not compete with the status under
	// test or be reactivated by a later response's dependency refresh.
	_, err = db.Exec("UPDATE gateway_job SET slack_progress_state='skipped',slack_progress_phase='delivery_uncertain',slack_progress_reason='fixture_muted',slack_progress_message_id='390.000047' WHERE id=?", prior.ID)
	storetest.Must(t, err)
	second := first
	second.EventID, second.MessageTS = "status039-second", "390.000002"
	f.store, f.job = delivery038Complete(t, root, id, second, false,
		gateway.ReplyPart{Text: "later answer", Format: gateway.ReplyPlain})
	delivery038SeedStatus(t, db, f.job.ID, "ready", true, f.now)
	return f
}

func (f *delivery039Fixture) worker(sender *delivery039Sender) *gateway.StatusWorker {
	return &gateway.StatusWorker{Store: f.store, Sender: sender, Policy: storetest.Policy("A", "T", "shared", "C"),
		RefreshInterval: 10 * time.Second, Now: func() time.Time { return f.now }}
}

func delivery039Outbox(t *testing.T, f *delivery039Fixture) []storage.SlackOutgoingMessageMetadata {
	t.Helper()
	view, err := f.root.Status(context.Background(), 100)
	storetest.Must(t, err)
	return view.SlackOutgoingMessages
}

func delivery039PreservesExecution(t *testing.T, before, after storage.GatewayJobMetadata) {
	t.Helper()
	if before.State != after.State || before.Reason != after.Reason || before.Outcome != after.Outcome ||
		before.GatewayRequestID != after.GatewayRequestID || before.PollAttempts != after.PollAttempts ||
		before.ExecutionUpdatedAt != after.ExecutionUpdatedAt || before.ExecutionFinishedAt != after.ExecutionFinishedAt ||
		before.BackendSubmissionStartedAt != after.BackendSubmissionStartedAt {
		t.Fatalf("status publication changed backend execution: before=%+v after=%+v", before, after)
	}
}

func delivery039AssertQuiet(t *testing.T, f *delivery039Fixture, worker *gateway.StatusWorker, sender *delivery039Sender) {
	t.Helper()
	ctx := context.Background()
	final := closure024Job(t, f.root, f.job.ID)
	beforeOutbox, calls := delivery039Outbox(t, f), len(sender.statuses)
	storetest.Must(t, f.root.Recover(ctx))
	for _, elapsed := range []time.Duration{time.Minute, time.Hour, 24 * time.Hour} {
		f.now = f.now.Add(elapsed)
		delivery038Step(t, worker, "urgent", false)
		delivery038Step(t, worker, "heartbeat", false)
		if after := closure024Job(t, f.root, f.job.ID); !reflect.DeepEqual(after, final) {
			t.Fatalf("unchanged terminal delivery status was reactivated after restart: before=%+v after=%+v", final, after)
		}
		if !reflect.DeepEqual(delivery039Outbox(t, f), beforeOutbox) {
			t.Fatal("status recovery mutated a response or its send attempts")
		}
		if len(sender.statuses) != calls {
			t.Fatal("unchanged delivery problem triggered another Slack edit")
		}
		// 040 correctly discovers the separate legacy response for local
		// finalization. Its availability must not reactivate this status.
	}
	var result string
	storetest.Must(t, f.db.QueryRow("SELECT gateway_execution_result_text FROM gateway_job WHERE id=?", f.job.ID).Scan(&result))
	if result != "preserved backend result" {
		t.Fatal("status recovery discarded the backend result")
	}
}

func TestDeliveryStatus039BlockedFinalEditStopsAfterOneAttempt(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			for _, tc := range []struct {
				name       string
				sendErr    error
				empty      bool
				noPolicy   bool
				cancelSend bool
				noLifetime bool
				wantError  error
			}{
				{name: "acknowledged"},
				{name: "timeout", sendErr: context.DeadlineExceeded},
				{name: "unacknowledged", empty: true},
				{name: "rejected", sendErr: &gateway.SendError{Kind: gateway.SendRejected, Code: "invalid_blocks"}},
				{name: "deleted", sendErr: &gateway.SendError{Kind: gateway.SendRejected, Code: "message_not_found"}},
				{name: "metadata_unavailable", noPolicy: true, wantError: gateway.ErrMetadataUnavailable},
				{name: "not_sent", cancelSend: true, wantError: context.Canceled},
				{name: "context_acquisition_failed", noLifetime: true, wantError: gateway.ErrThreadRetiring},
				{name: "rate_limited", sendErr: &gateway.SendError{Kind: gateway.SendRateLimited, RetryAfter: 2 * time.Minute}},
				{name: "credentials_rejected", sendErr: &gateway.SendError{Kind: gateway.SendCredentials}, wantError: gateway.ErrSlackAuth},
			} {
				t.Run(tc.name, func(t *testing.T) {
					ctx := context.Background()
					f := delivery039Blocked(t, driver)
					before, outbox := closure024Job(t, f.root, f.job.ID), delivery039Outbox(t, f)
					sender := &delivery039Sender{err: tc.sendErr, empty: tc.empty}
					worker := f.worker(sender)
					if tc.noPolicy {
						worker.Policy = nil
					}
					var unavailable *delivery039UnavailableLifetime
					if tc.noLifetime {
						unavailable = &delivery039UnavailableLifetime{Store: f.store}
						worker.Store = unavailable
					}
					var finished []gateway.GatewayJobProgress
					worker.OnStatus = func(status gateway.GatewayJobProgress, _ gateway.StatusResult, _ time.Time) {
						finished = append(finished, status)
					}
					var worked bool
					var err error
					if tc.cancelSend {
						prepared, prepareErr := worker.Prepare(ctx, f.store, "urgent")
						storetest.Must(t, prepareErr)
						if prepared == nil {
							t.Fatal("missing final status preparation")
						}
						canceled, cancel := context.WithCancel(ctx)
						cancel()
						result := prepared.Send(canceled)
						storetest.Must(t, result.Commit(ctx, f.store))
						prepared.Release()
						worked, err = true, result.Err
					} else {
						worked, err = worker.Step(ctx, "urgent")
					}
					if !worked || !errors.Is(err, tc.wantError) {
						t.Fatalf("final status outcome worked=%v err=%v, want error %v", worked, err, tc.wantError)
					}
					if len(finished) != 1 || !finished[0].DeliveryBlocked || finished[0].Phase != "delivery_uncertain" || !finished[0].Terminal || finished[0].SlackTS != before.SlackTS {
						t.Fatalf("earlier bad response was not projected into one existing terminal edit: %+v", finished)
					}
					wantCalls := 1
					if tc.noPolicy || tc.cancelSend || tc.noLifetime {
						wantCalls = 0
					}
					if unavailable != nil && unavailable.calls != 1 {
						t.Fatalf("context lifetime failure was not exercised: calls=%d", unavailable.calls)
					}
					if len(sender.statuses) != wantCalls {
						t.Fatalf("Slack calls=%d, want %d", len(sender.statuses), wantCalls)
					}
					if wantCalls == 1 && (strings.Contains(sender.texts[0], "Delivering it") || !strings.Contains(strings.ToLower(sender.texts[0]), "earlier")) {
						t.Fatalf("terminal edit still described active delivery: %q", sender.texts[0])
					}
					final := closure024Job(t, f.root, f.job.ID)
					if final.ProgressState != "settled" && final.ProgressState != "failed" || final.Phase != "delivery_uncertain" || !strings.HasPrefix(final.ProgressReason, "delivery_status_final:") {
						t.Fatalf("final delivery status remained retryable or lacked a controlled reason: %+v", final)
					}
					if final.ProgressAttempts != before.ProgressAttempts+1 || final.ProgressNextAttemptAt != 0 || final.RefreshAt != 0 || final.SlackTS != before.SlackTS {
						t.Fatalf("one final attempt changed message identity, count or retained a timer: %+v", final)
					}
					acknowledged := tc.sendErr == nil && !tc.empty && !tc.noPolicy && !tc.cancelSend && !tc.noLifetime
					if acknowledged {
						if final.ProgressState != "settled" || final.SentRevision != final.Revision || final.LastSentAt != f.now.UnixMilli() {
							t.Fatalf("acknowledged edit was not durably settled: %+v", final)
						}
					} else if final.SentRevision != before.SentRevision || final.LastSentAt != before.LastSentAt {
						t.Fatal("failed or unstarted final edit invented a Slack acknowledgement")
					}
					if tc.name == "rate_limited" && final.RateLimitedUntil != f.now.Add(2*time.Minute).UnixMilli() {
						t.Fatalf("final edit discarded the shared Retry-After: %+v", final)
					}
					delivery039PreservesExecution(t, before, final)
					if !reflect.DeepEqual(outbox, delivery039Outbox(t, f)) {
						t.Fatal("terminal status attempted to redeliver the response")
					}
					delivery039AssertQuiet(t, f, worker, sender)
				})
			}
		})
	}
}

func TestDeliveryStatus039RecoveryHandlesLegacyAndInterruptedPublications(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			for _, legacy := range []string{"ready", "sending", "paused038", "skipped", "interrupted_final"} {
				t.Run(legacy, func(t *testing.T) {
					ctx := context.Background()
					f := delivery039Blocked(t, driver)
					switch legacy {
					case "sending":
						delivery038SeedStatus(t, f.db, f.job.ID, "sending", true, f.now)
					case "paused038":
						_, err := f.db.Exec("UPDATE gateway_job SET slack_progress_state='settled',slack_progress_reason='completed_delivery_status_paused',slack_progress_refresh_at=NULL,slack_progress_next_attempt_at=NULL WHERE id=?", f.job.ID)
						storetest.Must(t, err)
					case "skipped":
						_, err := f.db.Exec("UPDATE gateway_job SET slack_progress_state='skipped',slack_progress_reason='manual_skip',slack_progress_refresh_at=NULL,slack_progress_next_attempt_at=NULL WHERE id=?", f.job.ID)
						storetest.Must(t, err)
					case "interrupted_final":
						claimed, err := f.store.ClaimStatus(ctx, f.now, "urgent")
						storetest.Must(t, err)
						if claimed == nil || claimed.Phase != "delivery_uncertain" || !claimed.Terminal {
							t.Fatalf("fixture could not interrupt the final edit: %+v", claimed)
						}
					}
					before := closure024Job(t, f.root, f.job.ID)
					storetest.Must(t, f.root.Recover(ctx))
					sender := &delivery039Sender{}
					worker := f.worker(sender)
					want := legacy != "skipped" && legacy != "interrupted_final"
					delivery038Step(t, worker, "urgent", want)
					final := closure024Job(t, f.root, f.job.ID)
					if want {
						if len(sender.statuses) != 1 || sender.statuses[0].Phase != "delivery_uncertain" || !sender.statuses[0].DeliveryBlocked || final.ProgressState != "settled" {
							t.Fatalf("legacy publication did not receive exactly one final edit: %+v", final)
						}
					} else if len(sender.statuses) != 0 {
						t.Fatal("recovery retried an interrupted final edit or a manually muted status")
					}
					if legacy == "skipped" {
						if !reflect.DeepEqual(before, final) {
							t.Fatal("recovery changed a manually skipped publication")
						}
					} else if !strings.HasPrefix(final.ProgressReason, "delivery_status_final:") || final.ProgressNextAttemptAt != 0 || final.RefreshAt != 0 {
						t.Fatalf("recovery left final publication retryable: %+v", final)
					}
					delivery039PreservesExecution(t, before, final)
					storetest.Must(t, f.root.Recover(ctx)) // A second restart must not replay the final edit.
					delivery039AssertQuiet(t, f, worker, sender)
				})
			}
		})
	}
}

func TestDeliveryStatus039ResolvedBlockRearmsRealPublicationAfterFailedEdit(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			f := delivery039Blocked(t, driver)
			sender := &delivery039Sender{err: &gateway.SendError{Kind: gateway.SendRejected, Code: "invalid_blocks"}}
			worker := f.worker(sender)
			delivery038Step(t, worker, "urgent", true)
			if state := closure024Job(t, f.root, f.job.ID); state.ProgressState != "failed" || !strings.HasPrefix(state.ProgressReason, "delivery_status_final:") {
				t.Fatalf("fixture did not persist the failed final edit: %+v", state)
			}
			// Resolve an actual uncertain receipt through the native operator API.
			// The hotfix itself never issues this resolution or retries a response.
			storetest.Must(t, f.root.ResolveDelivery(ctx, f.blockerID, "delivered", "390.000010", false))
			state := closure024Job(t, f.root, f.job.ID)
			if state.ProgressState != "ready" || state.Phase != "delivering" {
				t.Fatalf("resolved blocker left the failed final status permanently inert: %+v", state)
			}
			delivery038Step(t, worker, "urgent", false) // Normal pending keeps the 038 pause.
			for range 2 {
				part, err := f.store.ClaimDelivery(ctx)
				storetest.Must(t, err)
				if part == nil {
					t.Fatal("resolved response ordering did not release pending delivery")
				}
				storetest.Must(t, f.store.Delivered(ctx, part.ID, "390.000011"))
			}
			sender.err = nil
			f.now = f.now.Add(time.Second)
			delivery038Step(t, worker, "urgent", true)
			if len(sender.statuses) != 2 || sender.statuses[1].Phase != "completed" || sender.statuses[1].DeliveryBlocked || !sender.statuses[1].Terminal {
				t.Fatalf("actual receipts did not replace the failed final status with true completion: %+v", sender.statuses)
			}
		})
	}
}

func TestDeliveryStatus039OwnUnknownReceiptAlsoStopsAfterOneFinalEdit(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			root, db := sharedFixture(t, driver)
			id := storetest.RegisterDefault(t, root)
			f := &delivery039Fixture{root: root, db: db, integration: id, now: time.Now().UTC().Truncate(time.Millisecond)}
			message := storetest.Message("status039-own-unknown", "393.000001", "alice")
			f.store, f.job = delivery038Complete(t, root, id, message, true,
				gateway.ReplyPart{Text: "uncertain answer", Format: gateway.ReplyPlain})
			part, err := f.store.ClaimDelivery(ctx)
			storetest.Must(t, err)
			if part == nil {
				t.Fatal("missing outgoing response")
			}
			storetest.Must(t, f.store.DeliveryUnknown(ctx, part.ID))
			_, err = db.Exec("UPDATE slack_outgoing_message SET slack_delivery_attempts=3 WHERE id=?", part.ID)
			storetest.Must(t, err)
			delivery038SeedStatus(t, db, f.job.ID, "ready", true, f.now)
			sender := &delivery039Sender{err: context.DeadlineExceeded}
			worker := f.worker(sender)
			delivery038Step(t, worker, "urgent", true)
			if len(sender.statuses) != 1 || sender.statuses[0].DeliveryBlocked || sender.statuses[0].Phase != "delivery_uncertain" || !sender.statuses[0].Terminal {
				t.Fatalf("own uncertain receipt was confused with an earlier blocked response: %+v", sender.statuses)
			}
			final := closure024Job(t, root, f.job.ID)
			if final.ProgressState != "failed" || !strings.HasPrefix(final.ProgressReason, "delivery_status_final:") || final.RefreshAt != 0 || final.ProgressNextAttemptAt != 0 {
				t.Fatalf("own uncertain receipt retained an unlimited terminal status retry: %+v", final)
			}
			delivery039AssertQuiet(t, f, worker, sender)
		})
	}
}

func TestDeliveryStatus039RealReceiptsDuringFinalEditRearmNewPhaseDespiteSendFailure(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			for _, changedPhase := range []string{"delivering", "completed"} {
				t.Run(changedPhase, func(t *testing.T) {
					ctx := context.Background()
					f := delivery039Blocked(t, driver)
					sender := &delivery039Sender{err: context.DeadlineExceeded}
					worker := f.worker(sender)
					var prepared *gateway.PreparedOutbound
					storetest.Must(t, gateway.InThread(ctx, f.store, func(local gateway.Store) error {
						var err error
						prepared, err = worker.Prepare(ctx, local, "urgent")
						if err != nil || prepared == nil {
							return err
						}
						return prepared.AcquireContext(ctx, local)
					}))
					if prepared == nil {
						t.Fatal("missing final status preparation")
					}
					defer prepared.Release()
					storetest.Must(t, f.root.ResolveDelivery(ctx, f.blockerID, "delivered", "394.000010", false))
					if changedPhase == "completed" {
						for range 2 {
							part, err := f.store.ClaimDelivery(ctx)
							storetest.Must(t, err)
							if part == nil {
								t.Fatal("resolved blocker did not release the pending response")
							}
							storetest.Must(t, f.store.Delivered(ctx, part.ID, "394.000011"))
						}
					}
					result := prepared.Send(ctx)
					storetest.Must(t, result.Commit(ctx, f.store))
					state := closure024Job(t, f.root, f.job.ID)
					if state.ProgressState != "ready" || state.Phase != changedPhase {
						t.Fatalf("failed obsolete final edit swallowed newer receipt facts: %+v", state)
					}
					if changedPhase == "delivering" {
						delivery038Step(t, worker, "urgent", false)
						for range 2 {
							part, err := f.store.ClaimDelivery(ctx)
							storetest.Must(t, err)
							if part == nil {
								t.Fatal("ordinary delivery was stranded after the obsolete edit failed")
							}
							storetest.Must(t, f.store.Delivered(ctx, part.ID, "394.000012"))
						}
					}
					sender.err = nil
					delivery038Step(t, worker, "urgent", true)
					if len(sender.statuses) != 2 || sender.statuses[0].Phase != "delivery_uncertain" || sender.statuses[1].Phase != "completed" || sender.statuses[1].DeliveryBlocked {
						t.Fatalf("the latest receipt was not published after the in-flight final edit failed: %+v", sender.statuses)
					}
				})
			}
		})
	}
}

func TestDeliveryStatus039DifferentThreadRemainsDeliverable(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			f := delivery039Blocked(t, driver)
			other := storetest.Message("status039-other-thread", "391.000001", "alice")
			store, job := delivery038Complete(t, f.root, f.integration, other, true,
				gateway.ReplyPart{Text: "independent answer", Format: gateway.ReplyPlain})
			delivery038SeedStatus(t, f.db, job.ID, "ready", true, f.now)
			sender := &delivery039Sender{}
			worker := &gateway.StatusWorker{Store: store, Sender: sender, Policy: storetest.Policy("A", "T", "shared", "C"), Now: func() time.Time { return f.now }}
			delivery038Step(t, worker, "urgent", false)
			if paused := closure024Job(t, f.root, job.ID); paused.Phase != "delivering" || paused.ProgressReason != "completed_delivery_status_paused" {
				t.Fatalf("a bad response in another thread falsely blocked normal delivery: %+v", paused)
			}
			part, err := store.ClaimDelivery(ctx)
			storetest.Must(t, err)
			if part == nil || part.JobID != job.ID {
				t.Fatalf("another physical thread blocked a deliverable answer: %+v", part)
			}
			storetest.Must(t, store.Delivered(ctx, part.ID, "391.000010"))
			delivery038Step(t, worker, "urgent", true)
			if len(sender.statuses) != 1 || sender.statuses[0].DeliveryBlocked || sender.statuses[0].Phase != "completed" {
				t.Fatalf("independent response did not complete: %+v", sender.statuses)
			}
		})
	}
}

func TestDeliveryStatus039NativeBlockerPredicateMatchesDeliveryOrdering(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			for _, variant := range []string{"earlier_failed", "non_response", "later_id_same_response_anchor", "later_response_anchor", "other_integration", "other_channel", "other_root", "conversation_closed", "conversation_closed_reason", "own_sending"} {
				t.Run(variant, func(t *testing.T) {
					ctx := context.Background()
					f := delivery039Blocked(t, driver)
					var err error
					switch variant {
					case "earlier_failed":
						_, err = f.db.Exec("UPDATE slack_outgoing_message SET slack_delivery_state='failed' WHERE id=?", f.blockerID)
					case "non_response":
						_, err = f.db.Exec("UPDATE slack_outgoing_message SET slack_message_kind=? WHERE id=?", gateway.DeliveryAuthenticationNotice, f.blockerID)
					case "later_id_same_response_anchor", "later_response_anchor":
						var lastID int64
						storetest.Must(t, f.db.QueryRow("SELECT MAX(id) FROM slack_outgoing_message").Scan(&lastID))
						// These two legacy fixtures separate physical row IDs
						// from the response's stable first-publication anchor.
						// The 040 history FK forbids moving recorded IDs; only
						// this legacy fixture removes those references first.
						offset := lastID + 1000
						if variant == "later_response_anchor" {
							_, err = f.db.Exec("DELETE FROM slack_delivery_attempt WHERE outgoing_message_id IN (SELECT id FROM slack_outgoing_message WHERE job_id=?)", f.priorID)
							storetest.Must(t, err)
							_, err = f.db.Exec("UPDATE slack_outgoing_message SET id=id+? WHERE job_id=?", offset, f.priorID)
							f.blockerID += offset
						} else {
							_, err = f.db.Exec("DELETE FROM slack_delivery_attempt WHERE outgoing_message_id=?", f.blockerID)
							storetest.Must(t, err)
							_, err = f.db.Exec("UPDATE slack_outgoing_message SET id=? WHERE id=?", offset, f.blockerID)
							f.blockerID = offset
						}
					case "other_integration":
						other := storetest.DefaultIntegration()
						other.Name, other.AppID = "other-app", "B"
						rows, reconcileErr := f.root.ReconcileIntegrations(ctx, []storage.Integration{storetest.DefaultIntegration(), other})
						storetest.Must(t, reconcileErr)
						var otherID int64
						for _, row := range rows {
							if row.Name == other.Name {
								otherID = row.ID
							}
						}
						if otherID == 0 {
							t.Fatal("missing independent integration fixture")
						}
						_, err = f.db.Exec("UPDATE gateway_job SET integration_id=? WHERE id=?", otherID, f.priorID)
					case "other_channel":
						_, err = f.db.Exec("UPDATE gateway_job SET slack_channel_id='other-channel' WHERE id=?", f.priorID)
					case "other_root":
						_, err = f.db.Exec("UPDATE gateway_job SET slack_thread_root_message_id='other-root' WHERE id=?", f.priorID)
					case "conversation_closed":
						_, err = f.db.Exec("UPDATE gateway_job SET gateway_execution_reason='conversation_closed' WHERE id=?", f.job.ID)
					case "conversation_closed_reason":
						_, err = f.db.Exec("UPDATE gateway_job SET gateway_execution_reason='conversation_closed:reconciliation_deadline' WHERE id=?", f.job.ID)
					case "own_sending":
						_, err = f.db.Exec("UPDATE slack_outgoing_message SET slack_delivery_state='sending' WHERE job_id=?", f.job.ID)
					}
					storetest.Must(t, err)
					outbox := delivery039Outbox(t, f)
					history := delivery040Attempts(t, f.db, f.blockerID)
					status, err := f.store.ClaimStatus(ctx, f.now, "urgent")
					storetest.Must(t, err)
					if variant == "earlier_failed" || variant == "later_id_same_response_anchor" {
						if status == nil || !status.DeliveryBlocked || status.Phase != "delivery_uncertain" || !status.Terminal {
							t.Fatalf("logically earlier response was not a delivery blocker: %+v", status)
						}
					} else if strings.HasPrefix(variant, "conversation_closed") {
						if status == nil || status.DeliveryBlocked || !gateway.ConversationClosed(status.Phase) {
							t.Fatalf("closed conversation inherited a delivery blocker: %+v", status)
						}
					} else {
						paused := closure024Job(t, f.root, f.job.ID)
						if status != nil || paused.ProgressState != "settled" || paused.Phase != "delivering" || paused.ProgressReason != "completed_delivery_status_paused" {
							t.Fatalf("nonblocking delivery facts incorrectly finalized status: claim=%+v job=%+v", status, paused)
						}
					}
					if !reflect.DeepEqual(outbox, delivery039Outbox(t, f)) || !reflect.DeepEqual(history, delivery040Attempts(t, f.db, f.blockerID)) {
						t.Fatal("reading the delivery-blocked predicate mutated the outbox or attempt history")
					}
					if variant == "later_id_same_response_anchor" || variant == "later_response_anchor" {
						claimed := delivery040Claim(t, f.store)
						wantJob := f.priorID
						if variant == "later_response_anchor" {
							wantJob = f.job.ID
						}
						if claimed.JobID != wantJob || (variant == "later_id_same_response_anchor" && (!claimed.FinalizeOnly || claimed.ID != f.blockerID)) {
							t.Fatalf("status blocker disagrees with native logical delivery order: variant=%s claim=%+v", variant, claimed)
						}
					}
				})
			}
		})
	}
}

func TestDeliveryStatus039Final429KeepsSharedBotCooldown(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			f := delivery039Blocked(t, driver)
			sender := &delivery039Sender{err: &gateway.SendError{Kind: gateway.SendRateLimited, RetryAfter: 2 * time.Minute}}
			worker := f.worker(sender)
			delivery038Step(t, worker, "urgent", true)
			other := storetest.Message("status039-cooldown", "392.000001", "alice")
			other.StatusMode = gateway.StatusMessage
			_, err := f.root.Scope(f.integration).Enqueue(ctx, other)
			storetest.Must(t, err)
			store := gateway.ForThread(f.root.Scope(f.integration), other.PhysicalThread())
			if status, err := store.ClaimStatus(ctx, f.now.Add(time.Minute), "urgent"); err != nil || status != nil {
				t.Fatalf("one-shot final status lost the physical bot cooldown: %+v %v", status, err)
			}
			status, err := store.ClaimStatus(ctx, f.now.Add(2*time.Minute), "urgent")
			storetest.Must(t, err)
			if status == nil || status.RootTS != other.RootTS || status.Phase != "received" {
				t.Fatalf("expired cooldown failed to release independent traffic: %+v", status)
			}
		})
	}
}
