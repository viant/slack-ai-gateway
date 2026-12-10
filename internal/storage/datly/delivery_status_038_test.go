package datly_test

import (
	"context"
	"database/sql"
	"reflect"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storage"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

type delivery038Sender struct {
	statuses []gateway.GatewayJobProgress
}

func (s *delivery038Sender) SendStatus(_ context.Context, status gateway.GatewayJobProgress, _ string) (gateway.StatusReceipt, error) {
	s.statuses = append(s.statuses, status)
	ts := status.SlackTS
	if ts == "" {
		ts = "380.000001"
	}
	return gateway.StatusReceipt{SlackTS: ts}, nil
}

func delivery038Complete(t *testing.T, root storage.Store, integration int64, message gateway.Message, create bool, parts ...gateway.ReplyPart) (gateway.Store, *gateway.GatewayJob) {
	t.Helper()
	ctx := context.Background()
	message.StatusMode = gateway.StatusMessage
	_, err := root.Scope(integration).Enqueue(ctx, message)
	storetest.Must(t, err)
	store := gateway.ForThread(root.Scope(integration), message.PhysicalThread())
	job, _ := closure024Start(t, store, create)
	if !create {
		storetest.Must(t, store.BeginQuery(ctx, job.ID))
	}
	storetest.Must(t, store.RecordObservation(ctx, job.ID, "completed", time.Now().UTC()))
	storetest.Must(t, store.Complete(ctx, job.ID, job.GatewayRequestID, "preserved backend result", parts))
	return store, job
}

func delivery038SeedStatus(t *testing.T, db *sql.DB, job int64, state string, dirty bool, now time.Time) {
	t.Helper()
	sent := 1054
	if dirty {
		sent--
	}
	_, err := db.Exec(`UPDATE gateway_job SET slack_progress_state=?,slack_progress_phase='delivering',
slack_progress_message_id='380.000048',slack_progress_attempts=1050,
slack_progress_revision=1054,slack_progress_sent_revision=?,
slack_progress_first_sent_at=?,slack_progress_last_sent_at=?,
slack_progress_next_attempt_at=?,slack_progress_refresh_at=? WHERE id=?`,
		state, sent, now.Add(-time.Hour), now.Add(-10*time.Second), now.Add(-2*time.Second), now.Add(-time.Second), job)
	storetest.Must(t, err)
}

func delivery038Worker(store gateway.Store, sender *delivery038Sender, now *time.Time) *gateway.StatusWorker {
	return &gateway.StatusWorker{Store: store, Sender: sender, Policy: storetest.Policy("A", "T", "shared", "C"),
		RefreshInterval: 10 * time.Second, Now: func() time.Time { return *now }}
}

func delivery038Step(t *testing.T, worker *gateway.StatusWorker, kind string, want bool) {
	t.Helper()
	worked, err := worker.Step(context.Background(), kind)
	storetest.Must(t, err)
	if worked != want {
		t.Fatalf("status kind %s worked=%v, want %v", kind, worked, want)
	}
}

func delivery038AssertPaused(t *testing.T, root storage.Store, before storage.GatewayJobMetadata) storage.GatewayJobMetadata {
	t.Helper()
	paused := closure024Job(t, root, before.ID)
	if paused.ProgressState != "settled" || paused.Phase != "delivering" || paused.ProgressReason != "completed_delivery_status_paused" {
		t.Fatalf("publication was not paused: %+v", paused)
	}
	if paused.ProgressNextAttemptAt != 0 || paused.RefreshAt != 0 {
		t.Fatalf("paused publication retained a deadline: %+v", paused)
	}
	if paused.State != before.State || paused.Outcome != before.Outcome || paused.GatewayRequestID != before.GatewayRequestID ||
		paused.ExecutionUpdatedAt != before.ExecutionUpdatedAt || paused.ExecutionFinishedAt != before.ExecutionFinishedAt ||
		paused.ProgressAttempts != before.ProgressAttempts || paused.Revision != before.Revision || paused.SentRevision != before.SentRevision ||
		paused.SlackTS != before.SlackTS || paused.FirstSentAt != before.FirstSentAt || paused.LastSentAt != before.LastSentAt {
		t.Fatal("pausing status changed execution facts or invented a Slack acknowledgement")
	}
	return paused
}

func TestDeliveryStatus038PausesExistingBlockedPublicationAcrossRecovery(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			for _, tc := range []struct {
				name, state string
				dirty       bool
				recover     bool
			}{
				{name: "acknowledged_heartbeat", state: "ready"},
				{name: "unacknowledged_revision", state: "ready", dirty: true},
				{name: "interrupted_update", state: "sending", dirty: true, recover: true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					ctx := context.Background()
					root, db := sharedFixture(t, driver)
					integration := storetest.RegisterDefault(t, root)
					now := time.Now().UTC().Truncate(time.Millisecond)
					first := storetest.Message("status038-first", "380.000001", "alice")
					store, earlier := delivery038Complete(t, root, integration, first, true,
						gateway.ReplyPart{Text: "earlier first part", Format: gateway.ReplyPlain},
						gateway.ReplyPart{Text: "earlier second part", Format: gateway.ReplyPlain})
					part, err := store.ClaimDelivery(ctx)
					storetest.Must(t, err)
					if part == nil {
						t.Fatal("missing first outgoing part")
					}
					storetest.Must(t, store.DeliveryUnknown(ctx, part.ID))
					_, err = db.Exec("UPDATE gateway_job SET slack_progress_state='settled',slack_progress_phase='delivery_uncertain',slack_progress_message_id='380.000047' WHERE id=?", earlier.ID)
					storetest.Must(t, err)
					second := first
					second.EventID, second.MessageTS = "status038-second", "380.000002"
					store, job := delivery038Complete(t, root, integration, second, false,
						gateway.ReplyPart{Text: "second answer", Format: gateway.ReplyPlain})
					delivery038SeedStatus(t, db, job.ID, tc.state, tc.dirty, now)
					if tc.recover {
						storetest.Must(t, root.Recover(ctx))
					}
					before := closure024Job(t, root, job.ID)
					view, err := root.Status(ctx, 100)
					storetest.Must(t, err)
					outgoing := view.SlackOutgoingMessages
					if !discoveryFor(t, root, integration, now).Outbound.ProbeNow {
						t.Fatal("fixture did not expose the old delivery heartbeat")
					}
					sender := &delivery038Sender{}
					worker := delivery038Worker(store, sender, &now)
					delivery038Step(t, worker, "urgent", false)
					paused := delivery038AssertPaused(t, root, before)
					clearWorkChanges(root)
					global, scoped := root.WorkRevision(0), root.WorkRevision(integration)
					for _, advance := range []time.Duration{time.Minute, time.Hour, 24 * time.Hour} {
						now = now.Add(advance)
						delivery038Step(t, worker, "urgent", false)
						delivery038Step(t, worker, "heartbeat", false)
						work := discoveryFor(t, root, integration, now)
						if work.Outbound.ProbeNow || !work.Outbound.NextAt.IsZero() {
							t.Fatalf("paused status remained scheduled: %+v", work.Outbound)
						}
						if got := closure024Job(t, root, job.ID); !reflect.DeepEqual(got, paused) {
							t.Fatalf("unchanged delivery kept mutating status: before=%+v after=%+v", paused, got)
						}
						assertNoWorkChange(t, root, integration, global, scoped)
					}
					if len(sender.statuses) != 0 {
						t.Fatal("pausing or revisiting delivery status called Slack")
					}
					view, err = root.Status(ctx, 100)
					storetest.Must(t, err)
					if !reflect.DeepEqual(view.SlackOutgoingMessages, outgoing) {
						t.Fatal("status-only pause changed stored responses or send attempts")
					}
					var result string
					storetest.Must(t, db.QueryRow("SELECT gateway_execution_result_text FROM gateway_job WHERE id=?", job.ID).Scan(&result))
					if result != "preserved backend result" {
						t.Fatal("status-only pause discarded the backend result")
					}
				})
			}
		})
	}
}

func TestDeliveryStatus038ActualReceiptsResumeFinalPublication(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			for _, outcome := range []string{"delivered", "delivery_unknown"} {
				t.Run(outcome, func(t *testing.T) {
					ctx := context.Background()
					root, db := sharedFixture(t, driver)
					integration := storetest.RegisterDefault(t, root)
					now := time.Now().UTC().Truncate(time.Millisecond)
					message := storetest.Message("status038-receipt", "381.000001", "alice")
					store, job := delivery038Complete(t, root, integration, message, true,
						gateway.ReplyPart{Text: "first part", Format: gateway.ReplyPlain},
						gateway.ReplyPart{Text: "second part", Format: gateway.ReplyPlain})
					delivery038SeedStatus(t, db, job.ID, "ready", true, now)
					sender := &delivery038Sender{}
					worker := delivery038Worker(store, sender, &now)
					delivery038Step(t, worker, "urgent", false)
					part, err := store.ClaimDelivery(ctx)
					storetest.Must(t, err)
					if part == nil || part.Part != 0 {
						t.Fatalf("first part was not deliverable after status pause: %+v", part)
					}
					storetest.Must(t, store.Delivered(ctx, part.ID, "381.000010"))
					if state := closure024Job(t, root, job.ID); state.ProgressState != "settled" || state.Phase != "delivering" {
						t.Fatalf("partial delivery claimed full completion: %+v", state)
					}
					delivery038Step(t, worker, "urgent", false)
					part, err = store.ClaimDelivery(ctx)
					storetest.Must(t, err)
					if part == nil || part.Part != 1 {
						t.Fatalf("second part was not deliverable after status pause: %+v", part)
					}
					phase := "completed"
					if outcome == "delivery_unknown" {
						phase = "delivery_uncertain"
						storetest.Must(t, store.DeliveryUnknown(ctx, part.ID))
					} else {
						storetest.Must(t, store.Delivered(ctx, part.ID, "381.000011"))
					}
					if state := closure024Job(t, root, job.ID); state.ProgressState != "ready" || state.Phase != phase {
						t.Fatalf("real receipt failed to rearm the final status: %+v", state)
					}
					now = now.Add(time.Second)
					delivery038Step(t, worker, "urgent", true)
					if len(sender.statuses) != 1 || sender.statuses[0].Phase != phase || !sender.statuses[0].Terminal || sender.statuses[0].SlackTS != "380.000048" {
						t.Fatalf("receipt did not finalize the existing Slack status: %+v", sender.statuses)
					}
					if state := closure024Job(t, root, job.ID); state.ProgressState != "settled" || state.State != "completed" || state.Outcome != "completed" {
						t.Fatalf("receipt changed the completed backend execution: %+v", state)
					}
					now = now.Add(time.Hour)
					delivery038Step(t, worker, "heartbeat", false)
				})
			}
		})
	}
}

func TestDeliveryStatus038RunningHeartbeatRemainsActive(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			root, _ := sharedFixture(t, driver)
			integration := storetest.RegisterDefault(t, root)
			message := storetest.Message("status038-running", "382.000001", "alice")
			message.StatusMode = gateway.StatusMessage
			_, err := root.Scope(integration).Enqueue(ctx, message)
			storetest.Must(t, err)
			store := gateway.ForThread(root.Scope(integration), message.PhysicalThread())
			job, _ := closure024Start(t, store, true)
			now := time.Now().UTC().Truncate(time.Millisecond)
			storetest.Must(t, store.RecordObservation(ctx, job.ID, "running", now))
			sender := &delivery038Sender{}
			worker := delivery038Worker(store, sender, &now)
			delivery038Step(t, worker, "urgent", true)
			now = now.Add(11 * time.Second)
			delivery038Step(t, worker, "heartbeat", true)
			if len(sender.statuses) != 2 || sender.statuses[0].Phase != "running" || sender.statuses[1].Phase != "running" || sender.statuses[1].Terminal {
				t.Fatalf("minimal delivery pause disabled real running progress: %+v", sender.statuses)
			}
		})
	}
}
