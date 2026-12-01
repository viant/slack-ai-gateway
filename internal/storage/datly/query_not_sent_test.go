package datly_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/authstate"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storage"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func queryNotSentStart(t *testing.T, s storage.Store, event, thread string, individual bool) (*gateway.GatewayJob, gateway.QueryNotSentProof) {
	t.Helper()
	ctx := context.Background()
	message := storetest.Message(event, thread, "alice")
	decision := gateway.Decision{Mode: "shared_channel", PrincipalID: "shared", OwnerID: "shared"}
	if individual {
		message.Surface, message.ChannelID = gateway.SurfaceDirectMessage, "Dalice"
		decision = gateway.Decision{Mode: "slack_user", PrincipalID: "subject-alice", OwnerID: "alice"}
	}
	_, err := s.Enqueue(ctx, message)
	storetest.Must(t, err)
	job, err := s.ClaimJob(ctx)
	storetest.Must(t, err)
	if job == nil || job.ClaimCount != 1 {
		t.Fatalf("fresh claim did not return its incremented fence: %+v", job)
	}
	binding, err := s.BindJob(ctx, job.ID, decision)
	storetest.Must(t, err)
	if binding.ConversationID == "" {
		storetest.Must(t, s.BeginCreate(ctx, binding.ID))
		storetest.Must(t, s.SetConversation(ctx, binding.ID, "known-backend-conversation"))
		binding, err = s.GetBinding(ctx, message.ThreadKey)
		storetest.Must(t, err)
	}
	storetest.Must(t, s.BeginQuery(ctx, job.ID))
	return job, gateway.QueryNotSentProof{JobID: job.ID, GatewayRequestID: job.GatewayRequestID, ClaimCount: job.ClaimCount,
		ConversationBindingID: binding.ID, ConversationID: binding.ConversationID, Decision: binding.Decision, ThreadKey: job.ThreadKey}
}

func assertQueryNotSubmitted(t *testing.T, db *sql.DB, id int64, state, reason string) {
	t.Helper()
	var gotState, gotReason, outcome string
	var submission, next, uncertain sql.NullTime
	var ready, attempts int
	storetest.Must(t, db.QueryRow("SELECT gateway_execution_state,gateway_execution_reason,gateway_execution_outcome,backend_submission_started_at,backend_next_poll_at,backend_poll_ready,backend_poll_attempts,backend_observation_uncertain_since FROM gateway_job WHERE id=?", id).Scan(&gotState, &gotReason, &outcome, &submission, &next, &ready, &attempts, &uncertain))
	if gotState != state || gotReason != reason || outcome != "not_submitted" || submission.Valid || next.Valid || uncertain.Valid || ready != 0 || attempts != 0 {
		t.Fatalf("Query was not atomically terminalized as unsubmitted: %s/%s/%s submission=%+v next=%+v uncertain=%+v poll=%d/%d", gotState, gotReason, outcome, submission, next, uncertain, ready, attempts)
	}
}

func TestQueryNotSentSharedPreservesHistoryAndReleasesQueue(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			for _, reason := range []string{"backend_unavailable", "backend_blocked", "policy_denied"} {
				t.Run(reason, func(t *testing.T) {
					ctx := context.Background()
					root, db := sharedFixture(t, driver)
					s := root.Scope(storetest.RegisterDefault(t, root))
					prior, _ := queryNotSentStart(t, s, "prior", "same-root", false)
					confirmed := time.Now().UTC().Truncate(time.Millisecond)
					storetest.Must(t, s.RecordObservation(ctx, prior.ID, "completed", confirmed))
					protocol := gateway.ProtocolSnapshot{Messages: json.RawMessage(`[{"id":"previous","role":"assistant","content":"prior answer"}]`), State: json.RawMessage(`{"previous":true}`)}
					storetest.Must(t, s.Complete(ctx, prior.ID, prior.GatewayRequestID, "prior answer", gateway.RenderText("prior answer"), protocol))
					job, proof := queryNotSentStart(t, s, "current", "same-root", false)
					before, err := s.GetBinding(ctx, job.ThreadKey)
					storetest.Must(t, err)
					// Same-claim uncertainty/poll bookkeeping is not evidence of a
					// submitted POST, and must not reject genuine unsent proof.
					storetest.Must(t, s.RecordObservation(ctx, job.ID, "unknown", confirmed))
					storetest.Must(t, s.SchedulePoll(ctx, job.ID, confirmed.Add(time.Hour)))
					queued := job.Message
					queued.EventID, queued.MessageTS, queued.Text = "queued", "3.000001", "next question"
					_, err = s.Enqueue(ctx, queued)
					storetest.Must(t, err)
					if next, err := s.ClaimJob(ctx); err != nil || next != nil {
						t.Fatalf("fixture queue was not blocked behind provisional Query: %+v %v", next, err)
					}
					storetest.Must(t, s.RejectUnsubmittedQuery(ctx, proof, reason))
					state := "completed"
					if reason == "policy_denied" {
						state = "rejected"
					}
					assertQueryNotSubmitted(t, db, job.ID, state, reason)
					after, err := s.GetBinding(ctx, job.ThreadKey)
					storetest.Must(t, err)
					if !reflect.DeepEqual(before, after) {
						t.Fatalf("unsent Query altered ready conversation/history: before=%+v after=%+v", before, after)
					}
					var oldState, oldOutcome, oldObserved, oldResult string
					var oldAt sql.NullTime
					storetest.Must(t, db.QueryRow("SELECT gateway_execution_state,gateway_execution_outcome,backend_observed_state,backend_observed_at,gateway_execution_result_text FROM gateway_job WHERE id=?", prior.ID).Scan(&oldState, &oldOutcome, &oldObserved, &oldAt, &oldResult))
					if oldState != "completed" || oldOutcome != "completed" || oldObserved != "completed" || !oldAt.Valid || !oldAt.Time.Equal(confirmed) || oldResult != "prior answer" {
						t.Fatal("clearing the current provisional marker damaged previous backend history")
					}
					storetest.Must(t, root.Recover(ctx))
					next, err := s.ClaimJob(ctx)
					storetest.Must(t, err)
					if next == nil || next.EventID != queued.EventID || next.ClaimCount != 1 {
						t.Fatalf("cleanup replayed original or left queue blocked: %+v", next)
					}
				})
			}
		})
	}
}

func TestQueryNotSentAuthenticationResetIsAtomic(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			for _, mode := range []string{"required", "unavailable", "same_claim_bookkeeping", "callback_winner"} {
				t.Run(mode, func(t *testing.T) {
					ctx := context.Background()
					s, db := auth028Fixture(t, driver)
					var attempt *authstate.Attempt
					if mode == "callback_winner" {
						first := auth028Job(t, s, "login-first", "alice", false)
						attempt = auth028Require(t, s, first, "a")
						attempt = auth028Exchange(t, s, attempt, "b")
					}
					job, proof := queryNotSentStart(t, s, "query-not-sent", "query-root", true)
					before, err := s.GetBinding(ctx, job.ThreadKey)
					storetest.Must(t, err)
					request := authstate.RequireRequest{JobID: job.ID, SlackUserID: "alice", Reason: "authentication_unavailable", NoticeText: "Question was not submitted. Try again later.", QueryNotSent: &proof}
					if mode == "required" || mode == "callback_winner" {
						request.Reason = "authentication_required"
						request.NoticeText = "Question was not submitted. Sign in, then send it again."
					}
					if mode == "required" {
						// Ticket validation follows the partial reset. A failure
						// must roll both native sparse writes back together.
						if _, err = s.RequireUserAuth(ctx, request); !errors.Is(err, gateway.ErrConflict) {
							t.Fatalf("invalid invitation did not fail: %v", err)
						}
						var submitted sql.NullTime
						var state string
						storetest.Must(t, db.QueryRow("SELECT backend_submission_started_at,gateway_execution_state FROM gateway_job WHERE id=?", job.ID).Scan(&submitted, &state))
						if !submitted.Valid || state != "querying" {
							t.Fatal("authentication failure committed a partial submission reset")
						}
						request.TicketHash, request.ExpiresAt = strings.Repeat("c", 64), time.Now().Add(time.Minute)
					}
					if mode == "same_claim_bookkeeping" || mode == "callback_winner" {
						_, err = s.RequireUserAuth(ctx, authstate.RequireRequest{JobID: job.ID, SlackUserID: "alice", Reason: "authentication_unavailable", NoticeText: "Old observation notice for an existing request."})
						storetest.Must(t, err)
					}
					if mode == "callback_winner" {
						storetest.Must(t, s.FinishLogin(ctx, attempt.ID, attempt.SessionRevision, "subject-alice", "new-native-session", "Slack Alice"))
					}
					_, err = s.RequireUserAuth(ctx, request)
					storetest.Must(t, err)
					reason := request.Reason
					if mode == "callback_winner" {
						reason = "authentication_completed"
					}
					assertQueryNotSubmitted(t, db, job.ID, "completed", reason)
					after, err := s.GetBinding(ctx, job.ThreadKey)
					storetest.Must(t, err)
					if !reflect.DeepEqual(before, after) {
						t.Fatal("personal auth reset changed the ready binding")
					}
					var notice string
					storetest.Must(t, db.QueryRow("SELECT slack_message_text FROM slack_outgoing_message WHERE job_id=? AND slack_delivery_state='pending' ORDER BY id DESC LIMIT 1", job.ID).Scan(&notice))
					if !strings.Contains(notice, "not submitted") || strings.Contains(notice, "existing request") {
						t.Fatalf("terminal authentication notice still claims an existing execution: %q", notice)
					}
					if mode == "same_claim_bookkeeping" || mode == "callback_winner" {
						var state string
						storetest.Must(t, db.QueryRow("SELECT slack_delivery_state FROM slack_outgoing_message WHERE job_id=? AND slack_message_text='Old observation notice for an existing request.'", job.ID).Scan(&state))
						if state != "failed" {
							t.Fatal("proven-unsent cleanup retained a pending misleading observation notice")
						}
					}
					storetest.Must(t, s.Recover(ctx))
					if next, err := s.ClaimJob(ctx); err != nil || next != nil {
						t.Fatalf("auth recovery replayed an unsent question: %+v %v", next, err)
					}
				})
			}
		})
	}
}

func TestQueryNotSentFencesRejectStaleOrAcceptedWork(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			for _, path := range []string{"reject", "authentication"} {
				t.Run(path, func(t *testing.T) {
					for _, changed := range []string{"request", "claim", "binding", "conversation", "thread", "decision", "observed", "terminal", "closed", "recovered"} {
						t.Run(changed, func(t *testing.T) {
							ctx := context.Background()
							s, db := auth028Fixture(t, driver)
							job, proof := queryNotSentStart(t, s, "fenced", "fenced-root", true)
							switch changed {
							case "request":
								proof.GatewayRequestID = "another-request"
							case "claim":
								storetest.Must(t, s.SchedulePoll(ctx, job.ID, time.Now()))
								next, err := s.ClaimJob(ctx)
								storetest.Must(t, err)
								if next == nil || next.ClaimCount != job.ClaimCount+1 {
									t.Fatalf("reconciliation did not advance the claim fence: %+v", next)
								}
							case "binding":
								proof.ConversationBindingID++
							case "conversation":
								proof.ConversationID = "another-backend-conversation"
							case "thread":
								proof.RootTS = "another-root"
							case "decision":
								proof.PrincipalID = "another-account"
							case "observed":
								storetest.Must(t, s.RecordObservation(ctx, job.ID, "running", time.Now()))
							case "terminal":
								storetest.Must(t, s.Complete(ctx, job.ID, job.GatewayRequestID, "accepted answer", gateway.RenderText("accepted answer")))
							case "closed":
								_, err := s.CloseThread(ctx, job.ID, "reconciliation_deadline")
								storetest.Must(t, err)
							case "recovered":
								storetest.Must(t, s.Recover(ctx))
								next, err := s.ClaimJob(ctx)
								storetest.Must(t, err)
								if next == nil || next.ClaimCount != job.ClaimCount+1 || next.BackendSubmissionStartedAt.IsZero() {
									t.Fatalf("recovery lost the original provisional attempt: %+v", next)
								}
							}
							before, err := s.Status(ctx, 100)
							storetest.Must(t, err)
							if path == "reject" {
								err = s.RejectUnsubmittedQuery(ctx, proof, "backend_unavailable")
							} else {
								_, err = s.RequireUserAuth(ctx, authstate.RequireRequest{JobID: job.ID, SlackUserID: "alice", Reason: "authentication_unavailable", NoticeText: "must not be persisted", QueryNotSent: &proof})
							}
							if !errors.Is(err, gateway.ErrConflict) {
								t.Fatalf("stale/accepted proof was not rejected: %v", err)
							}
							after, err := s.Status(ctx, 100)
							storetest.Must(t, err)
							if !reflect.DeepEqual(before, after) {
								t.Fatal("rejected proof changed current work, binding or publication")
							}
							var submission sql.NullTime
							storetest.Must(t, db.QueryRow("SELECT backend_submission_started_at FROM gateway_job WHERE id=?", job.ID).Scan(&submission))
							if !submission.Valid {
								t.Fatal("stale proof cleared an existing submission marker")
							}
						})
					}
				})
			}
		})
	}
}

func TestQueryNotSentSharedNoticeFailureRollsBackResetAndRetirement(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			s, db := auth028Fixture(t, driver)
			job, proof := queryNotSentStart(t, s, "notice-rollback", "notice-root", true)
			_, err := s.RequireUserAuth(ctx, authstate.RequireRequest{JobID: job.ID, SlackUserID: "alice", Reason: "authentication_unavailable", NoticeText: "existing request notice"})
			storetest.Must(t, err)
			now := time.Now().UTC().Truncate(time.Millisecond)
			for index, state := range map[int]string{-10: "sending", -11: "delivery_unknown", -12: "delivered", 0: "pending"} {
				kind := gateway.DeliveryAuthenticationNotice
				if index == 0 {
					kind = gateway.DeliveryResponse // force the real unique job/part rule
				}
				_, err := db.Exec("INSERT INTO slack_outgoing_message (job_id,slack_message_index,slack_message_text,slack_message_kind,slack_delivery_state,slack_message_id,created_at,updated_at) VALUES (?,?,'kept receipt',?,?,?, ?,?)", job.ID, index, kind, state, "kept-message", now, now)
				storetest.Must(t, err)
			}
			before, err := s.Status(ctx, 100)
			storetest.Must(t, err)
			if err := s.RejectUnsubmittedQuery(ctx, proof, "backend_unavailable"); err == nil {
				t.Fatal("outbox conflict unexpectedly committed")
			}
			after, err := s.Status(ctx, 100)
			storetest.Must(t, err)
			if !reflect.DeepEqual(before, after) {
				t.Fatal("outbox failure partially committed reset or notice retirement")
			}
			_, err = db.Exec("DELETE FROM slack_outgoing_message WHERE job_id=? AND slack_message_index=0", job.ID)
			storetest.Must(t, err)
			storetest.Must(t, s.RejectUnsubmittedQuery(ctx, proof, "backend_unavailable"))
			assertQueryNotSubmitted(t, db, job.ID, "completed", "backend_unavailable")
			for index, want := range map[int]string{-1: "failed", -10: "sending", -11: "delivery_unknown", -12: "delivered", 0: "pending"} {
				var got string
				storetest.Must(t, db.QueryRow("SELECT slack_delivery_state FROM slack_outgoing_message WHERE job_id=? AND slack_message_index=?", job.ID, index).Scan(&got))
				if got != want {
					t.Fatalf("receipt %d changed from the wrong disposition: got=%s want=%s", index, got, want)
				}
			}
		})
	}
}
