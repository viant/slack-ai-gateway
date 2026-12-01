package datly_test

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/authstate"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storage"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func creationNotSentJob(t *testing.T, s storage.Store) (*gateway.GatewayJob, *gateway.ConversationBinding) {
	t.Helper()
	job := auth028Job(t, s, "create-not-sent", "alice", false)
	binding, err := s.BindJob(t.Context(), job.ID, gateway.Decision{Mode: "slack_user", PrincipalID: "subject-alice", OwnerID: "alice"})
	storetest.Must(t, err)
	storetest.Must(t, s.BeginCreate(t.Context(), binding.ID))
	return job, binding
}

func assertCreationDisposition(t *testing.T, db *sql.DB, jobID int64, bindingState, jobState, outcome string, notices int) {
	t.Helper()
	var actualBinding, actualJob, actualOutcome string
	var backend sql.NullString
	var submission sql.NullTime
	var actualNotices int
	storetest.Must(t, db.QueryRow("SELECT b.gateway_binding_state,b.backend_conversation_id,j.gateway_execution_state,j.gateway_execution_outcome,j.backend_submission_started_at FROM gateway_job j JOIN conversation_binding b ON b.id=j.conversation_binding_id WHERE j.id=?", jobID).Scan(&actualBinding, &backend, &actualJob, &actualOutcome, &submission))
	storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE job_id=?", jobID).Scan(&actualNotices))
	if actualBinding != bindingState || actualJob != jobState || actualOutcome != outcome || backend.Valid || submission.Valid || actualNotices != notices {
		t.Fatalf("unexpected creation disposition: binding=%s/%+v job=%s/%s submitted=%+v notices=%d", actualBinding, backend, actualJob, actualOutcome, submission, actualNotices)
	}
}

func TestUnsentCreationUserAuthenticationIsAtomic(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			for _, reason := range []string{"authentication_required", "authentication_unavailable"} {
				t.Run(reason, func(t *testing.T) {
					ctx := context.Background()
					s, db := auth028Fixture(t, driver)
					job, binding := creationNotSentJob(t, s)
					request := authstate.RequireRequest{JobID: job.ID, SlackUserID: "alice", Reason: reason, CreationNotSent: true, NoticeText: "Question was not submitted; use the existing sign-in flow."}
					if reason == "authentication_required" {
						// This fails after the conditional binding update. Native
						// transaction ownership must roll back the complete graph.
						if _, err := s.RequireUserAuth(ctx, request); !errors.Is(err, gateway.ErrConflict) {
							t.Fatalf("invalid invitation did not roll back: %v", err)
						}
						assertCreationDisposition(t, db, job.ID, "creating", "processing", "", 0)
						request.TicketHash, request.ExpiresAt = strings.Repeat("a", 64), time.Now().Add(time.Minute)
					}
					_, err := s.RequireUserAuth(ctx, request)
					storetest.Must(t, err)
					assertCreationDisposition(t, db, job.ID, "reserved", "completed", "not_submitted", 1)
					// A duplicate result cannot issue another notice or reset a
					// later creation; it is an already-terminal original question.
					_, err = s.RequireUserAuth(ctx, request)
					storetest.Must(t, err)
					storetest.Must(t, s.Recover(ctx))
					assertCreationDisposition(t, db, job.ID, "reserved", "completed", "not_submitted", 1)
					if next, err := s.ClaimJob(ctx); err != nil || next != nil {
						t.Fatalf("recovery replayed unsubmitted prompt: %+v %v", next, err)
					}
					followup := job.Message
					followup.EventID, followup.MessageTS, followup.Text = "after-create-login", "2.000001", "new question"
					_, err = s.Enqueue(ctx, followup)
					storetest.Must(t, err)
					next, err := s.ClaimJob(ctx)
					storetest.Must(t, err)
					if next == nil {
						t.Fatal("same-thread followup was blocked")
					}
					nextBinding, err := s.BindJob(ctx, next.ID, binding.Decision)
					storetest.Must(t, err)
					if nextBinding.ID != binding.ID || nextBinding.State != "reserved" {
						t.Fatalf("followup lost its open binding: %+v", nextBinding)
					}
					storetest.Must(t, s.BeginCreate(ctx, nextBinding.ID))
					storetest.Must(t, s.SetConversation(ctx, nextBinding.ID, "created-after-login"))
					storetest.Must(t, s.BeginQuery(ctx, next.ID))
				})
			}
		})
	}
}

func TestUnsentCreationSharedRejectReleasesOnlyCurrentCreation(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			for _, mode := range []string{"creating", "notice_conflict", "reserved", "ready", "submitted", "closed"} {
				t.Run(mode, func(t *testing.T) {
					ctx := context.Background()
					root, db := sharedFixture(t, driver)
					s := root.Scope(storetest.RegisterDefault(t, root))
					_, err := s.Enqueue(ctx, storetest.Message("shared-create", "shared-create-root", "alice"))
					storetest.Must(t, err)
					job, binding := closure024Start(t, s, false)
					if mode != "reserved" {
						storetest.Must(t, s.BeginCreate(ctx, binding.ID))
					}
					if mode == "ready" || mode == "submitted" {
						storetest.Must(t, s.SetConversation(ctx, binding.ID, "already-created"))
					}
					if mode == "submitted" {
						storetest.Must(t, s.BeginQuery(ctx, job.ID))
					}
					if mode == "closed" {
						_, err := s.CloseThread(ctx, job.ID, "creation_unknown")
						storetest.Must(t, err)
					}
					if mode == "notice_conflict" {
						now := time.Now().UTC().Truncate(time.Millisecond)
						// Force the existing native nested writer to fail after
						// releasing the binding, using its real uniqueness rule.
						_, err = db.Exec("INSERT INTO slack_outgoing_message (job_id,slack_message_index,slack_message_text,slack_message_kind,slack_delivery_state,created_at,updated_at) VALUES (?,0,'existing','response','pending',?,?)", job.ID, now, now)
						storetest.Must(t, err)
						if err = s.Reject(ctx, job.ID, gateway.CreationNotSubmittedReason); err == nil {
							t.Fatal("outbox conflict unexpectedly committed")
						}
						assertCreationDisposition(t, db, job.ID, "creating", "processing", "", 1)
						_, err = db.Exec("DELETE FROM slack_outgoing_message WHERE job_id=?", job.ID)
						storetest.Must(t, err)
					}
					err = s.Reject(ctx, job.ID, gateway.CreationNotSubmittedReason)
					if mode == "creating" || mode == "notice_conflict" {
						storetest.Must(t, err)
						assertCreationDisposition(t, db, job.ID, "reserved", "completed", "not_submitted", 1)
						storetest.Must(t, root.Recover(ctx))
						assertCreationDisposition(t, db, job.ID, "reserved", "completed", "not_submitted", 1)
						return
					}
					if mode != "closed" && !errors.Is(err, gateway.ErrConflict) {
						t.Fatalf("reset another operation's state: %v", err)
					}
					var state string
					var conversation sql.NullString
					storetest.Must(t, db.QueryRow("SELECT gateway_binding_state,backend_conversation_id FROM conversation_binding WHERE id=?", binding.ID).Scan(&state, &conversation))
					want := mode
					if mode == "submitted" {
						want = "ready"
					}
					if state != want || (mode == "ready" || mode == "submitted") && (!conversation.Valid || conversation.String != "already-created") {
						t.Fatalf("reset reopened or erased a known conversation: %s/%+v", state, conversation)
					}
				})
			}
		})
	}
}
