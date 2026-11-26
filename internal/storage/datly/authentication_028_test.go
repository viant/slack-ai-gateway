package datly_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/authstate"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storage"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func auth028Fixture(t *testing.T, driver string) (storage.Store, *sql.DB) {
	t.Helper()
	root, db := sharedFixture(t, driver)
	v := storetest.DefaultIntegration()
	v.Name = "individual"
	v.PrincipalID = ""
	v.IdentityMode = "slack_user"
	registerNativeIntegrations(t, root, &v)
	return root.Scope(v.ID), db
}
func auth028Job(t *testing.T, s storage.Store, event, user string, started bool) *gateway.GatewayJob {
	t.Helper()
	ctx := context.Background()
	m := storetest.Message(event, event, user)
	m.Surface = gateway.SurfaceDirectMessage
	m.ChannelID = "D" + user
	_, err := s.Enqueue(ctx, m)
	auth028Must(t, err)
	j, err := s.ClaimJob(ctx)
	auth028Must(t, err)
	if j == nil {
		t.Fatal("missing claimed user job")
	}
	if started {
		b, err := s.BindJob(ctx, j.ID, gateway.Decision{Mode: "slack_user", PrincipalID: "subject-" + user, OwnerID: user})
		auth028Must(t, err)
		storetest.Must(t, s.BeginCreate(ctx, b.ID))
		storetest.Must(t, s.SetConversation(ctx, b.ID, "conversation-"+event))
		storetest.Must(t, s.BeginQuery(ctx, j.ID))
	}
	return j
}
func auth028Require(t *testing.T, s storage.Store, j *gateway.GatewayJob, letter string) *authstate.Attempt {
	t.Helper()
	a, err := s.RequireUserAuth(context.Background(), authstate.RequireRequest{JobID: j.ID, SlackUserID: j.AuthorID, TicketHash: strings.Repeat(letter, 64), NoticeText: "Sign in using a private fixture link", ExpiresAt: time.Now().Add(10 * time.Minute)})
	auth028Must(t, err)
	if a == nil || a.Attempt == nil {
		t.Fatal("missing durable login attempt")
	}
	return a.Attempt
}
func auth028Exchange(t *testing.T, s storage.Store, a *authstate.Attempt, letter string) *authstate.Attempt {
	t.Helper()
	ctx := context.Background()
	browser := strings.Repeat(letter, 64)
	claimed, err := s.ClaimLogin(ctx, a.ID, browser)
	auth028Must(t, err)
	if claimed.State != "starting" {
		t.Fatal("claim did not consume start")
	}
	state := strings.Repeat("f", 64)
	storetest.Must(t, s.SetLoginState(ctx, a.ID, browser, state))
	consumed, err := s.ConsumeLogin(ctx, state, browser)
	auth028Must(t, err)
	if consumed.State != "exchanging" {
		t.Fatal("callback was not consumed")
	}
	return consumed
}

func TestAuthentication028DurableLifecycle(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			s, db := auth028Fixture(t, driver)
			j := auth028Job(t, s, "login-first", "alice", false)
			a := auth028Require(t, s, j, "a")
			var state, outcome, reason string
			var binding sql.NullInt64
			storetest.Must(t, db.QueryRow("SELECT gateway_execution_state,gateway_execution_outcome,gateway_execution_reason,conversation_binding_id FROM gateway_job WHERE id=?", j.ID).Scan(&state, &outcome, &reason, &binding))
			if state != "completed" || outcome != "not_submitted" || reason != "authentication_required" || binding.Valid {
				t.Fatalf("unauthenticated job entered execution: %s/%s/%s/%v", state, outcome, reason, binding)
			}
			d, err := s.ClaimDelivery(ctx)
			auth028Must(t, err)
			if d == nil || d.Part >= 0 || d.Kind != "authentication_notice" || d.Format != gateway.ReplyMarkdown {
				t.Fatalf("missing independent auth notice: %+v", d)
			}
			storetest.Must(t, s.Delivered(ctx, d.ID, "280.000001"))
			// Browser callbacks use scoped metadata commands while the normal
			// physical-thread executors are active.
			s.(interface{ StartThreadOwnership() }).StartThreadOwnership()
			looked, err := s.LoginAttempt(ctx, authstate.Selector{TicketHash: a.TicketHash})
			auth028Must(t, err)
			if looked == nil || looked.Session.SlackUserID != "alice" || looked.SessionID != a.SessionID {
				t.Fatal("attempt did not retain account linkage")
			}
			a = auth028Exchange(t, s, a, "b")
			if _, err = s.ConsumeLogin(ctx, strings.Repeat("f", 64), strings.Repeat("b", 64)); !errors.Is(err, authstate.ErrInvalidAttempt) {
				t.Fatalf("callback replay allowed: %v", err)
			}
			if err = s.FinishLogin(ctx, a.ID, a.SessionRevision+1, "subject-alice", "raw-native-session-id", "Slack Alice"); !errors.Is(err, authstate.ErrInvalidAttempt) {
				t.Fatalf("stale session revision accepted: %v", err)
			}
			storetest.Must(t, s.FinishLogin(ctx, a.ID, a.SessionRevision, "subject-alice", "raw-native-session-id", "Slack Alice"))
			session, err := s.UserSession(ctx, "alice")
			auth028Must(t, err)
			if session == nil || session.State != "ready" || session.Revision != a.SessionRevision+1 || session.PrincipalID != "subject-alice" || session.SessionValue != "raw-native-session-id" || session.SlackUserDisplayName != "Slack Alice" {
				t.Fatalf("session not saved atomically: %+v", session)
			}
			if err = s.FinishLogin(ctx, a.ID, a.SessionRevision, "subject-bob", "other", "Stale Name"); !errors.Is(err, authstate.ErrInvalidAttempt) {
				t.Fatalf("completed callback replaced user: %v", err)
			}
			unchanged, err := s.UserSession(ctx, "alice")
			auth028Must(t, err)
			if unchanged.SlackUserDisplayName != "Slack Alice" {
				t.Fatal("stale callback replaced Slack profile metadata")
			}
			// Check redaction while a usable raw credential is still persisted.
			view, err := s.Status(ctx, 100)
			auth028Must(t, err)
			encoded, err := json.Marshal(view)
			auth028Must(t, err)
			if strings.Contains(string(encoded), "raw-native-session-id") || strings.Contains(string(encoded), strings.Repeat("a", 64)) {
				t.Fatal("operator status exposed session/link secret")
			}
			storetest.Must(t, s.MarkSessionRequired(ctx, session.ID, session.Revision))
			storetest.Must(t, s.MarkSessionRequired(ctx, session.ID, session.Revision))
			required, err := s.UserSession(ctx, "alice")
			auth028Must(t, err)
			if required.State != "required" || required.PrincipalID != "subject-alice" || required.SessionValue != "" || required.Revision != session.Revision+1 {
				t.Fatalf("required session lost principal or incremented twice: %+v", required)
			}
		})
	}
}

func TestAuthentication028IdentityModeAndBindingChecks(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			root, db := sharedFixture(t, driver)
			identity := storetest.DefaultIntegration()
			registerNativeIntegrations(t, root, &identity)
			oldID := identity.ID
			identity.IdentityMode, identity.PrincipalID = "slack_user", ""
			registerNativeIntegrations(t, root, &identity)
			if identity.ID == oldID {
				t.Fatal("identity mode change reused shared assignment")
			}
			s := root.Scope(identity.ID)
			j := auth028Job(t, s, "identity-check", "alice", true)
			auth028Must(t, s.CheckRunBindings(ctx, storetest.Route("A", "T", "Dalice"), ""))
			_, err := db.Exec("UPDATE conversation_binding SET gateway_binding_owner_id='bob' WHERE id=(SELECT conversation_binding_id FROM gateway_job WHERE id=?)", j.ID)
			auth028Must(t, err)
			if err = s.CheckRunBindings(ctx, storetest.Route("A", "T", "Dalice"), ""); err == nil {
				t.Fatal("binding owner differs from durable Slack author")
			}
			if _, err = root.Scope(oldID).UserSession(ctx, "alice"); err == nil {
				t.Fatal("retired assignment admitted browser metadata")
			}
		})
	}
}

func TestAuthentication028RunningWorkAndNoticeDeduplication(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			s, db := auth028Fixture(t, driver)
			j := auth028Job(t, s, "existing-run", "alice", true)
			a := auth028Require(t, s, j, "a")
			var since time.Time
			var submitted time.Time
			var requestID string
			storetest.Must(t, db.QueryRow("SELECT backend_observation_uncertain_since,backend_submission_started_at,gateway_request_id FROM gateway_job WHERE id=?", j.ID).Scan(&since, &submitted, &requestID))
			if requestID != j.GatewayRequestID || submitted.IsZero() {
				t.Fatal("auth loss changed submission identity")
			}
			_, err := db.Exec("UPDATE gateway_job SET backend_next_poll_at=NULL WHERE id=?", j.ID)
			auth028Must(t, err)
			again, err := s.ClaimJob(ctx)
			auth028Must(t, err)
			if again == nil {
				t.Fatal("auth-waiting work cannot be retried")
			}
			duplicate, err := s.RequireUserAuth(ctx, authstate.RequireRequest{JobID: j.ID, SlackUserID: "alice", TicketHash: strings.Repeat("c", 64), NoticeText: "duplicate must not publish", ExpiresAt: time.Now().Add(time.Minute)})
			auth028Must(t, err)
			if duplicate != nil {
				t.Fatal("same episode created a second login attempt")
			}
			var count int
			var after time.Time
			storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE job_id=?", j.ID).Scan(&count))
			storetest.Must(t, db.QueryRow("SELECT backend_observation_uncertain_since FROM gateway_job WHERE id=?", j.ID).Scan(&after))
			if count != 1 || !since.Equal(after) {
				t.Fatal("retry duplicated notice or restarted uncertainty")
			}
			a = auth028Exchange(t, s, a, "b")
			storetest.Must(t, s.FinishLogin(ctx, a.ID, a.SessionRevision, "subject-alice", "protected", ""))
			storetest.Must(t, s.RecordObservation(ctx, j.ID, "completed", time.Now()))
			storetest.Must(t, s.Complete(ctx, j.ID, j.GatewayRequestID, "answer", []gateway.ReplyPart{{Text: "answer", Format: gateway.ReplyPlain}}))
			storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE job_id=?", j.ID).Scan(&count))
			if count != 2 {
				t.Fatal("answer replaced the independent authentication notice")
			}
			var state, reason string
			storetest.Must(t, db.QueryRow("SELECT gateway_execution_state,gateway_execution_reason FROM gateway_job WHERE id=?", j.ID).Scan(&state, &reason))
			if state != "completed" || reason != "" {
				t.Fatalf("execution did not settle after authentication: %s/%s", state, reason)
			}
		})
	}
}

func TestAuthentication028StartedWorkRenewsUnusableLoginAttempt(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		for _, tc := range []struct{ attempt, delivery string }{
			{"expired", "pending"}, {"failed", "sending"},
			{"expired", "delivery_unknown"}, {"failed", "delivered"},
		} {
			t.Run(driver+"/"+tc.attempt+"/"+tc.delivery, func(t *testing.T) {
				ctx := context.Background()
				s, db := auth028Fixture(t, driver)
				j := auth028Job(t, s, "renew-login", "alice", true)
				old := auth028Require(t, s, j, "a")
				var since, submitted time.Time
				var requestID string
				storetest.Must(t, db.QueryRow("SELECT backend_observation_uncertain_since,backend_submission_started_at,gateway_request_id FROM gateway_job WHERE id=?", j.ID).Scan(&since, &submitted, &requestID))
				_, err := db.Exec("UPDATE slack_outgoing_message SET slack_delivery_state=? WHERE job_id=?", tc.delivery, j.ID)
				auth028Must(t, err)
				if tc.attempt == "expired" {
					_, err = db.Exec("UPDATE backend_login_attempt SET expires_at=? WHERE id=?", time.Now().UTC().Add(-time.Minute), old.ID)
					auth028Must(t, err)
				} else {
					storetest.Must(t, s.FailLogin(ctx, old.ID))
				}
				// Reconciliation claims existing work; no new prompt or query is
				// created. Simultaneous retries still publish only one replacement.
				_, err = db.Exec("UPDATE gateway_job SET backend_next_poll_at=NULL WHERE id=?", j.ID)
				auth028Must(t, err)
				again, err := s.ClaimJob(ctx)
				auth028Must(t, err)
				if again == nil || again.ID != j.ID {
					t.Fatal("existing job was not reconciled")
				}
				type result struct {
					attempt *authstate.Attempt
					err     error
				}
				results := make(chan result, 2)
				for _, letter := range []string{"c", "d"} {
					go func(letter string) {
						a, err := s.RequireUserAuth(ctx, authstate.RequireRequest{JobID: j.ID, SlackUserID: "alice", TicketHash: strings.Repeat(letter, 64), NoticeText: "Replacement private sign-in link", ExpiresAt: time.Now().Add(10 * time.Minute)})
						var attempt *authstate.Attempt
						if a != nil {
							attempt = a.Attempt
						}
						results <- result{attempt, err}
					}(letter)
				}
				var replacement *authstate.Attempt
				for range 2 {
					r := <-results
					auth028Must(t, r.err)
					if r.attempt != nil {
						if replacement != nil {
							t.Fatal("concurrent reconciliation created repeated replacements")
						}
						replacement = r.attempt
					}
				}
				if replacement == nil || replacement.ID == old.ID || replacement.State != "pending" {
					t.Fatal("unusable sign-in attempt was not replaced")
				}
				var count int
				storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM backend_login_attempt WHERE job_id=?", j.ID).Scan(&count))
				if count != 2 {
					t.Fatalf("login attempt count=%d", count)
				}
				var oldDelivery string
				storetest.Must(t, db.QueryRow("SELECT slack_delivery_state FROM slack_outgoing_message WHERE job_id=? AND slack_message_index=-1", j.ID).Scan(&oldDelivery))
				wantOld := tc.delivery
				if wantOld == "pending" {
					wantOld = "failed"
				}
				if oldDelivery != wantOld {
					t.Fatalf("old delivery changed incorrectly: %s, want %s", oldDelivery, wantOld)
				}
				storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE job_id=? AND slack_message_kind='authentication_notice' AND slack_delivery_state='pending' AND slack_message_index=-2", j.ID).Scan(&count))
				if count != 1 {
					t.Fatal("replacement did not retain an independent durable notice")
				}
				var afterSince, afterSubmitted time.Time
				var afterRequest, state string
				storetest.Must(t, db.QueryRow("SELECT backend_observation_uncertain_since,backend_submission_started_at,gateway_request_id,gateway_execution_state FROM gateway_job WHERE id=?", j.ID).Scan(&afterSince, &afterSubmitted, &afterRequest, &state))
				if !since.Equal(afterSince) || !submitted.Equal(afterSubmitted) || requestID != afterRequest || state != "querying" {
					t.Fatal("renewal changed submission identity or extended the uncertainty budget")
				}
			})
		}
	}
}

func TestAuthentication028TerminalUnsubmittedJobDoesNotRenewLogin(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			s, db := auth028Fixture(t, driver)
			j := auth028Job(t, s, "not-submitted", "alice", false)
			a := auth028Require(t, s, j, "a")
			storetest.Must(t, s.FailLogin(ctx, a.ID))
			replacement, err := s.RequireUserAuth(ctx, authstate.RequireRequest{JobID: j.ID, SlackUserID: "alice", TicketHash: strings.Repeat("c", 64), NoticeText: "Must not be published", ExpiresAt: time.Now().Add(time.Minute)})
			auth028Must(t, err)
			if replacement != nil {
				t.Fatal("terminal unsubmitted job created a replacement")
			}
			var count int
			storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM backend_login_attempt WHERE job_id=?", j.ID).Scan(&count))
			if count != 1 {
				t.Fatal("terminal job changed during authentication retry")
			}
		})
	}
}

func TestAuthentication028IsolationExpiryAndConcurrentClaim(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			s, db := auth028Fixture(t, driver)
			j := auth028Job(t, s, "isolated", "alice", false)
			a := auth028Require(t, s, j, "a")
			var wg sync.WaitGroup
			errs := make(chan error, 2)
			for range 2 {
				wg.Add(1)
				go func() { defer wg.Done(); _, err := s.ClaimLogin(ctx, a.ID, strings.Repeat("b", 64)); errs <- err }()
			}
			wg.Wait()
			close(errs)
			success, invalid := 0, 0
			for err := range errs {
				if err == nil {
					success++
				} else if errors.Is(err, authstate.ErrInvalidAttempt) {
					invalid++
				} else {
					t.Fatal(err)
				}
			}
			if success != 1 || invalid != 1 {
				t.Fatalf("claim winners=%d invalid=%d", success, invalid)
			}
			if err := s.SetLoginState(ctx, a.ID, strings.Repeat("c", 64), strings.Repeat("d", 64)); !errors.Is(err, authstate.ErrInvalidAttempt) {
				t.Fatalf("another browser took the login: %v", err)
			}
			_, err := db.Exec("UPDATE backend_login_attempt SET expires_at=? WHERE id=?", time.Now().Add(-time.Minute), a.ID)
			auth028Must(t, err)
			if err = s.SetLoginState(ctx, a.ID, strings.Repeat("b", 64), strings.Repeat("d", 64)); !errors.Is(err, authstate.ErrInvalidAttempt) {
				t.Fatalf("expired attempt accepted: %v", err)
			}
			storetest.Must(t, s.FailLogin(ctx, a.ID))
			looked, err := s.LoginAttempt(ctx, authstate.Selector{TicketHash: a.TicketHash})
			auth028Must(t, err)
			if looked.State != "failed" {
				t.Fatal("attempt not failed")
			}
		})
	}
}

func TestAuthentication028TemporaryUnavailableDoesNotEraseLink(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			s, db := auth028Fixture(t, driver)
			j := auth028Job(t, s, "preserve", "alice", false)
			a, err := s.RequireUserAuth(ctx, authstate.RequireRequest{JobID: j.ID, SlackUserID: "alice", Reason: "authentication_unavailable", NoticeText: "Temporarily unavailable; question not submitted."})
			auth028Must(t, err)
			if a != nil {
				t.Fatal("transient failure initiated login")
			}
			notice, err := s.ClaimDelivery(ctx)
			auth028Must(t, err)
			if notice == nil || notice.Format != gateway.ReplyPlain {
				t.Fatal("temporary unavailability notice must remain plain text")
			}
			for _, table := range []string{"backend_user_session", "backend_login_attempt"} {
				var n int
				storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM "+table).Scan(&n))
				if n != 0 {
					t.Fatal("transient failure altered credential state")
				}
			}
		})
	}
}

func TestAuthentication028SameThreadAfterLoginDoesNotRemainSuspended(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			for _, mode := range []gateway.StatusMode{gateway.StatusMessage, gateway.StatusHybrid, gateway.StatusAgentSession} {
				t.Run(string(mode), func(t *testing.T) {
					ctx := context.Background()
					s, _ := auth028Fixture(t, driver)
					message := storetest.Message("auth-first", "280.000001", "alice")
					message.Surface, message.ChannelID, message.StatusMode = gateway.SurfaceDirectMessage, "Dalice", mode
					_, err := s.Enqueue(ctx, message)
					auth028Must(t, err)
					first, err := s.ClaimJob(ctx)
					auth028Must(t, err)
					auth028Require(t, s, first, "a")
					notice, err := s.ClaimDelivery(ctx)
					auth028Must(t, err)
					if notice == nil || notice.Kind != gateway.DeliveryAuthenticationNotice {
						t.Fatal("missing login notice")
					}
					auth028Must(t, s.Delivered(ctx, notice.ID, "280.000010"))
					for range 4 {
						p, err := s.ClaimStatus(ctx, time.Now(), "urgent")
						auth028Must(t, err)
						if p == nil {
							break
						}
						progress027Finish(t, s, p, time.Now())
					}
					message.EventID, message.MessageTS = "after-login", "280.000011"
					_, err = s.Enqueue(ctx, message)
					auth028Must(t, err)
					job, err := s.ClaimJob(ctx)
					auth028Must(t, err)
					if job == nil {
						t.Fatal("completed auth-required question blocked continuation")
					}
					binding, err := s.BindJob(ctx, job.ID, gateway.Decision{Mode: "slack_user", PrincipalID: "subject-alice", OwnerID: "alice"})
					auth028Must(t, err)
					auth028Must(t, s.BeginCreate(ctx, binding.ID))
					auth028Must(t, s.SetConversation(ctx, binding.ID, "new-after-login"))
					auth028Must(t, s.BeginQuery(ctx, job.ID))
					auth028Must(t, s.RecordObservation(ctx, job.ID, "running", time.Now()))
					seenProcessing := false
					for range 4 {
						p, err := s.ClaimStatus(ctx, time.Now(), "urgent")
						auth028Must(t, err)
						if p == nil {
							break
						}
						if p.Target == gateway.StatusTargetAgentSession {
							if p.SessionState != "processing" {
								t.Fatalf("old login state blocked healthy work: %+v", p)
							}
							seenProcessing = true
						} else if p.Phase == "authentication_required" || p.Phase == "authentication_unavailable" {
							t.Fatalf("old login phase leaked to new question: %+v", p)
						}
						progress027Finish(t, s, p, time.Now())
					}
					if mode != gateway.StatusMessage && !seenProcessing {
						t.Fatal("healthy native work was never processing")
					}
					auth028Must(t, s.RecordObservation(ctx, job.ID, "completed", time.Now()))
					auth028Must(t, s.Complete(ctx, job.ID, job.GatewayRequestID, "answer", []gateway.ReplyPart{{Text: "answer", Format: gateway.ReplyPlain}}))
					d, err := s.ClaimDelivery(ctx)
					auth028Must(t, err)
					if d == nil || d.Kind != gateway.DeliveryResponse {
						t.Fatal("missing response")
					}
					auth028Must(t, s.Delivered(ctx, d.ID, "280.000012"))
					for range 4 {
						p, err := s.ClaimStatus(ctx, time.Now(), "urgent")
						auth028Must(t, err)
						if p == nil {
							break
						}
						if p.Target == gateway.StatusTargetAgentSession && p.SessionState != "active" {
							t.Fatalf("old auth question retained suspended indicator: %+v", p)
						}
						progress027Finish(t, s, p, time.Now())
					}
				})
			}
		})
	}
}

func auth028Must(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		return
	}
	var issue *gateway.StorageError
	if errors.As(err, &issue) {
		t.Fatalf("auth fixture operation %s: %v", issue.Operation, issue.Cause)
	}
	t.Fatal(err)
}
