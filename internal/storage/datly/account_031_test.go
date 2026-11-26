package datly_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/authstate"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storage"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func account031Enqueue(t *testing.T, s storage.Store, event, thread, user string, kind gateway.JobKind) {
	t.Helper()
	m := storetest.Message(event, thread, user)
	m.Surface = gateway.SurfaceDirectMessage
	m.ChannelID = "D" + user
	m.JobKind = kind
	m.StatusMode = gateway.StatusHybrid
	m.Text = "!account " + strings.TrimPrefix(string(kind), "account_")
	inserted, err := s.Enqueue(context.Background(), m)
	auth028Must(t, err)
	if !inserted {
		t.Fatal("account event not persisted")
	}
}
func account031Claim(t *testing.T, s storage.Store, kind gateway.JobKind) *gateway.GatewayJob {
	t.Helper()
	j, err := s.(gateway.AccountStore).ClaimAccountJob(context.Background())
	auth028Must(t, err)
	if j == nil || j.JobKind != kind {
		t.Fatalf("account claim kind=%s: %+v", kind, j)
	}
	return j
}
func account031Require(t *testing.T, s storage.Store, j *gateway.GatewayJob, letter string, revision *int64) *authstate.Attempt {
	t.Helper()
	a, err := s.RequireUserAuth(context.Background(), authstate.RequireRequest{JobID: j.ID, SlackUserID: j.AuthorID, TicketHash: strings.Repeat(letter, 64), NoticeText: "[Sign in](https://gateway.example/start)", ExpiresAt: time.Now().Add(10 * time.Minute), ExpectedRevision: revision})
	auth028Must(t, err)
	if a == nil {
		return nil
	}
	return a.Attempt
}

func TestAccount031IndependentClaimAndNoConversationProjection(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			s, db := auth028Fixture(t, driver)
			prompt := auth028Job(t, s, "long-running", "alice", true)
			queued := storetest.Message("accepted-queued", prompt.RootTS, "alice")
			queued.Surface = gateway.SurfaceDirectMessage
			queued.ChannelID = "Dalice"
			_, err := s.Enqueue(ctx, queued)
			auth028Must(t, err)
			account031Enqueue(t, s, "account-status", prompt.RootTS, "alice", gateway.JobAccountStatus)
			normal, err := s.ClaimJob(ctx)
			auth028Must(t, err)
			if normal != nil {
				t.Fatalf("normal claim took control: %+v", normal)
			}
			j := account031Claim(t, s, gateway.JobAccountStatus)
			if _, err = s.BindJob(ctx, j.ID, gateway.Decision{Mode: "slack_user", PrincipalID: "subject-alice", OwnerID: "alice"}); !errors.Is(err, gateway.ErrConflict) {
				t.Fatalf("control entered bind: %v", err)
			}
			if err = s.BeginQuery(ctx, j.ID); !errors.Is(err, gateway.ErrConflict) {
				t.Fatalf("control entered query: %v", err)
			}
			auth028Must(t, s.FinishAccount(ctx, j.ID, "Signed in as subject-alice."))
			auth028Must(t, s.FinishAccount(ctx, j.ID, "duplicate must not replace result"))
			var state, progress, kind, text string
			var binding, started *string
			auth028Must(t, db.QueryRow("SELECT gateway_job_kind,gateway_execution_state,slack_progress_state,conversation_binding_id,backend_submission_started_at,gateway_execution_result_text FROM gateway_job WHERE id=?", j.ID).Scan(&kind, &state, &progress, &binding, &started, &text))
			if kind != "account_status" || state != "completed" || progress != "settled" || binding != nil || started != nil || text != "Signed in as subject-alice." {
				t.Fatalf("control acquired conversation state: %s/%s/%s/%v/%v/%s", kind, state, progress, binding, started, text)
			}
			var count int
			auth028Must(t, db.QueryRow("SELECT COUNT(*) FROM slack_agent_session_publication WHERE latest_status_job_id=? OR status_source_job_id=?", j.ID, j.ID).Scan(&count))
			if count != 0 {
				t.Fatal("control created native status publication")
			}
			d, err := s.ClaimDelivery(ctx)
			auth028Must(t, err)
			if d == nil || d.JobID != j.ID || d.Kind != gateway.DeliveryAuthenticationNotice || d.Format != gateway.ReplyPlain {
				t.Fatalf("missing account outbox: %+v", d)
			}
			metadata, err := s.GetDeliveryContext(ctx, *d)
			auth028Must(t, err)
			if metadata.Message.JobKind != gateway.JobAccountStatus || metadata.ConversationBinding != nil {
				t.Fatalf("account context lost kind: %+v", metadata)
			}
			auth028Must(t, s.Delivered(ctx, d.ID, "100.000001"))
			auth028Must(t, db.QueryRow("SELECT gateway_execution_state FROM gateway_job WHERE id=?", prompt.ID).Scan(&state))
			if state != "querying" {
				t.Fatal("account command changed running prompt")
			}
			account031Enqueue(t, s, "logout-preserve", prompt.RootTS, "alice", gateway.JobAccountLogout)
			logout := account031Claim(t, s, gateway.JobAccountLogout)
			_, err = s.SignOut(ctx, logout.ID)
			auth028Must(t, err)
			auth028Must(t, db.QueryRow("SELECT gateway_execution_state FROM gateway_job WHERE slack_event_id='accepted-queued'").Scan(&state))
			if state != "pending" {
				t.Fatal("logout canceled accepted queued prompt")
			}
			auth028Must(t, db.QueryRow("SELECT gateway_execution_state FROM gateway_job WHERE id=?", prompt.ID).Scan(&state))
			if state != "querying" {
				t.Fatal("logout canceled submitted prompt")
			}
			auth028Must(t, s.Complete(ctx, prompt.ID, prompt.GatewayRequestID, "done", []gateway.ReplyPart{{Text: "done", Format: gateway.ReplyPlain}}))
			next, err := s.ClaimJob(ctx)
			auth028Must(t, err)
			if next == nil || next.EventID != "accepted-queued" {
				t.Fatal("finished controls blocked the next ordinary prompt")
			}

		})
	}
}

func TestAccount031UserWideLoginReplacementAndLogout(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			s, db := auth028Fixture(t, driver)
			zero := int64(0)
			account031Enqueue(t, s, "login-one", "thread-one", "alice", gateway.JobAccountLogin)
			j := account031Claim(t, s, gateway.JobAccountLogin)
			first := account031Require(t, s, j, "a", &zero)
			if first == nil {
				t.Fatal("login omitted attempt")
			}
			// The original notice may have an unknown delivery outcome. A second
			// thread can explicitly replace it without resolving that old delivery.
			_, err := db.Exec("UPDATE slack_outgoing_message SET slack_delivery_state='delivery_unknown' WHERE job_id=?", j.ID)
			auth028Must(t, err)
			account031Enqueue(t, s, "login-two", "thread-two", "alice", gateway.JobAccountLogin)
			secondJob := account031Claim(t, s, gateway.JobAccountLogin)
			second := account031Require(t, s, secondJob, "b", &zero)
			if second == nil || second.ID == first.ID || second.SessionRevision != first.SessionRevision+1 {
				t.Fatal("new explicit login did not replace old attempt")
			}
			var count int
			auth028Must(t, db.QueryRow("SELECT COUNT(*) FROM backend_login_attempt").Scan(&count))
			if count != 2 {
				t.Fatal("explicit replacement did not add one attempt")
			}
			var text string
			auth028Must(t, db.QueryRow("SELECT slack_message_text FROM slack_outgoing_message WHERE job_id=?", secondJob.ID).Scan(&text))
			if !strings.Contains(text, "https://gateway.example/start") {
				t.Fatalf("explicit replacement lacks new link: %s", text)
			}
			// Logout must invalidate every live phase, even expired attempts captured
			// under older revisions, and commit the acknowledgement with the session.
			for n, state := range []string{"starting", "redirected", "exchanging"} {
				_, err = db.Exec("INSERT INTO backend_login_attempt (backend_user_session_id,job_id,session_revision,login_ticket_hash,browser_binding_hash,login_state,expires_at,created_at,updated_at) SELECT backend_user_session_id,job_id,session_revision-1,?,browser_binding_hash,?,?,created_at,updated_at FROM backend_login_attempt WHERE id=?", strings.Repeat(string(rune('c'+n)), 64), state, time.Now().UTC().Add(-time.Minute), first.ID)
				auth028Must(t, err)
			}
			account031Enqueue(t, s, "logout", "thread-two", "alice", gateway.JobAccountLogout)
			logout := account031Claim(t, s, gateway.JobAccountLogout)
			session, err := s.SignOut(ctx, logout.ID)
			auth028Must(t, err)
			if session == nil || session.State != "signed_out" || session.SessionValue != "" || session.Revision != second.SessionRevision+1 {
				t.Fatalf("logout not durable: %+v", session)
			}
			auth028Must(t, db.QueryRow("SELECT COUNT(*) FROM backend_login_attempt WHERE login_state IN ('pending','starting','redirected','exchanging')").Scan(&count))
			if count != 0 {
				t.Fatal("logout left a live attempt")
			}
			if _, err = s.ClaimLogin(ctx, first.ID, strings.Repeat("e", 64)); !errors.Is(err, authstate.ErrInvalidAttempt) {
				t.Fatalf("logged-out link resumed: %v", err)
			}
			repeated, err := s.SignOut(ctx, logout.ID)
			auth028Must(t, err)
			if repeated.Revision != session.Revision {
				t.Fatal("same logout job incremented twice")
			}
			// A new unsubmitted question can request sign-in after deliberate logout.
			prompt := auth028Job(t, s, "while-signed-out", "alice", false)
			automatic := account031Require(t, s, prompt, "9", nil)
			if automatic == nil || automatic.Session.State != "signed_out" || automatic.SessionRevision != session.Revision+1 {
				t.Fatal("new signed-out question did not create its own invitation")
			}
			auth028Must(t, db.QueryRow("SELECT COUNT(*) FROM backend_login_attempt").Scan(&count))
			if count != 6 {
				t.Fatal("signed-out question did not create one link")
			}
			auth028Must(t, db.QueryRow("SELECT slack_message_text FROM slack_outgoing_message WHERE job_id=?", prompt.ID).Scan(&text))
			if !strings.Contains(text, "https://gateway.example/start") {
				t.Fatal("signed-out question lacks sign-in link")
			}
			// Explicit login is allowed while signed out; another logout cancels it.
			account031Enqueue(t, s, "explicit-new", "fresh-thread", "alice", gateway.JobAccountLogin)
			next := account031Claim(t, s, gateway.JobAccountLogin)
			rev := automatic.SessionRevision
			fresh := account031Require(t, s, next, "f", &rev)
			if fresh == nil || fresh.ID == first.ID {
				t.Fatal("explicit login failed to create fresh invitation")
			}
			account031Enqueue(t, s, "logout-again", "other-thread", "alice", gateway.JobAccountLogout)
			later := account031Claim(t, s, gateway.JobAccountLogout)
			signedOut, err := s.SignOut(ctx, later.ID)
			auth028Must(t, err)
			if signedOut.Revision != fresh.SessionRevision+1 {
				t.Fatal("signed-out pending link did not advance revision")
			}
		})
	}
}

func TestAccount031RecoveryAndControlFIFO(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			s, db := auth028Fixture(t, driver)
			account031Enqueue(t, s, "first-login", "first", "alice", gateway.JobAccountLogin)
			first := account031Claim(t, s, gateway.JobAccountLogin)
			account031Enqueue(t, s, "queued-logout", "second", "alice", gateway.JobAccountLogout)
			account031Enqueue(t, s, "status-bypass", "third", "alice", gateway.JobAccountStatus)
			status := account031Claim(t, s, gateway.JobAccountStatus)
			auth028Must(t, s.FinishAccount(ctx, status.ID, "Sign-in is being prepared."))
			none, err := s.(gateway.AccountStore).ClaimAccountJob(ctx)
			auth028Must(t, err)
			if none != nil {
				t.Fatal("later mutation bypassed processing login")
			}
			auth028Must(t, s.Recover(ctx))
			recovered := account031Claim(t, s, gateway.JobAccountLogin)
			if recovered.ID != first.ID {
				t.Fatal("interrupted control was not requeued")
			}
			auth028Must(t, s.FinishAccount(ctx, recovered.ID, "Sign-in could not be prepared. Try again."))
			page, err := s.(gateway.ThreadWorkPlanner).WorkPage(ctx, time.Now(), nil)
			auth028Must(t, err)
			found := false
			for _, candidate := range page.Candidates {
				if candidate.Thread.RootTS == "second" && candidate.Account.ProbeNow {
					found = true
				}
			}
			if !found {
				t.Fatal("finishing prior user control did not expose next-thread account work")
			}
			logout := account031Claim(t, s, gateway.JobAccountLogout)
			_, err = s.SignOut(ctx, logout.ID)
			auth028Must(t, err)
			// Slack denial settles only the control, without a response or backend work.
			account031Enqueue(t, s, "denied", "denied", "bob", gateway.JobAccountLogout)
			denied := account031Claim(t, s, gateway.JobAccountLogout)
			auth028Must(t, s.Reject(ctx, denied.ID, "policy_denied"))
			var count int
			auth028Must(t, db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE job_id=?", denied.ID).Scan(&count))
			if count != 0 {
				t.Fatal("Slack-denied control published a reply")
			}
		})
	}
}

func TestAccount031LogoutAtomicityAndLateCallbackFence(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			s, db := auth028Fixture(t, driver)
			account031Enqueue(t, s, "login", "login", "alice", gateway.JobAccountLogin)
			login := account031Claim(t, s, gateway.JobAccountLogin)
			first := account031Require(t, s, login, "a", nil)
			consumed := auth028Exchange(t, s, first, "b")
			account031Enqueue(t, s, "logout", "logout", "alice", gateway.JobAccountLogout)
			logout := account031Claim(t, s, gateway.JobAccountLogout)
			// Fail the final job write after session and attempt changes: the native
			// root transaction must roll all three graphs back together.
			trigger := "CREATE TRIGGER account031_rollback BEFORE UPDATE ON gateway_job WHEN NEW.gateway_job_kind='account_logout' AND NEW.gateway_execution_state='completed' BEGIN SELECT RAISE(ABORT,'account031 fixture rollback'); END"
			if driver == "mysql" {
				trigger = "CREATE TRIGGER account031_rollback BEFORE UPDATE ON gateway_job FOR EACH ROW BEGIN IF NEW.gateway_job_kind='account_logout' AND NEW.gateway_execution_state='completed' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='account031 fixture rollback'; END IF; END"
			}
			_, err := db.Exec(trigger)
			auth028Must(t, err)
			if _, err = s.SignOut(ctx, logout.ID); err == nil {
				t.Fatal("fixture did not force logout rollback")
			}
			session, err := s.UserSession(ctx, "alice")
			auth028Must(t, err)
			if session.State != "required" || session.Revision != 0 {
				t.Fatalf("rollback leaked session mutation: %+v", session)
			}
			attempt, err := s.LoginAttempt(ctx, authstate.Selector{TicketHash: first.TicketHash})
			auth028Must(t, err)
			if attempt.State != "exchanging" {
				t.Fatal("rollback leaked attempt cancellation")
			}
			var count int
			auth028Must(t, db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE job_id=?", logout.ID).Scan(&count))
			if count != 0 {
				t.Fatal("rollback leaked logout acknowledgement")
			}
			_, err = db.Exec("DROP TRIGGER account031_rollback")
			auth028Must(t, err)
			signedOut, err := s.SignOut(ctx, logout.ID)
			auth028Must(t, err)
			if err = s.FinishLogin(ctx, consumed.ID, consumed.SessionRevision, "old-user", "old-session", ""); !errors.Is(err, authstate.ErrInvalidAttempt) {
				t.Fatalf("late callback restored logged-out account: %v", err)
			}
			if err = s.SetLoginState(ctx, first.ID, strings.Repeat("b", 64), strings.Repeat("c", 64)); !errors.Is(err, authstate.ErrInvalidAttempt) {
				t.Fatalf("old browser state resumed: %v", err)
			}
			if _, err = s.ConsumeLogin(ctx, strings.Repeat("f", 64), strings.Repeat("b", 64)); !errors.Is(err, authstate.ErrInvalidAttempt) {
				t.Fatalf("old callback consumed again: %v", err)
			}
			account031Enqueue(t, s, "new-login", "new-login", "alice", gateway.JobAccountLogin)
			freshJob := account031Claim(t, s, gateway.JobAccountLogin)
			stale := int64(0)
			_, err = s.RequireUserAuth(ctx, authstate.RequireRequest{JobID: freshJob.ID, SlackUserID: "alice", TicketHash: strings.Repeat("d", 64), NoticeText: "stale invitation", ExpiresAt: time.Now().Add(time.Minute), ExpectedRevision: &stale})
			if !errors.Is(err, authstate.ErrInvalidAttempt) {
				t.Fatalf("stale login snapshot accepted: %v", err)
			}
			fresh := account031Require(t, s, freshJob, "e", &signedOut.Revision)
			_, err = s.ClaimLogin(ctx, fresh.ID, strings.Repeat("d", 64))
			auth028Must(t, err)
			auth028Must(t, s.SetLoginState(ctx, fresh.ID, strings.Repeat("d", 64), strings.Repeat("c", 64)))
			fresh, err = s.ConsumeLogin(ctx, strings.Repeat("c", 64), strings.Repeat("d", 64))
			auth028Must(t, err)
			auth028Must(t, s.FinishLogin(ctx, fresh.ID, fresh.SessionRevision, "new-user", "new-session", "Slack Alice"))
			durable, err := s.SignOut(ctx, logout.ID)
			auth028Must(t, err)
			if durable.State != "ready" || durable.PrincipalID != "new-user" || durable.SessionValue != "new-session" || durable.Revision != fresh.SessionRevision+1 {
				t.Fatalf("terminal logout replay overwrote newer login: %+v", durable)
			}
		})
	}
}

func TestAccount031SharedAndClosedThreadAdmission(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			root, db := sharedFixture(t, driver)
			id := storetest.RegisterDefault(t, root)
			s := root.Scope(id)
			m := storetest.Message("shared-prompt", "old-thread", "alice")
			m.Surface = gateway.SurfaceDirectMessage
			m.ChannelID = "Dalice"
			_, err := s.Enqueue(ctx, m)
			auth028Must(t, err)
			prompt, err := s.ClaimJob(ctx)
			auth028Must(t, err)
			binding, err := s.BindJob(ctx, prompt.ID, gateway.Decision{Mode: "shared_channel", PrincipalID: "shared", OwnerID: "shared"})
			auth028Must(t, err)
			auth028Must(t, s.BeginCreate(ctx, binding.ID))
			auth028Must(t, s.SetConversation(ctx, binding.ID, "old-backend-conversation"))
			auth028Must(t, s.BeginQuery(ctx, prompt.ID))
			auth028Must(t, s.Complete(ctx, prompt.ID, prompt.GatewayRequestID, "answer", []gateway.ReplyPart{{Text: "answer", Format: gateway.ReplyPlain}}))
			_, err = db.Exec("UPDATE conversation_binding SET gateway_binding_state='closed' WHERE id=?", binding.ID)
			auth028Must(t, err)
			var activity time.Time
			auth028Must(t, db.QueryRow("SELECT last_activity_at FROM conversation_binding WHERE id=?", binding.ID).Scan(&activity))
			// A global account command remains usable in this closed backend thread,
			// and shared-mode explanation uses the same durable local result path.
			account031Enqueue(t, s, "shared-control", "old-thread", "alice", gateway.JobAccountStatus)
			control := account031Claim(t, s, gateway.JobAccountStatus)
			auth028Must(t, s.FinishAccount(ctx, control.ID, "This integration uses a configured shared account."))
			var count int
			auth028Must(t, db.QueryRow("SELECT COUNT(*) FROM backend_user_session").Scan(&count))
			if count != 0 {
				t.Fatal("shared command created per-user session")
			}
			var after time.Time
			auth028Must(t, db.QueryRow("SELECT last_activity_at FROM conversation_binding WHERE id=?", binding.ID).Scan(&after))
			if !activity.Equal(after) {
				t.Fatal("account command extended backend conversation retention")
			}
			account031Enqueue(t, s, "inactive-control", "new-thread", "alice", gateway.JobAccountLogin)
			_, err = db.Exec("UPDATE integration SET active=0 WHERE id=?", id)
			auth028Must(t, err)
			none, err := s.(gateway.AccountStore).ClaimAccountJob(ctx)
			auth028Must(t, err)
			if none != nil {
				t.Fatal("retired integration claimed account mutation")
			}
		})
	}
}
