package datly_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/viant/slack-ai-gateway/internal/authstate"
)

func TestAuthentication033ConcurrentDistinctQuestionsLastCommitWins(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			s, db := auth028Fixture(t, driver)
			originalJob := authentication033Job(t, s, "original", "alice", false)
			original, err := s.RequireUserAuth(ctx, account032Request(originalJob, strings.Repeat("a", 64), nil))
			auth028Must(t, err)
			_, err = s.ClaimLogin(ctx, original.Attempt.ID, strings.Repeat("b", 64))
			auth028Must(t, err)
			type issue struct {
				jobID   int64
				event   string
				request authstate.RequireRequest
			}
			const workers = 4
			issues := make([]issue, 0, workers)
			for n := range workers {
				event := fmt.Sprintf("concurrent-question-%d", n)
				job := authentication033Job(t, s, event, "alice", false)
				issues = append(issues, issue{jobID: job.ID, event: event, request: account032Request(job, fmt.Sprintf("%064x", 1000+n), nil)})
			}
			// Enter the real active-runtime ownership path after durable claims. Each
			// command has a distinct physical owner but shares this user's auth epoch.
			s.(interface{ StartThreadOwnership() }).StartThreadOwnership()
			type outcome struct {
				input issue
				value *authstate.RequireResult
				err   error
			}
			results := make(chan outcome, workers)
			for _, input := range issues {
				go func(input issue) {
					value, err := s.RequireUserAuth(ctx, input.request)
					results <- outcome{input: input, value: value, err: err}
				}(input)
			}
			completed := make([]outcome, 0, workers)
			for range workers {
				completed = append(completed, <-results)
			}
			for _, result := range completed {
				if result.err != nil {
					t.Errorf("concurrent %s failed: %v", result.input.event, result.err)
				}
				if result.value == nil || result.value.Session == nil || result.value.Attempt == nil {
					t.Errorf("concurrent %s did not return a fresh invitation", result.input.event)
				}
			}
			if t.Failed() {
				return
			}
			durable, err := s.UserSession(ctx, "alice")
			auth028Must(t, err)
			if durable.Revision != original.Session.Revision+workers || durable.State != "required" {
				t.Fatalf("burst did not advance one epoch per question: %+v", durable)
			}
			epochs := map[int64]bool{}
			var winner outcome
			for _, result := range completed {
				value := result.value
				if value.Session.Revision != value.Attempt.SessionRevision || value.Attempt.TicketHash != result.input.request.TicketHash || value.Attempt.ID == original.Attempt.ID || epochs[value.Session.Revision] {
					t.Fatal("concurrent commands shared an invitation or epoch")
				}
				epochs[value.Session.Revision] = true
				if value.Session.Revision == durable.Revision {
					winner = result
				}
				var state, outcome, reason, format, text string
				var count int
				auth028Must(t, db.QueryRow("SELECT gateway_execution_state,gateway_execution_outcome,gateway_execution_reason FROM gateway_job WHERE id=?", result.input.jobID).Scan(&state, &outcome, &reason))
				auth028Must(t, db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE job_id=?", result.input.jobID).Scan(&count))
				auth028Must(t, db.QueryRow("SELECT slack_message_format,slack_message_text FROM slack_outgoing_message WHERE job_id=?", result.input.jobID).Scan(&format, &text))
				if state != "completed" || outcome != "not_submitted" || reason != "authentication_required" || count != 1 || format != "markdown" || !strings.Contains(text, result.input.request.TicketHash) {
					t.Fatalf("concurrent result lost its atomic disposition/outbox: %s", result.input.event)
				}
				attempt, err := s.LoginAttempt(ctx, authstate.Selector{TicketHash: value.Attempt.TicketHash})
				auth028Must(t, err)
				wanted := "failed"
				if value.Session.Revision == durable.Revision {
					wanted = "pending"
				}
				if attempt.State != wanted || attempt.SessionRevision != value.Session.Revision {
					t.Fatalf("epoch %d state=%s, want %s", value.Session.Revision, attempt.State, wanted)
				}
			}
			if winner.value == nil {
				t.Fatal("highest committed epoch has no invitation")
			}
			for n := int64(1); n <= workers; n++ {
				if !epochs[original.Session.Revision+n] {
					t.Fatal("concurrent epoch sequence has a gap")
				}
			}
			old, err := s.LoginAttempt(ctx, authstate.Selector{TicketHash: original.Attempt.TicketHash})
			auth028Must(t, err)
			if old.State != "failed" {
				t.Fatal("original in-progress login survived the burst")
			}
			claimed, err := s.ClaimLogin(ctx, winner.value.Attempt.ID, fmt.Sprintf("%064x", 9000))
			auth028Must(t, err)
			if claimed.State != "starting" {
				t.Fatal("highest committed invitation is not usable")
			}
			for _, result := range completed {
				if result.value.Attempt.ID != claimed.ID {
					if _, err = s.ClaimLogin(ctx, result.value.Attempt.ID, fmt.Sprintf("%064x", 9001)); !errors.Is(err, authstate.ErrInvalidAttempt) {
						t.Fatal("older concurrent invitation remains usable")
					}
				}
				inserted, err := s.Enqueue(ctx, authentication033Message(result.input.event, "alice"))
				auth028Must(t, err)
				if inserted {
					t.Fatal("redelivered concurrent event created another job")
				}
				request := result.input.request
				request.TicketHash = "invalid-prospective-hash"
				replay, err := s.RequireUserAuth(ctx, request)
				auth028Must(t, err)
				if replay != nil {
					t.Fatal("terminal concurrent replay produced an invitation")
				}
			}
			after, err := s.UserSession(ctx, "alice")
			auth028Must(t, err)
			if after.Revision != durable.Revision || !after.UpdatedAt.Equal(durable.UpdatedAt) {
				t.Fatal("replay changed the winning credential epoch")
			}
			var total, live int
			auth028Must(t, db.QueryRow("SELECT COUNT(*) FROM backend_login_attempt").Scan(&total))
			auth028Must(t, db.QueryRow("SELECT COUNT(*) FROM backend_login_attempt WHERE login_state IN ('pending','starting','redirected','exchanging')").Scan(&live))
			if total != workers+1 || live != 1 {
				t.Fatalf("burst/replay persisted attempts total=%d live=%d", total, live)
			}
		})
	}
}
