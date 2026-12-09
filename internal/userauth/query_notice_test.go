package userauth

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
)

func TestUnsentQueryUsesUnsubmittedNoticeAndForwardsProof(t *testing.T) {
	for _, required := range []bool{false, true} {
		t.Run(map[bool]string{false: "unavailable", true: "required"}[required], func(t *testing.T) {
			store := newMemoryStore()
			service := testService(t, store, newCoreFixture(t))
			job := &gateway.GatewayJob{ID: 1, Message: gateway.Message{AuthorID: "alice"}, BackendSubmissionStartedAt: time.Now(), QueryNotSent: &gateway.QueryNotSentProof{JobID: 1}}
			marker := job.BackendSubmissionStartedAt
			var err error
			if required {
				err = service.RequireLogin(context.Background(), job)
			} else {
				err = service.Unavailable(context.Background(), job)
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(store.requests) != 1 || store.requests[0].QueryNotSent != job.QueryNotSent || !strings.Contains(store.requests[0].NoticeText, "Your question was not submitted.") || strings.Contains(store.requests[0].NoticeText, "existing request") {
				t.Fatalf("unsent proof or accurate notice was lost: %+v", store.requests)
			}
			if !job.BackendSubmissionStartedAt.Equal(marker) {
				t.Fatal("service cleared provisional evidence before the owning transaction")
			}
		})
	}
}

func TestSubmittedOutageNoticeDescribesPastAttempt(t *testing.T) {
	store := newMemoryStore()
	service := testService(t, store, newCoreFixture(t))
	job := &gateway.GatewayJob{ID: 1, Message: gateway.Message{AuthorID: "alice"}, BackendSubmissionStartedAt: time.Now()}
	if err := service.Unavailable(context.Background(), job); err != nil {
		t.Fatal(err)
	}
	if len(store.requests) != 1 {
		t.Fatal("missing existing authentication notice")
	}
	text := store.requests[0].NoticeText
	if !strings.Contains(text, "last attempt to check this request") || !strings.Contains(text, "outcome was not confirmed") || strings.Contains(text, "We will check") || strings.Contains(text, "will not be submitted") || strings.Contains(text, "Your question was not submitted.") {
		t.Fatalf("historical outage notice promises future checking or contradicts submission: %s", text)
	}
}

func TestFileQuestionSignInNoticeRequestsFilesAgain(t *testing.T) {
	store := newMemoryStore()
	service := testService(t, store, newCoreFixture(t))
	job := &gateway.GatewayJob{ID: 1, Message: gateway.Message{AuthorID: "alice", HasAttachments: true}}
	if err := service.RequireLogin(context.Background(), job); err != nil {
		t.Fatal(err)
	}
	if len(store.requests) != 1 || !strings.Contains(store.requests[0].NoticeText, "send your question and files again") {
		t.Fatal("file question sign-in could cause a text-only resend")
	}
	job.BackendSubmissionStartedAt = time.Now()
	if err := service.RequireLogin(context.Background(), job); err != nil {
		t.Fatal(err)
	}
	if notice := store.requests[len(store.requests)-1].NoticeText; strings.Contains(notice, "files again") || !strings.Contains(notice, "existing request") {
		t.Fatal("an already submitted file question was offered for resubmission")
	}
}
