package gateway

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestAccountCommandReservation(t *testing.T) {
	for _, tc := range []struct {
		text string
		kind JobKind
	}{
		{"!account login", JobAccountLogin}, {" \n!account\tlogout\n", JobAccountLogout},
		{"!account status", JobAccountStatus}, {"!account", JobAccountInvalid},
		{"!account unknown", JobAccountInvalid}, {"!account LOGIN", JobAccountInvalid},
		{"!account login again", JobAccountInvalid}, {"!accounting login", JobPrompt},
		{"please explain !account login", JobPrompt}, {"hello", JobPrompt},
	} {
		t.Run(tc.text, func(t *testing.T) {
			m := Message{Surface: SurfaceDirectMessage, Text: tc.text}
			if got := ClassifyJob(m); got != tc.kind {
				t.Fatalf("kind=%q want=%q", got, tc.kind)
			}
			m.Surface = SurfaceChannel
			if ClassifyJob(m) != JobPrompt {
				t.Fatal("channel command reserved")
			}
		})
	}
	m := Message{Surface: SurfaceDirectMessage, Text: "!account login", HasAttachments: true}
	if ClassifyJob(m) != JobAccountInvalid {
		t.Fatal("attachment accepted by control")
	}
}

type accountNoticeStore struct {
	Store
	retry     time.Time
	claims    int64
	delivered int64
}

func (s *accountNoticeStore) ClaimDelivery(context.Context) (*SlackOutgoingMessage, error) {
	s.claims++
	kind := DeliveryAuthenticationNotice
	if s.claims > 1 {
		kind = DeliveryResponse
	}
	return &SlackOutgoingMessage{ID: s.claims, JobID: s.claims, Kind: kind}, nil
}
func (s *accountNoticeStore) GetDeliveryContext(context.Context, SlackOutgoingMessage) (*DeliveryContext, error) {
	return &DeliveryContext{}, nil
}
func (s *accountNoticeStore) RetryDelivery(_ context.Context, _ int64, at time.Time) error {
	s.retry = at
	return nil
}
func (s *accountNoticeStore) Delivered(_ context.Context, id int64, _ string) error {
	s.delivered = id
	return nil
}

type accountUnavailablePolicy struct{ checks int }

func (p *accountUnavailablePolicy) AuthorizeDelivery(context.Context, DeliveryContext, bool) error {
	p.checks++
	if p.checks == 1 {
		return ErrMetadataUnavailable
	}
	return nil
}

func TestAccountNoticeMetadataFailureRetriesWithoutSendingOrStopping(t *testing.T) {
	store := &accountNoticeStore{}
	// A nil sender would panic if the failed authorization reached Slack send.
	w := DeliveryWorker{Store: store, Policy: &accountUnavailablePolicy{}}
	before := time.Now()
	worked, err := w.Step(context.Background())
	if !worked || err != nil || !store.retry.After(before) {
		t.Fatalf("worked=%v error=%v retry=%v", worked, err, store.retry)
	}
	w.Sender = memorySender{}
	worked, err = w.Step(context.Background())
	if !worked || err != nil || store.delivered != 2 {
		t.Fatalf("one user's metadata failure delayed another reply: worked=%v error=%v delivered=%d", worked, err, store.delivered)
	}
}

func TestAccountPolicyIgnoresOldBackendBindingButRetainsSlackAdmission(t *testing.T) {
	auth := &userAuthentication028{}
	p, m, directory := userPolicy028(t, auth)
	m.JobKind = JobAccountLogout
	binding := &ConversationBinding{ThreadKey: m.ThreadKey, Decision: Decision{Mode: "slack_user", PrincipalID: "previous-login", OwnerID: "alice"}}
	d := DeliveryContext{Message: m, Kind: DeliveryAuthenticationNotice, IntegrationActive: true, ConversationBinding: binding}
	if err := p.AuthorizeAccount(context.Background(), m); err != nil {
		t.Fatal(err)
	}
	if err := p.AuthorizeDelivery(context.Background(), d, true); err != nil || len(auth.resolves) != 0 {
		t.Fatalf("account delivery used backend identity: %v", err)
	}
	directory.channel.PeerID = "bob"
	if err := p.AuthorizeDelivery(context.Background(), d, true); !errors.Is(err, ErrDenied) {
		t.Fatalf("wrong DM peer admitted: %v", err)
	}
	directory.channel.PeerID = "alice"
	d.IntegrationActive = false
	if err := p.AuthorizeDelivery(context.Background(), d, false); !errors.Is(err, ErrDenied) {
		t.Fatalf("removed integration account notice allowed: %v", err)
	}
}

type accountWorkerStore struct {
	Store    // Unexpected prompt, binding or backend persistence calls panic.
	job      *GatewayJob
	finished string
	rejected bool
}

func (s *accountWorkerStore) ClaimAccountJob(context.Context) (*GatewayJob, error) {
	j := s.job
	s.job = nil
	return j, nil
}
func (s *accountWorkerStore) FinishAccount(_ context.Context, _ int64, text string) error {
	s.finished = text
	return nil
}
func (s *accountWorkerStore) Reject(context.Context, int64, string, ...ReplyPart) error {
	s.rejected = true
	return nil
}

func TestAccountWorkerSharedAndInvalidDoNotReachBackend(t *testing.T) {
	for _, kind := range []JobKind{JobAccountInvalid, JobAccountLogin, JobAccountLogout, JobAccountStatus} {
		p, m, _ := userPolicy028(t, nil)
		m.JobKind = kind
		store := &accountWorkerStore{job: &GatewayJob{ID: 1, Message: m}}
		worker := Worker{Store: store, Policy: ConfiguredPolicy{Route: p.Route, Directory: p.Directory}, Backend: nil}
		worked, err := worker.StepAccount(context.Background())
		if err != nil || !worked || store.finished == "" || store.rejected {
			t.Fatalf("%s: worked=%v error=%v result=%q", kind, worked, err, store.finished)
		}
	}
}

func TestAccountIntakeBypassesSharedBackendReadiness(t *testing.T) {
	p, m, _ := userPolicy028(t, nil)
	m.EventID, m.MessageTS, m.Text = "event", "100.1", "!account logout"
	store := &interruptedStore{}
	intake := Intake{Store: store, Route: p.Route, Backend: recoveringBackend{}}
	result, err := intake.Accept(context.Background(), m)
	if err != nil || !result.Accepted || store.enqueued.JobKind != JobAccountLogout || store.enqueued.BackendReason != "" {
		t.Fatalf("account affected by backend: %+v %+v %v", result, store.enqueued, err)
	}
}
