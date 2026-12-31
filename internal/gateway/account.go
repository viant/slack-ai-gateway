package gateway

import (
	"context"
	"errors"
	"strings"
	"time"
)

type JobKind string

const (
	JobPrompt         JobKind = "prompt"
	JobAccountLogin   JobKind = "account_login"
	JobAccountLogout  JobKind = "account_logout"
	JobAccountStatus  JobKind = "account_status"
	JobAccountInvalid JobKind = "account_invalid"
)

func (k JobKind) IsAccount() bool {
	switch k {
	case JobAccountLogin, JobAccountLogout, JobAccountStatus, JobAccountInvalid:
		return true
	}
	return false
}

// ClassifyJob reserves only the exact first token in a direct message. Channel
// messages and prose containing !account retain their ordinary prompt semantics.
func ClassifyJob(m Message) JobKind {
	fields := strings.Fields(m.Text)
	if m.MessageSurface() != SurfaceDirectMessage || len(fields) == 0 || fields[0] != "!account" {
		return JobPrompt
	}
	if len(fields) != 2 || m.HasAttachments {
		return JobAccountInvalid
	}
	switch fields[1] {
	case "login":
		return JobAccountLogin
	case "logout":
		return JobAccountLogout
	case "status":
		return JobAccountStatus
	}
	return JobAccountInvalid
}

const accountUsage = "Use !account login, !account logout, or !account status in a direct message. Send commands without attachments."
const AccountSlackUnavailable = "Slack access could not be checked. Your account was not changed. Try the command again."

// StepAccount runs outside backend preparation and conversation binding. Its
// durable claim and result still use the physical thread's existing owner.
func (w Worker) StepAccount(ctx context.Context) (bool, error) {
	var epoch uint64
	if w.Slack != nil {
		epoch = w.Slack.Epoch()
	}
	store, ok := w.Store.(AccountStore)
	if !ok {
		return false, nil
	}
	release := RetainThread(w.Store)
	defer release()
	j, err := store.ClaimAccountJob(ctx)
	if err != nil || j == nil {
		return false, err
	}
	finish := func(text string) error {
		save, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		return store.FinishAccount(save, j.ID, text)
	}
	policy, ok := w.Policy.(AccountPolicy)
	if !ok {
		return true, w.Store.Reject(ctx, j.ID, "policy_denied")
	}
	if slackInterrupted(w.Slack, epoch) {
		return true, finish(AccountSlackUnavailable)
	}
	check, cancel := context.WithTimeout(ctx, 3*time.Second)
	err = policy.AuthorizeAccount(check, j.Message)
	cancel()
	if err != nil {
		if errors.Is(err, ErrSlackAuth) {
			return true, err
		}
		if errors.Is(err, ErrDenied) {
			return true, w.Store.Reject(ctx, j.ID, "policy_denied")
		}
		return true, finish(AccountSlackUnavailable)
	}
	if slackInterrupted(w.Slack, epoch) {
		return true, finish(AccountSlackUnavailable)
	}
	if j.JobKind == JobAccountInvalid {
		return true, finish(accountUsage)
	}
	if !j.JobKind.IsAccount() {
		return true, ErrConflict
	}
	if w.UserAuthentication == nil {
		return true, finish("This integration uses a configured shared account. Individual account commands are unavailable.")
	}
	return true, w.UserAuthentication.Account(ctx, j)
}
