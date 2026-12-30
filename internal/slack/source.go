package slack

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	sdk "github.com/slack-go/slack"
	"github.com/slack-go/slack/socketmode"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

type session interface {
	RunContext(context.Context) error
	AckCtx(context.Context, string, any) error
	events() <-chan socketmode.Event
}
type sdkSession struct{ *socketmode.Client }

func (s sdkSession) events() <-chan socketmode.Event { return s.Events }

type Source struct {
	session            session
	route              gateway.Route
	botUserID          string
	retryPreflight     func(context.Context) (string, error)
	log                *slog.Logger
	files              *sdk.Client
	views              elicitationViewAPI
	interactions       gateway.ElicitationInteractionHandler
	interactionWorkers sync.WaitGroup
}

func (s *Source) Run(ctx context.Context, sink gateway.EventSink, ready func()) (runErr error) {
	if s.retryPreflight != nil {
		userID, err := s.retryPreflight(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			return err
		}
		s.botUserID = userID
		s.retryPreflight = nil
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- s.session.RunContext(ctx) }()
	defer func() {
		cancel()
		s.interactionWorkers.Wait()
		joined := <-done
		var diagnostic *gateway.SlackFailure
		if errors.As(runErr, &diagnostic) && diagnostic.Phase == "socket_connect" && diagnostic.Category == "" {
			// The empty SDK invalid-auth event can race RunContext's typed
			// completion. Preserve details available from the existing join.
			native := operationFailure(joined, "app", "socket_connect", nil)
			if native.Code != "" || native.HTTPStatus != 0 {
				runErr = native
			}
		}
	}()
	verified := false
	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-done:
			// Retain the completion for the deferred join.
			done <- err
			if ctx.Err() != nil {
				return nil
			}
			phase := "socket_connect"
			if verified {
				phase = "socket_transport"
			}
			return operationFailure(err, "app", phase, nil)
		case event, open := <-s.session.events():
			if !open {
				return fmt.Errorf("Slack event stream closed")
			}
			switch event.Type {
			case socketmode.EventTypeConnecting, socketmode.EventTypeConnected:
				verified = false
				s.log.Info("slack_connection", "state", string(event.Type))
			case socketmode.EventTypeHello:
				if event.Request == nil || event.Request.ConnectionInfo.AppID != s.route.AppID {
					return fmt.Errorf("Slack socket application mismatch")
				}
				verified = true
				ready()
				s.log.Info("slack_connection", "state", "ready")
			case socketmode.EventTypeInvalidAuth:
				// SDK v0.30.1 also emits this empty event for HTTP 404. It does
				// not expose a Slack API code or HTTP status on the event.
				return gateway.NewSlackFailure("app", "socket_connect", nil)
			case socketmode.EventTypeConnectionError, socketmode.EventTypeIncomingError, socketmode.EventTypeErrorWriteFailed:
				// Never log Data: SDK errors may contain credentials or raw payloads.
				phase := "socket_connect"
				if verified {
					phase = "socket_transport"
				}
				s.log.Warn("slack_transport_error", "kind", string(event.Type), "token_type", "app", "phase", phase)
			case socketmode.EventTypeErrorBadMessage:
				s.log.Warn("slack_ignored", "reason", "malformed_or_unsupported_payload")
				// The SDK can reject an unsupported inner event before exposing a
				// Request. ACK only when the envelope itself can be decoded.
				if bad, ok := event.Data.(*socketmode.ErrorBadMessage); ok && verified {
					var req socketmode.Request
					if json.Unmarshal(bad.Message, &req) == nil {
						s.ack(ctx, req.EnvelopeID)
					}
				}
			default:
				if !verified || event.Request == nil {
					continue
				}
				if err := s.handle(ctx, *event.Request, sink); err != nil {
					return err
				}
			}
		}
	}
}

func (s *Source) handle(ctx context.Context, req socketmode.Request, sink gateway.EventSink) error {
	if req.EnvelopeID == "" {
		return nil
	}
	start := time.Now()
	if s.handleElicitationInteraction(ctx, req) {
		return nil
	}
	if req.Type == socketmode.RequestTypeEventsAPI {
		m, reason := normalize(req.Payload, s.route, s.botUserID)
		if reason != "" {
			s.log.Info("slack_ignored", "reason", reason)
		} else {
			acceptCtx, cancel := context.WithTimeout(ctx, time.Second)
			result, err := sink.Accept(acceptCtx, m)
			acceptErr := acceptCtx.Err()
			cancel()
			if err != nil {
				gateway.LogStorageError(s.log, err)
				if errors.Is(err, context.DeadlineExceeded) && acceptErr == context.DeadlineExceeded && ctx.Err() == nil {
					// The attempt remains unacknowledged and may have an unknown
					// commit outcome. Only durable jobs and existing event deduplication
					// determine subsequent execution; do not replay it here.
					s.log.Warn("slack_intake_timeout", "event_id", m.EventID, "envelope_id", req.EnvelopeID,
						"duration_ms", time.Since(start).Milliseconds(), "retry_attempt", req.RetryAttempt,
						"reason", "accept_budget_exceeded", "ack_state", "not_sent")
					return nil
				}
				return fmt.Errorf("%w; envelope not acknowledged", gateway.ErrIntakePersistence)
			}
			if !result.Accepted && !result.Duplicate && !result.Ignored {
				return fmt.Errorf("%w: intake returned no disposition; envelope not acknowledged", gateway.ErrIntakePersistence)
			}
			s.log.Info("slack_intake", "event_id", m.EventID, "workspace_id", m.WorkspaceID, "channel_id", m.ChannelID, "author_id", m.AuthorID, "duplicate", result.Duplicate, "ignored", result.Ignored)
		}
	}
	s.ack(ctx, req.EnvelopeID)
	s.log.Info("slack_envelope_handled", "duration_ms", time.Since(start).Milliseconds())
	return nil
}

func (s *Source) ack(ctx context.Context, id string) {
	if id == "" {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if s.session.AckCtx(ctx, id, nil) != nil {
		s.log.Warn("slack_ack_failed")
	}
}
