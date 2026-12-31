package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/viant/agently-core/sdk"
)

var (
	ErrDenied   = errors.New("access denied")
	ErrConflict = errors.New("state or identity conflict")
	// ErrBackendProtocol marks an unsafe identity/response or permanent API failure.
	// Transient errors are reconciled by read-only polling, never query replay.
	// Permanent errors close local handling of the affected thread.
	ErrBackendProtocol = errors.New("backend response requires review")
	// ErrBackendAuth is handled by the shared backend connection lifecycle.
	ErrBackendAuth = errors.New("Backend session or execution identity rejected")
	// User authentication failures affect the original Slack author only. They
	// never transition the integration-wide backend connection lifecycle.
	ErrUserAuthenticationRequired    = errors.New("Sign in to continue")
	ErrUserAuthenticationUnavailable = errors.New("User authentication is temporarily unavailable")
	ErrBackendUnavailable            = errors.New("The agent backend is temporarily unavailable")
	ErrSlackAuth                     = errors.New("Slack credentials rejected; runtime stopped")
	ErrMetadataUnavailable           = errors.New("Slack policy metadata unavailable")
	// ErrConversationNotSent is attached only where the creating POST is known
	// not to have reached the transport. Authentication errors alone cannot
	// distinguish that case from an ambiguous result of a dispatched mutation.
	ErrConversationNotSent = errors.New("conversation creation was not submitted")
	// ErrQueryNotSent is invocation-local evidence that a fresh Query failed
	// before its chat POST entered the underlying transport. ReadTurn must never
	// produce it; an absent backend run is not evidence of non-submission.
	ErrQueryNotSent = errors.New("query was not submitted")
)

// CreationNotSubmittedReason is a private storage command disposition. Storage
// atomically releases a proven unsent creation and records backend_unavailable;
// it is never a persisted execution state or a reason supplied by Slack.
const CreationNotSubmittedReason = "creation_not_submitted"

type ThreadKey struct {
	WorkspaceID string
	ChannelID   string
	RootTS      string
}

type MessageSurface string

const (
	SurfaceChannel       MessageSurface = "channel"
	SurfaceDirectMessage MessageSurface = "direct_message"
)

// Empty preserves the channel semantics of existing in-process callers.
func (m Message) MessageSurface() MessageSurface {
	if m.Surface == "" {
		return SurfaceChannel
	}
	return m.Surface
}

// Message is transport-neutral. Text has the bot mention removed by the adapter.
// Only verified transport events may populate these fields; this is not a public API.
type Message struct {
	ThreadKey
	JobKind        JobKind
	StatusMode     StatusMode
	Surface        MessageSurface
	AppID          string
	EventID        string
	AuthorID       string
	MessageTS      string
	Text           string
	Mentioned      bool
	Bot            bool
	Edited         bool
	Deleted        bool
	ExternalShared bool
	HasAttachments bool
	Files          []SlackFile
	// BackendReason is a local intake disposition, never supplied by Slack or
	// an AI model. Storage persists the terminal notice and event atomically.
	BackendReason string
}

type Decision struct {
	Mode        string
	PrincipalID string
	OwnerID     string
}

type ConversationBinding struct {
	ID int64
	ThreadKey
	Decision
	ConversationID   string
	State            string
	ProtocolMessages json.RawMessage
	ProtocolState    json.RawMessage
}

type GatewayJob struct {
	ID int64
	Message
	Attachments           []JobAttachment
	HasElicitation        bool
	ConversationBindingID int64
	Decision
	GatewayRequestID                 string
	State                            string
	ContextClosed                    bool
	Result                           string
	Reason                           string
	BackendSubmissionStartedAt       time.Time
	BackendObservedState             string
	BackendObservedAt                time.Time
	BackendObservationUncertainSince time.Time
	PollAttempts                     int
	ClaimCount                       int
	// CreationNotSent is in-process evidence from the current create attempt.
	// It is never reconstructed from a stored state or a generic HTTP error.
	CreationNotSent bool `json:"-"`
	// QueryNotSent fences trusted evidence from this fresh Query invocation.
	// It is never recovered from durable state or accepted from Slack.
	QueryNotSent *QueryNotSentProof `json:"-"`
}

// QueryNotSentProof binds a client's definite non-submission to the current
// durable execution claim. Storage validates every identity before clearing a
// provisional submission marker in its existing transaction.
type QueryNotSentProof struct {
	ThreadKey
	Decision
	JobID                 int64
	GatewayRequestID      string
	ClaimCount            int
	ConversationBindingID int64
	ConversationID        string
}

type ReplyFormat string

const (
	ReplyPlain    ReplyFormat = "plain"
	ReplyMarkdown ReplyFormat = "markdown"
)

type ReplyPart struct {
	Text   string
	Format ReplyFormat
	Blocks string
}

type SlackOutgoingMessage struct {
	ID                      int64
	JobID                   int64
	ParentOutgoingMessageID int64
	MarkdownSplitDepth      int
	ConversationBindingID   int64
	ContextOwned            bool
	ThreadKey
	// Surface is reconstructed from the original persisted job, never from an ID prefix.
	Surface  MessageSurface
	Part     int
	Text     string
	Format   ReplyFormat
	Blocks   string
	Kind     string
	State    string
	SlackTS  string
	Attempts int
	// FinalizeOnly consumes no new attempt and must never submit a Slack POST.
	// It closes legacy failures or publications whose durable budget is exhausted.
	FinalizeOnly bool
}

// DeliveryContext is reconstructed from the original durable job and binding,
// not from destination fields supplied by a caller or an AI model.
type DeliveryContext struct {
	Message             Message
	ConversationBinding *ConversationBinding
	// These facts are reconstructed from the original durable assignment and
	// job. They are never supplied by Slack or a model.
	IntegrationActive       bool
	IntegrationPrincipalID  string
	IntegrationIdentityMode string
	TerminationReason       string
	Kind                    string
}

const (
	DeliveryResponse             = "response"
	DeliveryIntegrationNotice    = "integration_notice"
	DeliveryAuthenticationNotice = "authentication_notice"
	DeliveryResponseTruncated    = "response_truncated"
	DeliveryFailureNotice        = "delivery_failure_notice"
)

func IntegrationTermination(reason string) bool {
	return reason == "integration_changed" || reason == "integration_removed"
}

func IntegrationNotice(reason string) string {
	if reason == "integration_removed" {
		return "This conversation was closed because the integration was removed. Start a new thread with an available agent to continue."
	}
	return "This conversation was closed because the integration configuration changed. Start a new thread to continue."
}

type DeliveryPolicy interface {
	AuthorizeDelivery(context.Context, DeliveryContext, bool) error
}

type AcceptResult struct {
	Accepted  bool
	Duplicate bool
	Ignored   bool
}

type EventSink interface {
	Accept(context.Context, Message) (AcceptResult, error)
}

type AccessPolicy interface {
	Authorize(context.Context, Message, *ConversationBinding) (Decision, error)
}

type Query struct {
	ConversationID   string
	MessageID        string
	AgentID          string
	Text             string
	Attachments      []FileReference
	ProtocolMessages json.RawMessage
	ProtocolState    json.RawMessage
}

// ProtocolSnapshot is the native protocol projection after a completed run.
// It is committed with the final result and outbox, never independently.
type ProtocolSnapshot struct {
	Messages json.RawMessage
	State    json.RawMessage
}

type Turn struct {
	// ID is the stable gateway request ID. Adapters resolve backend-native turn
	// identities without changing the worker's durable correlation key.
	ID          string
	State       string // queued, running, completed, failed, canceled, waiting_for_user, unknown
	Content     string
	Elicitation *Elicitation
	// ConversationURL is an optional browser link supplied by the backend adapter.
	// It is presentation metadata, never an execution or authorization identity.
	ConversationURL string
	// ResourceBaseURL is the configured backend address, including any deployment
	// prefix. It is transient presentation metadata, not an authorization identity.
	ResourceBaseURL  string
	ProtocolMessages json.RawMessage
	ProtocolState    json.RawMessage
	// StandaloneMessages contains only native public messages of this completed
	// turn, in canonical order; execution narration and the final are excluded.
	StandaloneMessages []*sdk.TurnMessageState
}

// CreateConversationInput carries metadata for a new backend conversation.
// Adapters without a title API may ignore Title.
type CreateConversationInput struct {
	AgentID string
	Title   string
}

type AgentlyClient interface {
	CreateConversation(context.Context, CreateConversationInput) (string, error)
	Query(context.Context, Query, func(Turn) error) (Turn, error)
	ReadTurn(context.Context, string, string, func(Turn) error) (Turn, error)
}

// ExecutionIdentity selects a credential in its original Slack-user namespace.
// PrincipalID is the already-bound backend subject; two Slack users can have
// the same subject without sharing their private credential sessions.
type ExecutionIdentity struct {
	PrincipalID string
	SlackUserID string
}

type AgentlyClientFactory interface {
	ForIdentity(context.Context, ExecutionIdentity) (AgentlyClient, error)
}

// UserAuthentication is separate from the integration-wide backend lifecycle.
// RequireLogin atomically records an actionable outbox notice and the job's
// not-submitted or read-only reconciliation disposition.
type UserAuthentication interface {
	Resolve(context.Context, string, string) (string, error)
	RequireLogin(context.Context, *GatewayJob) error
	Unavailable(context.Context, *GatewayJob) error
	Account(context.Context, *GatewayJob) error
}

// AccountStore uses the same durable jobs and outbox as prompts, with an
// independent claim so a pending backend operation cannot block account access.
type AccountStore interface {
	ClaimAccountJob(context.Context) (*GatewayJob, error)
	FinishAccount(context.Context, int64, string) error
}

// AccountPolicy checks Slack admission without resolving a backend identity.
type AccountPolicy interface {
	AuthorizeAccount(context.Context, Message) error
}

type BackendState string

const (
	BackendStarting   BackendState = "starting"
	BackendReady      BackendState = "ready"
	BackendRecovering BackendState = "recovering"
	BackendBlocked    BackendState = "blocked"
)

type BackendAvailability interface {
	State() BackendState
}

// BackendLifecycle owns one shared authentication/recovery flow. WithReady
// serializes durable start markers against a transition out of readiness;
// callers never perform network operations inside its callback.
type BackendLifecycle interface {
	BackendAvailability
	AgentlyClientFactory
	Run(context.Context) error
	WithReady(func() error) error
}

func BackendReason(state BackendState) string {
	if state == BackendReady {
		return ""
	}
	if state == BackendBlocked {
		return "backend_blocked"
	}
	return "backend_unavailable"
}

const SlackUnavailableReason = "slack_unavailable"

func BackendNotice(reason string) string {
	if reason == SlackUnavailableReason {
		return "Slack was temporarily unavailable. Your question was not submitted. Please send it again in this thread, including any files."
	}
	if reason == "backend_blocked" {
		return "The agent is currently unavailable. An administrator needs to resolve the connection issue. Your question was not submitted. Please try again after the connection is restored."
	}
	return "The agent backend is temporarily unavailable. Your question was not submitted. Please try again later."
}

// SlackSender receives a persisted reply, never a model instruction to publish.
type SlackSender interface {
	Send(context.Context, SlackOutgoingMessage) (string, error)
}

// Store operations are workflow-specific. Claims and result/outbox writes must
// be atomic. Implementations must serialize unresolved queries within a thread.
type Store interface {
	StatusStore
	Enqueue(context.Context, Message) (bool, error)
	// FailUnstarted atomically ends unsubmitted work with a durable Slack notice.
	// Started/uncertain external operations are left for read-only reconciliation.
	FailUnstarted(context.Context, string) error
	GetBinding(context.Context, ThreadKey) (*ConversationBinding, error)
	ClaimJob(context.Context) (*GatewayJob, error)
	BindJob(context.Context, int64, Decision) (*ConversationBinding, error)
	BeginCreate(context.Context, int64) error
	SetConversation(context.Context, int64, string) error
	BeginQuery(context.Context, int64) error
	SchedulePoll(context.Context, int64, time.Time) error
	// DeferSlackAuthorization releases a submitted query for another access
	// check without changing its marker or backend observation history.
	DeferSlackAuthorization(ctx context.Context, jobID int64, claimCount int, retryAt time.Time) error
	Complete(context.Context, int64, string, string, []ReplyPart, ...ProtocolSnapshot) error
	// CloseThread ends local handling of unresolved work and its queued questions.
	// It returns true only when this invocation newly closed the physical thread.
	CloseThread(context.Context, int64, string) (bool, error)
	Reject(context.Context, int64, string, ...ReplyPart) error
	// RejectUnsubmittedQuery ends only the proven unsent fresh Query, preserving
	// its ready conversation binding. It shares Reject's native transaction.
	RejectUnsubmittedQuery(context.Context, QueryNotSentProof, string) error
	ClaimDelivery(context.Context) (*SlackOutgoingMessage, error)
	GetDeliveryContext(context.Context, SlackOutgoingMessage) (*DeliveryContext, error)
	// FinishDelivery fences the receipt by its immutable claim and atomically
	// records history, retry/finalization, and any replacement or final notice.
	FinishDelivery(context.Context, SlackOutgoingMessage, DeliveryResult) error
	Delivered(context.Context, int64, string) error
	DeliveryUnknown(context.Context, int64) error
	RetryDelivery(context.Context, int64, time.Time) error
	FailDelivery(context.Context, int64) error
	DeliveryNotBefore(context.Context, string) (time.Time, error)
	// Recover runs once, with exclusive ownership, before starting any workers.
	Recover(context.Context) error
}
