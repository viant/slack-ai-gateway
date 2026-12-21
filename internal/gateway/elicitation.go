package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"
)

var (
	ErrElicitationResolved = errors.New("this form has already been completed")
	ErrElicitationInvalid  = errors.New("the form response was not accepted")
)

const (
	DeliveryElicitationNotice = "elicitation_notice"
	MaxElicitationAttempts    = 3
)

// Elicitation preserves the native producer's schema; the Slack adapter owns
// presentation compatibility and Core remains responsible for validation.
type Elicitation struct {
	Status          string          `json:"status,omitempty"`
	ID              string          `json:"id"`
	Message         string          `json:"message"`
	Schema          json.RawMessage `json:"schema"`
	Mode            string          `json:"mode,omitempty"`
	URL             string          `json:"url,omitempty"`
	ConversationURL string          `json:"conversationUrl,omitempty"`
	Deadline        *time.Time      `json:"deadline,omitempty"`
}

// ElicitationClient is optional: generic AG-UI keeps its existing contract.
type ElicitationClient interface {
	ListPendingElicitations(context.Context, string) ([]Elicitation, error)
	ResolveElicitation(context.Context, string, string, json.RawMessage) error
}

// A key is only a locator. Authorization always uses the original stored job.
type ElicitationKey struct {
	JobID    int64  `json:"jobId"`
	NativeID string `json:"elicitationId"`
}

type ElicitationRecord struct {
	ID int64
	ElicitationKey
	Job           *GatewayJob
	Binding       *ConversationBinding
	Request       Elicitation
	SchemaHash    string
	State         string
	LastError     string
	Response      json.RawMessage
	InvitationTS  string
	ViewID        string
	ViewHash      string
	ClaimCount    int
	Attempts      int
	NextAttemptAt time.Time
}

type ElicitationStore interface {
	ObserveElicitation(context.Context, int64, Elicitation, ReplyPart) error
	GetElicitation(context.Context, ElicitationKey) (*ElicitationRecord, error)
	QueueElicitationResponse(context.Context, ElicitationKey, string, string, json.RawMessage, string, string) error
	ActivateElicitationResponse(context.Context, ElicitationKey, string) error
	ClaimElicitationResponse(context.Context) (*ElicitationRecord, error)
	FinishElicitationResponse(context.Context, ElicitationKey, int, string, time.Time, string) error
}

// Interaction metadata comes from the verified Socket Mode installation. It
// never grants access to another author's form or backend account.
type ElicitationInteraction struct {
	AppID, WorkspaceID, UserID, ChannelID, MessageTS string
	Reference, ViewID, ViewHash                      string
	SchemaHash                                       string
}

type ElicitationViewData struct {
	DisplayName string
	Reference   string
	Request     Elicitation
	SchemaHash  string
	URL         string
	Response    json.RawMessage
	State       string
}

type ElicitationInteractionHandler interface {
	OpenElicitation(context.Context, ElicitationInteraction) (*ElicitationViewData, error)
	SnapshotElicitation(context.Context, ElicitationInteraction) (*ElicitationViewData, error)
	SubmitElicitation(context.Context, ElicitationInteraction, string, json.RawMessage) error
	ActivateElicitation(context.Context, ElicitationInteraction) error
}

// UI keeps Slack blocks/views and field mapping in the Slack adapter. Durable
// records contain only schema, exact response and IDs, never trigger tokens.
type ElicitationUI interface {
	ElicitationInvitation(ElicitationViewData) ReplyPart
	UpdateElicitationView(context.Context, ElicitationRecord, string) error
}

// Hash presentation semantics without depending on producer JSON whitespace or
// object key order. This is a freshness fingerprint, not schema validation.
func ElicitationSchemaHash(raw json.RawMessage) string {
	var value any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	canonical := []byte(raw)
	if decoder.Decode(&value) == nil {
		if encoded, err := json.Marshal(value); err == nil {
			canonical = encoded
		}
	}
	digest := sha256.Sum256(canonical)
	return hex.EncodeToString(digest[:])
}
