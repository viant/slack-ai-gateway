// Package workflow composes the gateway's persistence operations through native
// Datly readers and writers. Its component is private to the embedded runtime.
package workflow

import (
	"encoding/json"
	"time"

	"github.com/viant/slack-ai-gateway/internal/authstate"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storage"
	xdatly "github.com/viant/xdatly"
	"github.com/viant/xdatly/handler"
)

type Component struct {
	Contract xdatly.Component[Input, Output] `component:"Workflow,path=/internal/slack/storage,method=POST,handler=NewWorkflow,connector=slack,internal=true" componentCallPolicy:"imperative"`
}

// Input is a trusted in-process command, never an HTTP or model-controlled body.
type Input struct {
	ElicitationKey       gateway.ElicitationKey
	ElicitationRequest   gateway.Elicitation
	ElicitationResponse  json.RawMessage
	ElicitationHash      string
	ElicitationActor     string
	ElicitationViewID    string
	ElicitationViewHash  string
	ElicitationClaim     int
	AttachmentClaim      gateway.AttachmentClaim
	AttachmentIndex      int
	AttachmentReference  gateway.FileReference
	AuthRequest          authstate.RequireRequest
	AuthSelector         authstate.Selector
	AuthBrowserHash      string
	AuthStateHash        string
	AuthRevision         int64
	SlackUserDisplayName string
	RetentionScan        gateway.RetentionScan
	RetentionCandidate   gateway.RetentionCandidate
	RetentionPolicies    []gateway.RetentionPolicy
	Action               string
	PhysicalThread       *gateway.PhysicalThreadKey
	Scope                int64
	IntegrationName      string
	Integrations         []storage.Integration
	Protocol             []gateway.ProtocolSnapshot
	ID                   int64
	JobClaim             int
	Message              gateway.Message
	Key                  gateway.ThreadKey
	Decision             gateway.Decision
	SlackOutgoingMessage gateway.SlackOutgoingMessage
	DeliveryResult       gateway.DeliveryResult
	Status               gateway.GatewayJobProgress
	StatusResult         gateway.StatusResult
	At                   time.Time
	Text                 string
	GatewayRequestID     string
	QueryNotSent         *gateway.QueryNotSentProof `json:"-"`
	Parts                []gateway.ReplyPart
	Kind                 string
	Limit                int
	Route                gateway.Route
	Principal            string
	AcceptDuplicateRisk  bool
	PreferMessage        bool
}

type Output struct {
	ElicitationRecord    *gateway.ElicitationRecord
	RetentionPage        gateway.RetentionPage
	RetentionResult      gateway.RetentionResult
	RetentionBegun       bool
	UserSession          *authstate.Session
	AccountSnapshot      *authstate.AccountSnapshot
	LoginAttempt         *authstate.Attempt
	AuthThread           *gateway.PhysicalThreadKey
	Inserted             bool
	Duplicate            bool
	ThreadClosed         bool
	ClosedJobs           int
	UnsubmittedJobs      int
	Integrations         []storage.Integration
	GatewayJob           *gateway.GatewayJob
	ConversationBinding  *gateway.ConversationBinding
	SlackOutgoingMessage *gateway.SlackOutgoingMessage
	Context              *gateway.DeliveryContext
	Status               *gateway.GatewayJobProgress
	Snapshot             *storage.Status
	NotBefore            time.Time
	AffectedThreads      []gateway.PhysicalThreadKey
	AccountWork          bool

	// Invocation-local evidence is detached after the owning native transaction
	// finishes. It never becomes part of the storage command's public output.
	reporter    handler.MutationReporter
	changed     bool
	scope       int64
	appID       string
	workspaceID string
}

// WorkChange reports only an executed mutation in a confirmed committed root.
func (o *Output) WorkChange() (bool, int64, string, string) {
	return o.changed, o.scope, o.appID, o.workspaceID
}
