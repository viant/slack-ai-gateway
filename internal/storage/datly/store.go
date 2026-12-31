// Package datly implements gateway persistence through shared embedded graphs.
// The caller prepares the schema and configures the database connector.
package datly

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"sync/atomic"
	"time"

	"github.com/viant/datly/bootstrap/connector"
	dexec "github.com/viant/datly/exec"
	"github.com/viant/datly/spec"
	"github.com/viant/datly/standalone"
	"github.com/viant/datly/standalone/config"
	ar "github.com/viant/slack-ai-gateway/internal/datly/auth/attempts/read"
	aw "github.com/viant/slack-ai-gateway/internal/datly/auth/attempts/write"
	ur "github.com/viant/slack-ai-gateway/internal/datly/auth/sessions/read"
	uw "github.com/viant/slack-ai-gateway/internal/datly/auth/sessions/write"
	br "github.com/viant/slack-ai-gateway/internal/datly/bindings/read"
	bw "github.com/viant/slack-ai-gateway/internal/datly/bindings/write"
	dr "github.com/viant/slack-ai-gateway/internal/datly/deliveries/read"
	dw "github.com/viant/slack-ai-gateway/internal/datly/deliveries/write"
	opc "github.com/viant/slack-ai-gateway/internal/datly/operations/check"
	opn "github.com/viant/slack-ai-gateway/internal/datly/operations/notbefore"
	ops "github.com/viant/slack-ai-gateway/internal/datly/operations/status"
	opw "github.com/viant/slack-ai-gateway/internal/datly/operations/work"
	jr "github.com/viant/slack-ai-gateway/internal/datly/read"
	er "github.com/viant/slack-ai-gateway/internal/datly/read/event"
	rc "github.com/viant/slack-ai-gateway/internal/datly/retention/clear"
	rd "github.com/viant/slack-ai-gateway/internal/datly/retention/delete"
	rp "github.com/viant/slack-ai-gateway/internal/datly/retention/patch"
	rr "github.com/viant/slack-ai-gateway/internal/datly/retention/read"
	sr "github.com/viant/slack-ai-gateway/internal/datly/sessions/read"
	sw "github.com/viant/slack-ai-gateway/internal/datly/sessions/write"
	tgw "github.com/viant/slack-ai-gateway/internal/datly/topology/integrations/write"
	tr "github.com/viant/slack-ai-gateway/internal/datly/topology/read"
	jw "github.com/viant/slack-ai-gateway/internal/datly/write"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storage"
	"github.com/viant/slack-ai-gateway/internal/storage/datly/workflow"
	"github.com/viant/sqlx/io/errx"
	_ "github.com/viant/sqlx/metadata/product/mysql"
	_ "github.com/viant/sqlx/metadata/product/sqlite"
	"github.com/viant/xdatly/handler"
)

type Store struct {
	authLane        chan struct{}
	server          *standalone.Server
	scope           int64
	scopeName       string
	root            *Store
	preferMessage   bool
	work            *workState
	owners          *threadOwners
	thread          *gateway.PhysicalThreadKey
	local           bool
	owner           *threadOwner
	commandDeadline time.Time
	queueWait       time.Duration
	active          atomic.Bool
	readLane        chan struct{}
}

var _ storage.Store = (*Store)(nil)

func Open(ctx context.Context, connection connector.Config) (*Store, error) {
	server, err := standalone.New(ctx, standalone.Options{RequireLinked: true, Holders: []any{&rc.AttemptsComponent{}, &rc.JobComponent{}, &rp.FinishComponent{}, &rc.WriterComponent{}, &rr.ReaderComponent{}, &rd.WriterComponent{}, &rp.WriterComponent{}, &workflow.Component{}, &ar.ReaderComponent{}, &aw.WriterComponent{}, &ur.ReaderComponent{}, &uw.WriterComponent{}, &br.ReaderComponent{}, &bw.WriterComponent{}, &dr.ReaderComponent{}, &dw.WriterComponent{}, &jr.ReaderComponent{}, &er.ReaderComponent{}, &jw.WriterComponent{}, &sr.ReaderComponent{}, &sw.WriterComponent{}, &ops.ReaderComponent{}, &opc.ReaderComponent{}, &opn.ReaderComponent{}, &opw.ReaderComponent{}, &tr.ReaderComponent{}, &tgw.WriterComponent{}}, Config: &config.Config{
		Connector: "slack", Connectors: []connector.Config{connection},
		GoBootstrap: &config.Packages{LinkedOnly: true, Packages: []string{
			"github.com/viant/slack-ai-gateway/internal/datly/...",
			"github.com/viant/slack-ai-gateway/internal/storage/datly/workflow",
		}},
	}})
	if err != nil {
		return nil, fmt.Errorf("cannot open gateway storage")
	}
	if err = server.Reload(ctx, 1); err != nil {
		_ = server.Shutdown(context.Background())
		return nil, fmt.Errorf("cannot initialize gateway storage runtime")
	}
	return &Store{server: server, work: newWorkState(), owners: newThreadOwners(), readLane: make(chan struct{}, 1), authLane: make(chan struct{}, 1)}, nil
}
func (s *Store) Close() error {
	if s != nil && s.root != nil {
		return nil // The owner of the shared runtime closes it once.
	}
	if s == nil || s.server == nil {
		return nil
	}
	if s.owners != nil {
		s.owners.close()
	}
	return s.server.Shutdown(context.Background())
}

var target = dexec.ComponentTarget{Component: spec.Key{Kind: spec.KindComponent, Scope: reflect.TypeFor[workflow.Component]().PkgPath(), Name: "Workflow"}, Route: spec.RouteRef{Method: "POST", Path: "/internal/slack/storage"}}

func (s *Store) call(ctx context.Context, in *workflow.Input) (*workflow.Output, error) {
	if s == nil || s.server == nil {
		return nil, fmt.Errorf("gateway storage is not initialized")
	}
	if s.contextRetired(ctx) {
		return nil, gateway.ErrThreadRetiring
	}
	if s.thread != nil && !s.local {
		var out *workflow.Output
		err := s.InThread(ctx, func(local gateway.Store) error {
			var err error
			out, err = local.(*Store).call(ctx, in)
			return err
		})
		return out, err
	}
	ctx, cancel := s.commandContext(ctx)
	defer cancel()
	if !in.At.IsZero() {
		in.At = in.At.UTC().Truncate(time.Millisecond)
	}
	in.Scope = s.scope
	in.IntegrationName = s.scopeName
	in.PhysicalThread = s.thread
	if s.thread == nil && s.workOwner().active.Load() {
		switch in.Action {
		case "status", "check_bindings", "not_before", "existing_event", "get_binding", "elicitation_get", "auth_session", "auth_account_snapshot", "auth_job", "auth_attempt", "auth_claim", "auth_set_state", "auth_consume", "auth_finish", "auth_fail", "auth_required_session":
		default:
			return nil, fmt.Errorf("runtime mutation requires physical thread ownership")
		}
	}
	value, _, err := s.invokeNative(ctx, in)
	if err != nil {
		return nil, err
	}
	out, ok := value.(*workflow.Output)
	if !ok || out == nil {
		return nil, fmt.Errorf("unexpected storage workflow output %T", value)
	}
	s.workChanged(out, in.Action)
	return out, nil
}
func (s *Store) apply(ctx context.Context, in *workflow.Input) error {
	_, err := s.call(ctx, in)
	return err
}
func (s *Store) Enqueue(ctx context.Context, m gateway.Message) (bool, error) {
	if s == nil || s.server == nil {
		return false, fmt.Errorf("gateway storage is not initialized")
	}
	if !s.local {
		bound := s
		if bound.thread == nil {
			bound = s.ForThread(m.PhysicalThread()).(*Store)
		}
		var inserted bool
		err := bound.InThread(ctx, func(local gateway.Store) error {
			var err error
			inserted, err = local.Enqueue(ctx, m)
			return err
		})
		return inserted, err
	}
	ctx, cancel := s.commandContext(ctx)
	defer cancel()
	// Observe the native root's actual completion before adopting a concurrent
	// duplicate. This never replays a mutation or accepts an uncertain outcome.
	var token [16]byte
	if _, err := rand.Read(token[:]); err != nil {
		return false, err
	}
	value, outcome, err := s.invokeNative(ctx, &workflow.Input{Action: "enqueue", Message: m, Scope: s.scope, PhysicalThread: s.thread, GatewayRequestID: hex.EncodeToString(token[:])})
	if err == nil {
		output, ok := value.(*workflow.Output)
		if !ok || output == nil {
			return false, fmt.Errorf("unexpected storage intake output %T", value)
		}
		s.workChanged(output, "enqueue")
		return output.Inserted, nil
	}
	if outcome.State() != handler.TransactionRolledBack {
		return false, err
	}
	duplicate := errx.IsDuplicateKey(err)
	var validation *handler.Validation
	if !duplicate && errors.As(err, &validation) && len(validation.Violations) == 1 {
		violation := validation.Violations[0]
		// A concurrent insert can become visible to the native unique
		// validator before it reaches SQL. Consume that exact checked event
		// fact, without treating other validation failures as duplicates.
		if violation != nil && violation.Field == "SlackEventId" && violation.Check == "unique" && violation.HasCheckedValue {
			eventID, ok := violation.CheckedValue.(string)
			duplicate = ok && eventID == m.EventID
		}
	}
	if !duplicate {
		return false, err
	}
	existing, lookupErr := s.call(ctx, &workflow.Input{Action: "existing_event", Message: m})
	if lookupErr != nil || !existing.Duplicate {
		return false, err
	}
	return false, nil
}

func (s *Store) GetBinding(ctx context.Context, k gateway.ThreadKey) (*gateway.ConversationBinding, error) {
	o, e := s.call(ctx, &workflow.Input{Action: "get_binding", Key: k})
	if e != nil {
		return nil, e
	}
	return o.ConversationBinding, nil
}
func (s *Store) ClaimJob(ctx context.Context) (*gateway.GatewayJob, error) {
	return s.claimJob(ctx, time.Time{})
}

// ClaimFinalJob rechecks a scheduler hint under the normal thread lock. An
// obsolete hint must never admit a new prompt or ordinary poll during an outage.
func (s *Store) ClaimFinalJob(ctx context.Context, cutoff time.Time) (*gateway.GatewayJob, error) {
	if cutoff.IsZero() {
		return nil, gateway.ErrConflict
	}
	return s.claimJob(ctx, cutoff)
}

func (s *Store) claimJob(ctx context.Context, cutoff time.Time) (*gateway.GatewayJob, error) {
	o, e := s.call(ctx, &workflow.Input{Action: "claim_job", At: cutoff})
	if e != nil {
		return nil, e
	}
	return o.GatewayJob, nil
}
func (s *Store) ClaimAccountJob(ctx context.Context) (*gateway.GatewayJob, error) {
	o, err := s.call(ctx, &workflow.Input{Action: "claim_account_job"})
	if err != nil {
		return nil, err
	}
	return o.GatewayJob, nil
}
func (s *Store) BindJob(ctx context.Context, id int64, d gateway.Decision) (*gateway.ConversationBinding, error) {
	o, e := s.call(ctx, &workflow.Input{Action: "bind_job", ID: id, Decision: d})
	if e != nil {
		return nil, e
	}
	return o.ConversationBinding, nil
}
func (s *Store) GetDeliveryContext(ctx context.Context, d gateway.SlackOutgoingMessage) (*gateway.DeliveryContext, error) {
	o, e := s.call(ctx, &workflow.Input{Action: "delivery_context", SlackOutgoingMessage: d})
	if e != nil {
		return nil, e
	}
	return o.Context, nil
}
func (s *Store) ClaimDelivery(ctx context.Context) (*gateway.SlackOutgoingMessage, error) {
	o, e := s.call(ctx, &workflow.Input{Action: "claim_delivery"})
	if e != nil {
		return nil, e
	}
	return o.SlackOutgoingMessage, nil
}

func (s *Store) FinishDelivery(ctx context.Context, claimed gateway.SlackOutgoingMessage, result gateway.DeliveryResult) error {
	return s.apply(ctx, &workflow.Input{Action: "finish_delivery", ID: claimed.ID, SlackOutgoingMessage: claimed, DeliveryResult: result})
}
func (s *Store) DeliveryNotBefore(ctx context.Context, w string) (time.Time, error) {
	o, e := s.call(ctx, &workflow.Input{Action: "not_before", Key: gateway.ThreadKey{WorkspaceID: w}})
	if e != nil {
		return time.Time{}, e
	}
	return o.NotBefore, nil
}
func (s *Store) ClaimStatus(ctx context.Context, at time.Time, kind string) (*gateway.GatewayJobProgress, error) {
	if s == nil || s.server == nil {
		return nil, fmt.Errorf("gateway storage is not initialized")
	}
	if s.thread != nil && !s.local {
		var result *gateway.GatewayJobProgress
		err := s.InThread(ctx, func(local gateway.Store) error {
			var err error
			result, err = local.ClaimStatus(ctx, at, kind)
			return err
		})
		return result, err
	}
	if s.owner != nil {
		o, err := s.call(ctx, &workflow.Input{Action: "claim_status", At: at, Kind: kind, PreferMessage: s.owner.preferMessage})
		if err != nil {
			return nil, err
		}
		if o.Status != nil {
			s.owner.preferMessage = o.Status.Target == gateway.StatusTargetAgentSession
		}
		return o.Status, nil
	}
	o, e := s.call(ctx, &workflow.Input{Action: "claim_status", At: at, Kind: kind, PreferMessage: s.preferMessage})
	if e != nil {
		return nil, e
	}
	if o.Status != nil {
		s.preferMessage = o.Status.Target == gateway.StatusTargetAgentSession
	}
	return o.Status, nil
}
func (s *Store) GetStatusContext(ctx context.Context, v gateway.GatewayJobProgress) (*gateway.DeliveryContext, error) {
	o, e := s.call(ctx, &workflow.Input{Action: "status_context", Status: v})
	if e != nil {
		return nil, e
	}
	return o.Context, nil
}
func (s *Store) Status(ctx context.Context, limit int) (*storage.Status, error) {
	o, e := s.call(ctx, &workflow.Input{Action: "status", Limit: limit})
	if e != nil {
		return nil, e
	}
	return o.Snapshot, nil
}
func (s *Store) CheckRunBindings(ctx context.Context, r gateway.Route, p string) error {
	// Channel policy belongs to authorization, not this persisted identity check.
	// Pass only the facts consumed by the native reader; a resolver is a runtime
	// capability and must not enter the replayable storage command.
	route := gateway.Route{AppID: r.AppID, WorkspaceID: r.WorkspaceID}
	return s.apply(ctx, &workflow.Input{Action: "check_bindings", Route: route, Principal: p})
}
func (s *Store) ResolveDelivery(ctx context.Context, id int64, action, ts string, risk bool) error {
	return s.apply(ctx, &workflow.Input{Action: "resolve_delivery", ID: id, Kind: action, Text: ts, AcceptDuplicateRisk: risk})
}
func (s *Store) Complete(ctx context.Context, id int64, requestID, result string, parts []gateway.ReplyPart, protocol ...gateway.ProtocolSnapshot) error {
	return s.apply(ctx, &workflow.Input{Action: "complete", ID: id, GatewayRequestID: requestID, Text: result, Parts: parts, Protocol: protocol})
}
func (s *Store) FailUnstarted(ctx context.Context, reason string) error {
	if s.thread == nil && s.workOwner().active.Load() {
		return s.failUnstartedThreads(ctx, reason)
	}
	return s.apply(ctx, &workflow.Input{Action: "fail_unstarted", Text: reason})
}
func (s *Store) FailCleanup(ctx context.Context, reason string) error {
	return s.apply(ctx, &workflow.Input{Action: "fail_cleanup", Text: reason})
}
func (s *Store) RecordObservation(ctx context.Context, id int64, state string, at time.Time) error {
	return s.apply(ctx, &workflow.Input{Action: "observe", ID: id, Text: state, At: at})
}
func (s *Store) FinishStatus(ctx context.Context, v gateway.GatewayJobProgress, r gateway.StatusResult, at time.Time) error {
	// Observations belong to OnStatus/commitFailed, not the native DB command.
	// In particular SlackFailure is an error wrapper, not cloneable row data.
	r.Outcome, r.Failure, r.RetryAfterMS = "", nil, nil
	return s.apply(ctx, &workflow.Input{Action: "finish_status", Status: v, StatusResult: r, At: at})
}
func (s *Store) BeginCreate(ctx context.Context, id int64) error {
	return s.apply(ctx, &workflow.Input{Action: "begin_create", ID: id})
}
func (s *Store) SetConversation(ctx context.Context, id int64, text string) error {
	return s.apply(ctx, &workflow.Input{Action: "set_conversation", ID: id, Text: text})
}

var _ gateway.AttachmentStore = (*Store)(nil)

func (s *Store) BeginAttachmentUpload(ctx context.Context, claim gateway.AttachmentClaim, index int) error {
	return s.apply(ctx, &workflow.Input{Action: "begin_attachment_upload", AttachmentClaim: claim, AttachmentIndex: index})
}
func (s *Store) SaveAttachmentUpload(ctx context.Context, claim gateway.AttachmentClaim, index int, ref gateway.FileReference) error {
	return s.apply(ctx, &workflow.Input{Action: "save_attachment_upload", AttachmentClaim: claim, AttachmentIndex: index, AttachmentReference: ref})
}
func (s *Store) RejectAttachments(ctx context.Context, claim gateway.AttachmentClaim, reason string) error {
	return s.apply(ctx, &workflow.Input{Action: "reject_attachments", AttachmentClaim: claim, Text: reason})
}

func (s *Store) BeginQuery(ctx context.Context, id int64) error {
	return s.apply(ctx, &workflow.Input{Action: "begin_query", ID: id})
}
func (s *Store) SchedulePoll(ctx context.Context, id int64, at time.Time) error {
	return s.apply(ctx, &workflow.Input{Action: "schedule_poll", ID: id, At: at})
}
func (s *Store) DeferSlackAuthorization(ctx context.Context, id int64, claimCount int, at time.Time) error {
	return s.apply(ctx, &workflow.Input{Action: "defer_slack_authorization", ID: id, JobClaim: claimCount, At: at})
}
func (s *Store) CloseThread(ctx context.Context, id int64, reason string) (bool, error) {
	out, err := s.call(ctx, &workflow.Input{Action: "close_thread", ID: id, Text: reason, At: time.Now()})
	if err != nil {
		return false, err
	}
	if out.ThreadClosed {
		slog.Info("thread_closure_persisted", "integration_id", s.scope, "job_id", id, "reason", gateway.ConversationClosureReason(reason), "closed_jobs", out.ClosedJobs, "unsubmitted_jobs", out.UnsubmittedJobs)
	}
	return out.ThreadClosed, nil
}
func (s *Store) Reject(ctx context.Context, id int64, text string, parts ...gateway.ReplyPart) error {
	return s.apply(ctx, &workflow.Input{Action: "reject", ID: id, Text: text, Parts: parts})
}

func (s *Store) RejectUnsubmittedQuery(ctx context.Context, proof gateway.QueryNotSentProof, reason string) error {
	return s.apply(ctx, &workflow.Input{Action: "reject", ID: proof.JobID, Text: reason, QueryNotSent: &proof})
}
func (s *Store) Delivered(ctx context.Context, id int64, text string) error {
	return s.apply(ctx, &workflow.Input{Action: "delivered", ID: id, Text: text})
}
func (s *Store) DeliveryUnknown(ctx context.Context, id int64) error {
	return s.apply(ctx, &workflow.Input{Action: "delivery_unknown", ID: id})
}
func (s *Store) RetryDelivery(ctx context.Context, id int64, at time.Time) error {
	return s.apply(ctx, &workflow.Input{Action: "retry_delivery", ID: id, At: at})
}
func (s *Store) FailDelivery(ctx context.Context, id int64) error {
	return s.apply(ctx, &workflow.Input{Action: "fail_delivery", ID: id})
}
func (s *Store) Recover(ctx context.Context) error {
	out, err := s.call(ctx, &workflow.Input{Action: "recover"})
	if err == nil && out.ClosedJobs > 0 {
		slog.Info("thread_closures_recovered", "closed_jobs", out.ClosedJobs, "unsubmitted_jobs", out.UnsubmittedJobs)
	}
	return err
}
