// Package runtime wires transport-neutral gateway components. It knows neither
// Slack credentials nor fake backend implementations.
package runtime

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	slackpresentation "github.com/viant/agently-core/sdk/slack"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/retention"
)

type Source interface {
	Run(context.Context, gateway.EventSink, func()) error
}

type Runtime struct {
	Store                 gateway.Store
	Source                Source
	Route                 gateway.Route
	Policy                gateway.AccessPolicy
	Clients               gateway.AgentlyClientFactory
	Backend               gateway.BackendLifecycle
	Slack                 gateway.SlackRecovery
	UserAuthentication    gateway.UserAuthentication
	Sender                gateway.SlackSender
	AgentID               string
	DisplayName           string
	Log                   *slog.Logger
	StatusMode            gateway.StatusMode
	StatusRefreshInterval time.Duration
	ResponseMode          slackpresentation.ResponseMode
	MaxMarkdownSplitDepth *int
	delivered             atomic.Int64
}

func (r *Runtime) Delivered() int64 { return r.delivered.Load() }

// Run requires exclusive ownership of a migrated Store for its entire lifetime.
// Workers start only after the transport's identity-verified ready signal.
func (r *Runtime) Run(ctx context.Context) (runErr error) {
	if err := r.validate(); err != nil {
		return err
	}
	maintenance := retention.New(r.Store, nil, r.Log)
	if err := maintenance.Prepare(ctx); err != nil {
		return err
	}
	if err := r.Store.Recover(ctx); err != nil {
		return fmt.Errorf("runtime recovery failed")
	}
	if err := r.prepareUnavailable(ctx); err != nil {
		return err
	}
	if owner, ok := r.Store.(interface{ StartThreadOwnership() }); ok {
		owner.StartThreadOwnership()
	}
	scheduler := newWorkScheduler(r.Store.(gateway.WorkPlanner))
	defer func() {
		if err := scheduler.close(); err != nil {
			var local *integrationFailure
			if runErr == nil || errors.As(runErr, &local) {
				runErr = err
			}
		}
	}()
	runCtx, stopRun := context.WithCancel(ctx)
	defer stopRun()
	if maintenance.HasWork() {
		maintenanceCtx, stopMaintenance := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() {
			err := maintenance.Run(maintenanceCtx)
			done <- err
			if err != nil && maintenanceCtx.Err() == nil {
				stopRun()
			}
		}()
		defer func() {
			stopMaintenance()
			if err := <-done; err != nil && !errors.Is(err, maintenanceCtx.Err()) {
				runErr = fmt.Errorf("retention maintenance failed: %w", err)
			}
		}()
	}
	return r.runPrepared(runCtx, scheduler)
}

func (r *Runtime) validate() error {
	if r.Backend != nil {
		r.Clients = r.Backend
	}
	if err := r.ResponseMode.Validate(); err != nil {
		return err
	}
	if r.MaxMarkdownSplitDepth != nil && *r.MaxMarkdownSplitDepth < 0 {
		return fmt.Errorf("Markdown split depth must be nonnegative")
	}
	if r.Store == nil || r.Source == nil || r.Policy == nil || r.Clients == nil || r.Sender == nil {
		return fmt.Errorf("runtime components are incomplete")
	}
	if _, ok := r.Policy.(gateway.DeliveryPolicy); !ok {
		return fmt.Errorf("runtime policy must authorize both queries and deliveries")
	}
	if _, ok := r.Sender.(gateway.StatusSender); !ok {
		return fmt.Errorf("runtime sender must support request statuses")
	}
	if planner, ok := r.Store.(gateway.WorkPlanner); !ok || planner.IntegrationID() <= 0 {
		return fmt.Errorf("runtime storage must support scoped work planning")
	}
	return nil
}

// Startup cleanup finishes before any source or scheduler can admit new work.
// Runtime backend transitions use the same Store's thread-owned fanout later.
func (r *Runtime) prepareUnavailable(ctx context.Context) error {
	if r.Backend != nil {
		if err := r.Store.FailUnstarted(ctx, "backend_unavailable"); err != nil {
			return fmt.Errorf("runtime unavailable-work recovery failed")
		}
	}
	return nil
}

// Terminal drain reuses the scheduler's physical-bot permit and HTTP/receipt
// stages after normal admission has stopped. Global metadata remains read-only.
func (r *Runtime) drainTerminal(ctx context.Context, scheduler *workScheduler, outbound *gateway.OutboundWorker, report func(context.Context, error) bool, fatal func(error)) error {
	if slack := outbound.Status.Slack; slack != nil && slack.Blocked() {
		return nil
	}
	planner, native := r.Store.(gateway.ThreadWorkPlanner)
	if !native {
		for ctx.Err() == nil {
			worked, err := outbound.TerminalStep(ctx)
			if err != nil || !worked {
				return err
			}
		}
		return nil
	}
	var workers sync.WaitGroup
	defer workers.Wait()
	integration := r.Store.(gateway.WorkPlanner).IntegrationID()
	var cursor *gateway.WorkCursor
	for ctx.Err() == nil {
		page, err := planner.WorkPage(ctx, time.Now(), cursor)
		if err != nil {
			return err
		}
		for _, candidate := range page.Candidates {
			if candidate.IntegrationID != integration || !candidate.Thread.Valid() || !candidate.Outbound.ProbeNow {
				continue
			}
			var reported bool
			terminal := &scheduledRuntime{id: integration, ctx: ctx, slack: outbound.Status.Slack, canStart: func() bool { return ctx.Err() == nil },
				threadStore: func(key gateway.PhysicalThreadKey) gateway.Store { return gateway.ForThread(r.Store, key) },
				prepareOutbound: func(ctx context.Context, _ gateway.PhysicalThreadKey, local gateway.Store) (*gateway.PreparedOutbound, error) {
					return outbound.Status.Prepare(ctx, local, "terminal")
				},
				report: func(taskCtx context.Context, err error) bool {
					reported = true
					return report(taskCtx, err)
				}, fatal: fatal, workers: &workers}
			for ctx.Err() == nil {
				reported = false
				worked, err := scheduler.terminal(ctx, terminal, candidate.Thread)
				if err != nil || !worked {
					if err != nil {
						// Accepted flights report before their completion reply;
						// failures before admission still need the outer report.
						if reported {
							return nil
						}
						return err
					}
					break
				}
			}
		}
		cursor = page.Next
		if cursor == nil {
			return nil
		}
	}
	return nil
}

// runPrepared reuses the worker lifecycle after the process owner has recovered
// storage once. Query work stays scoped to this assignment; its Slack bot may
// also publish terminal cleanup for historical assignments.
func (r *Runtime) runPrepared(ctx context.Context, scheduler *workScheduler) error {
	deliveryPolicy := r.Policy.(gateway.DeliveryPolicy)
	statusSender := r.Sender.(gateway.StatusSender)
	log := r.Log
	if log == nil {
		log = slog.Default()
	}
	fatal := make(chan error, 1)
	var sharedFailure atomic.Pointer[error]
	recordFatal := func(err error) {
		var local *integrationFailure
		if !errors.As(err, &local) {
			sharedFailure.CompareAndSwap(nil, &err)
		}
		select {
		case fatal <- err:
		default:
		}
	}
	sourceFailure := func(err error, message string) error {
		if errors.Is(err, gateway.ErrIntakePersistence) {
			failure := errors.New("runtime intake persistence failed")
			recordFatal(failure)
			return failure
		}
		if ctx.Err() != nil && err == nil {
			return nil
		}
		return runtimeFailure(message, true, err)
	}
	stopBackend := func() {}
	if r.Backend != nil {
		backendCtx, cancelBackend := context.WithCancel(ctx)
		backendDone := make(chan struct{})
		go func() {
			defer close(backendDone)
			err := r.Backend.Run(backendCtx)
			gateway.LogStorageError(log, err)
			if err != nil && (backendCtx.Err() == nil || !errors.Is(err, backendCtx.Err())) {
				recordFatal(errors.New("backend connection recovery or storage failed"))
			}
		}()
		stopBackend = func() { cancelBackend(); <-backendDone }
		defer stopBackend()
	}
	workCtx, cancelWork := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelWork()
	sourceCtx, cancelSource := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelSource()
	ready := make(chan struct{})
	var once sync.Once
	sourceDone := make(chan error, 1)
	var slack gateway.SlackAvailability
	var admission *slackAdmission
	if r.Slack != nil {
		admission = &slackAdmission{recovery: r.Slack}
		slack = admission
	}
	if source, ok := r.Source.(interface {
		SetElicitationHandler(gateway.ElicitationInteractionHandler)
	}); ok {
		source.SetElicitationHandler(&gateway.ElicitationService{Store: r.Store, Policy: r.Policy, Clients: r.Clients, DisplayName: r.DisplayName})
	}
	go func() {
		sourceDone <- r.Source.Run(sourceCtx, gateway.Intake{Store: r.Store, Route: r.Route, StatusMode: r.StatusMode, Backend: r.Backend, Slack: slack}, func() { once.Do(func() { close(ready) }) })
	}()
	var backendAuth atomic.Bool
	var slackUnavailable atomic.Bool
	stopClaims := make(chan struct{})
	var workers sync.WaitGroup
	report := func(taskCtx context.Context, err error) bool {
		if err == nil {
			return false
		}
		if gateway.IsExpectedThreadRetirement(err) {
			return false
		}
		gateway.LogStorageError(log, err)
		if taskCtx.Err() != nil && errors.Is(err, taskCtx.Err()) {
			// A local transport stop cancels in-flight claims. Their native
			// cancellation is not evidence that the shared database failed.
			return false
		}
		if r.Backend != nil && (errors.Is(err, gateway.ErrBackendAuth) || errors.Is(err, gateway.ErrBackendUnavailable)) {
			log.Warn("agently_backend_unavailable", "state", r.Backend.State())
			return false
		}

		var issue *gateway.DeliveryIssue
		if errors.As(err, &issue) {
			attrs := []any{"delivery_id", issue.ID, "job_id", issue.JobID, "state", issue.State, "reason", issue.Reason}
			attrs = append(attrs, "attempt_number", issue.AttemptNumber, "operation", issue.Operation, "stage", issue.Stage, "error_origin", issue.ErrorOrigin)
			if issue.Diagnostics != nil {
				attrs = append(attrs, "details", gateway.DeliveryDiagnosticsJSON(*issue.Diagnostics))
			}
			if issue.Category != "" {
				attrs = append(attrs, "category", issue.Category)
			}
			if issue.DurationMS != nil {
				attrs = append(attrs, "duration_ms", *issue.DurationMS)
			}
			if issue.Code != "" {
				attrs = append(attrs, "slack_code", issue.Code)
			}
			if issue.HTTPStatus != 0 {
				attrs = append(attrs, "http_status", issue.HTTPStatus)
			}
			log.Warn("delivery_requires_attention", attrs...)
		} else {
			// Errors from dependencies may carry secrets. Report category only.
			message := "runtime worker or storage failed"
			if errors.Is(err, gateway.ErrBackendAuth) {
				backendAuth.Store(true)
				message = gateway.ErrBackendAuth.Error()
			}
			if errors.Is(err, gateway.ErrSlackAuth) {
				slackUnavailable.Store(true)
				message = gateway.ErrSlackAuth.Error()
			}
			if errors.Is(err, gateway.ErrMetadataUnavailable) {
				slackUnavailable.Store(true)
				message = gateway.ErrMetadataUnavailable.Error()
			}
			var send *gateway.SendError
			if errors.As(err, &send) && send.Kind == gateway.SendCredentials {
				slackUnavailable.Store(true)
				message = "Slack credentials rejected; runtime stopped"
			}
			local := errors.Is(err, gateway.ErrBackendAuth) || errors.Is(err, gateway.ErrSlackAuth) || errors.Is(err, gateway.ErrMetadataUnavailable) || send != nil && send.Kind == gateway.SendCredentials
			recordFatal(runtimeFailure(message, local, err))
			return true
		}
		return false
	}
	// Dispatched steps and observers share one lifetime. A step registers its
	// observer before returning, so shutdown joins every stream before closing Store.
	execute := func(task func() error) {
		workers.Add(1)
		go func() { defer workers.Done(); report(workCtx, task()) }()
	}
	canStart := func() bool {
		select {
		case <-ctx.Done():
			return false
		case <-stopClaims:
			return false
		case <-workCtx.Done():
			return false
		default:
			return true
		}
	}
	var runErr error
	var outbound *gateway.OutboundWorker
	integrationID := r.Store.(gateway.WorkPlanner).IntegrationID()
	sourceJoined := false
	// The source retries temporary preflight and connection errors. Only a
	// verified Socket Mode hello can enable workers, even after a long outage.
	select {
	case <-ready:
		files, _ := r.Source.(gateway.FileDownloader)
		elicitationUI, _ := r.Source.(gateway.ElicitationUI)
		w := gateway.Worker{Store: r.Store, Policy: r.Policy, Clients: r.Clients, Backend: r.Backend, Slack: slack, UserAuthentication: r.UserAuthentication, Files: files, AgentID: r.AgentID, Execute: execute,
			ElicitationUI: elicitationUI,
			ResponseMode:  r.ResponseMode, DisplayName: r.DisplayName, Log: log,
			OnThreadClosed: func(jobID int64, requestID, reason string) {
				log.Warn("thread_closed", "job_id", jobID, "gateway_request_id", requestID, "reason", reason)
			}}
		delivery := gateway.DeliveryWorker{Store: r.Store, Sender: r.Sender, Slack: slack, Policy: deliveryPolicy, DisplayName: r.DisplayName, MaxMarkdownSplitDepth: r.MaxMarkdownSplitDepth, Log: log, OnDelivered: func(d gateway.SlackOutgoingMessage) {
			r.delivered.Add(1)
			log.Info("reply_delivered", "delivery_id", d.ID, "job_id", d.JobID, "kind", d.Kind, "workspace_id", d.WorkspaceID, "channel_id", d.ChannelID, "slack_thread_root_message_id", d.RootTS, "slack_message_id", d.SlackTS)
		}}
		if provider, ok := r.Clients.(gateway.ConversationURLProvider); ok {
			delivery.ConversationURL = provider.ConversationURL
		}
		statuses := &gateway.StatusWorker{Store: r.Store, Sender: statusSender, Policy: deliveryPolicy, Backend: r.Backend, Slack: slack, RefreshInterval: r.StatusRefreshInterval, DisplayName: r.DisplayName, Log: log,
			OnStatus: func(s gateway.GatewayJobProgress, result gateway.StatusResult, now time.Time) {
				attrs := gateway.StatusLogAttrs(s, result, now)
				if result.Reason != "" {
					log.Warn("job_progress", attrs...)
				} else {
					log.Info("job_progress", attrs...)
				}
			}}
		outbound = &gateway.OutboundWorker{SlackOutgoingMessage: &delivery, Status: statuses, Interval: time.Second}
		scheduler.register(&scheduledRuntime{id: integrationID, ctx: workCtx, slack: slack, canStart: canStart,
			query: w.Step, account: w.StepControl, outbound: outbound.Step, nextSend: outbound.NextReadyAt,
			threadStore: func(key gateway.PhysicalThreadKey) gateway.Store { return gateway.ForThread(r.Store, key) },
			queryThread: func(ctx context.Context, key gateway.PhysicalThreadKey) (bool, error) {
				threadWorker := w
				threadWorker.Store = gateway.ForThread(r.Store, key)
				return threadWorker.Step(ctx)
			},
			accountThread: func(ctx context.Context, key gateway.PhysicalThreadKey) (bool, error) {
				threadWorker := w
				threadWorker.Store = gateway.ForThread(r.Store, key)
				return threadWorker.StepControl(ctx)
			},
			prepareOutbound: func(ctx context.Context, _ gateway.PhysicalThreadKey, local gateway.Store) (*gateway.PreparedOutbound, error) {
				return outbound.Prepare(ctx, local)
			},
			report: report, fatal: recordFatal, workers: &workers})
		if admission != nil {
			workers.Add(2)
			go func() {
				defer workers.Done()
				report(sourceCtx, r.Slack.RunRecovery(sourceCtx, log))
			}()
			go func() {
				defer workers.Done()
				report(sourceCtx, admission.watch(sourceCtx, r.Store, func() { scheduler.slackChanged(integrationID) }, log))
			}()
		}
		if backend, ok := r.Backend.(interface{ StateChanges() <-chan struct{} }); ok {
			// The manager coalesces changes for its lifetime. A backend may close
			// its notification channel when that lifetime ends.
			changes := backend.StateChanges()
			workers.Add(1)
			go func() {
				defer workers.Done()
				for {
					select {
					case <-stopClaims:
						return
					case _, open := <-changes:
						if !open {
							return
						}
						scheduler.wake(integrationID)
					}
				}
			}()
		}
		select {
		case <-ctx.Done():
		case runErr = <-fatal:
		case err := <-sourceDone:
			sourceJoined = true
			runErr = sourceFailure(err, "Slack source stopped")
		}
	case <-ctx.Done():
	case runErr = <-fatal:
	case err := <-sourceDone:
		sourceJoined = true
		runErr = sourceFailure(err, "Slack source failed before readiness")
	}
	// Stop ingestion and new claims first. Already started operations can finish
	// and persist their results, but shutdown never drains the entire queue.
	close(stopClaims)
	scheduler.unregister(integrationID)
	cancelSource()
	shutdownDeadline := time.Now().Add(15 * time.Second)
	if runErr != nil {
		cancelWork()
	}
	joined := make(chan struct{})
	go func() { workers.Wait(); close(joined) }()
	grace := time.NewTimer(15 * time.Second)
	select {
	case <-joined:
	case <-grace.C:
		cancelWork()
		<-joined // All adapters must honor cancellation; never close Store under them.
	}
	grace.Stop()
	// Normal workers have joined, so this retains single ownership of outbound
	// writes. Only terminal statuses are attempted within the remaining grace.
	if backendAuth.Load() && !slackUnavailable.Load() && outbound != nil && time.Now().Before(shutdownDeadline) {
		drainCtx, cancel := context.WithDeadline(context.WithoutCancel(ctx), shutdownDeadline)
		if err := r.drainTerminal(drainCtx, scheduler, outbound, report, recordFatal); err != nil {
			report(drainCtx, err)
		}
		cancel()
	}
	if !sourceJoined {
		if err := <-sourceDone; errors.Is(err, gateway.ErrIntakePersistence) {
			runErr = sourceFailure(err, "Slack source stopped")
		}
	}
	// Join the backend owner before inspecting shared failures: its outage
	// callback can discover a database error while other workers are stopping.
	stopBackend()
	select {
	case err := <-fatal:
		if runErr == nil {
			runErr = err
		}
	default:
	}
	// A storage failure discovered while joining an already-stopped integration
	// must still stop the process, even when a Slack failure arrived first.
	if err := sharedFailure.Load(); err != nil {
		runErr = *err
	}
	return runErr
}
