package datly_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

// Only maintenance timing is controlled here. Claims, binding creation, query
// dispatch, outbox claims and receipts use the production native Store paths.
func TestRetiredNativeQueryCannotRestorePurgedJobOrSubmitLatePrompt(t *testing.T) {
	f := newRetentionFixture(t, "sqlite")
	ctx := context.Background()
	m := storetest.Message("retire-before-send", "retired-root", "alice")
	m.StatusMode = gateway.StatusMessage
	_, err := f.store.Enqueue(ctx, m)
	storetest.Must(t, err)
	native := gateway.ForThread(f.store, m.PhysicalThread())
	w := f.worker
	w.Store = native
	var run func() error
	w.Execute = func(task func() error) { run = task }
	worked, err := w.Step(ctx)
	storetest.Must(t, err)
	if !worked || run == nil {
		t.Fatal("native claim did not dispatch a query")
	}
	binding, err := native.GetBinding(ctx, m.ThreadKey)
	storetest.Must(t, err)
	var jobID int64
	storetest.Must(t, f.db.QueryRow("SELECT id FROM gateway_job WHERE slack_event_id=?", m.EventID).Scan(&jobID))
	lifetime := native.(gateway.ThreadContextLifetime)
	late, releaseLate, err := lifetime.AcquireContext(ctx)
	storetest.Must(t, err)
	defer releaseLate()
	now := time.Now().UTC().Truncate(time.Millisecond)
	_, err = f.db.Exec("UPDATE conversation_binding SET gateway_binding_state='closed',retention_delete_started_at=? WHERE id=?", now, binding.ID)
	storetest.Must(t, err)
	storetest.Must(t, lifetime.RetireContext(ctx))
	_, err = f.db.Exec("DELETE FROM gateway_job WHERE id=?", jobID)
	storetest.Must(t, err)
	if err := native.Complete(context.WithoutCancel(late), jobID, "old-run", "late", []gateway.ReplyPart{{Text: "late", Format: gateway.ReplyPlain}}); !errors.Is(err, gateway.ErrThreadRetiring) {
		t.Fatalf("late native completion reached missing job: %v", err)
	}
	releaseLate()
	if err := run(); !errors.Is(err, gateway.ErrThreadRetiring) {
		t.Fatalf("query retirement=%v", err)
	}
	storetest.Must(t, lifetime.DrainContext(ctx))
	if len(f.inputs()) != 0 {
		t.Fatal("retired asynchronous query reached the backend")
	}
	var count int
	storetest.Must(t, f.db.QueryRow("SELECT COUNT(*) FROM gateway_job WHERE id=?", jobID).Scan(&count))
	if count != 0 {
		t.Fatal("late completion recreated a purged job")
	}
}

type retentionReceiptSender struct{}

func (retentionReceiptSender) Send(context.Context, gateway.SlackOutgoingMessage) (string, error) {
	return "900.000001", nil
}

func TestRetiredBoundReceiptDoesNotBlockUnboundExpiredThreadReply(t *testing.T) {
	f := newRetentionFixture(t, "sqlite")
	ctx := context.Background()
	m := storetest.Message("bound-receipt", "receipt-root", "alice")
	m.StatusMode = gateway.StatusMessage
	_, err := f.store.Enqueue(ctx, m)
	storetest.Must(t, err)
	native := gateway.ForThread(f.store, m.PhysicalThread())
	w := f.worker
	w.Store = native
	_, err = w.Step(ctx)
	storetest.Must(t, err)
	binding, err := native.GetBinding(ctx, m.ThreadKey)
	storetest.Must(t, err)
	delivery := &gateway.DeliveryWorker{Store: native, Sender: retentionReceiptSender{}}
	var prepared *gateway.PreparedOutbound
	storetest.Must(t, gateway.InThread(ctx, native, func(local gateway.Store) error {
		var err error
		prepared, err = delivery.Prepare(ctx, local)
		if err == nil && prepared != nil {
			err = prepared.AcquireContext(ctx, local)
		}
		return err
	}))
	if prepared == nil || !prepared.ContextOwned {
		t.Fatal("bound send lost its native ownership metadata")
	}
	defer prepared.Release()
	receipt := prepared.Send(ctx)
	lifetime := native.(gateway.ThreadContextLifetime)
	now := time.Now().UTC().Truncate(time.Millisecond)
	_, err = f.db.Exec("UPDATE conversation_binding SET gateway_binding_state='closed',retention_delete_started_at=? WHERE id=?", now, binding.ID)
	storetest.Must(t, err)
	storetest.Must(t, lifetime.RetireContext(ctx))
	_, err = f.db.Exec("DELETE FROM gateway_job WHERE conversation_binding_id=?", binding.ID)
	storetest.Must(t, err)
	if err := receipt.Commit(context.WithoutCancel(prepared.Context(ctx)), native); !errors.Is(err, gateway.ErrThreadRetiring) {
		t.Fatalf("late receipt reached a deleted delivery: %v", err)
	}
	prepared.Release()
	storetest.Must(t, lifetime.DrainContext(ctx))
	next := storetest.Message("expired-reply", "receipt-root", "alice")
	next.StatusMode = gateway.StatusMessage
	_, err = native.Enqueue(ctx, next)
	storetest.Must(t, err)
	worked, err := delivery.Step(ctx)
	storetest.Must(t, err)
	if !worked {
		t.Fatal("context retirement blocked the unbound expired-thread reply")
	}
	var bindingID *int64
	var deliveryState string
	storetest.Must(t, f.db.QueryRow("SELECT j.conversation_binding_id,d.slack_delivery_state FROM gateway_job j JOIN slack_outgoing_message d ON d.job_id=j.id WHERE j.slack_event_id=?", next.EventID).Scan(&bindingID, &deliveryState))
	if bindingID != nil || deliveryState != "delivered" {
		t.Fatal("expired-thread reply was bound or not delivered")
	}
}
