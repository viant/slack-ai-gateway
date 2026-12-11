package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestActorDelivery041LogsKnownACKWhenNativeReceiptCannotCommit(t *testing.T) {
	f := newActorOutboundFixture(t, 1, 1)
	identity := f.identities[0]
	want := &gateway.StorageError{Operation: "finish_delivery", TransactionState: "rolled_back", Cause: errors.New("password=privateStorageFailure")}
	control := f.control(identity, "thread-0")
	control.hold, control.commitError = 2, want
	var logs bytes.Buffer
	worker := &gateway.DeliveryWorker{Sender: actorBotSender{identity.AppID, f.sender},
		Policy: storetest.Policy(identity.AppID, "T", "shared", "C"), Log: slog.New(slog.NewJSONHandler(&logs, nil))}
	r := f.registration(identity, nil)
	r.prepareOutbound = func(ctx context.Context, _ gateway.PhysicalThreadKey, local gateway.Store) (*gateway.PreparedOutbound, error) {
		return worker.Prepare(ctx, local)
	}
	reported := make(chan error, 1)
	r.report = func(_ context.Context, err error) bool {
		if err == nil {
			return false
		}
		reported <- err
		return true
	}
	f.scheduler.register(r)
	actorAwait(t, f.sender.sent)
	actorAwait(t, control.entered)
	control.release()
	if err := actorAwait(t, reported); !errors.Is(err, want) {
		t.Fatalf("native receipt error priority changed: %v", err)
	}
	r.workers.Wait()
	var entry map[string]any
	if err := json.Unmarshal(logs.Bytes(), &entry); err != nil {
		t.Fatalf("missing single observation from active scheduler: %v, log=%s", err, logs.String())
	}
	if entry["msg"] != "delivery_receipt_persistence_failed" || entry["outcome"] != "delivered" || entry["slack_message_id"] != "1.000001" || entry["attempt_number"] != float64(1) || entry["transaction_state"] != "rolled_back" {
		t.Fatalf("scheduler lost the known Slack observation: %+v", entry)
	}
	if strings.Contains(logs.String(), "privateStorageFailure") {
		t.Fatal("scheduler diagnostic leaked the database error")
	}
	snapshot, err := f.scopes[identity.ID].Status(context.Background(), 20)
	storetest.Must(t, err)
	if len(snapshot.SlackDeliveryAttempts) != 1 || snapshot.SlackDeliveryAttempts[0].Outcome != "started" || snapshot.SlackDeliveryAttempts[0].FinishedAt != nil {
		t.Fatalf("failed commit invented a durable receipt: %+v", snapshot.SlackDeliveryAttempts)
	}
	f.sender.mu.Lock()
	calls := f.sender.calls[identity.AppID]
	f.sender.mu.Unlock()
	if calls != 1 {
		t.Fatalf("receipt logging retried the Slack request: %d calls", calls)
	}
}
