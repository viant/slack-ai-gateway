package runtime

import (
	"context"
	"log/slog"
	"sync/atomic"

	"github.com/viant/slack-ai-gateway/internal/gateway"
)

// Keep admission closed until both the directory has recovered and pending
// prompts have been converted to durable manual-resend notices. Probes run
// independently, so a quick recovery cannot race ahead of this disposition.
type slackAdmission struct {
	recovery gateway.SlackRecovery
	swept    atomic.Uint64
}

func (a *slackAdmission) Epoch() uint64 { return a.recovery.Epoch() }

func (a *slackAdmission) Blocked() bool {
	return a.recovery.Blocked() || a.swept.Load() != a.Epoch()
}

func (a *slackAdmission) watch(ctx context.Context, store gateway.Store, changed func(), log *slog.Logger) error {
	signals := a.recovery.Changes()
	paused := false
	for ctx.Err() == nil {
		epoch := a.Epoch()
		if a.swept.Load() != epoch {
			paused = true
			changed()
			if err := store.FailUnstarted(ctx, gateway.SlackUnavailableReason); err != nil {
				return err
			}
			a.swept.Store(epoch)
		}
		if paused && !a.Blocked() {
			paused = false
			changed()
			log.Info("slack_queue_resumed")
		}
		select {
		case <-ctx.Done():
			return nil
		case _, ok := <-signals:
			if !ok {
				return nil
			}
		}
	}
	return nil
}
