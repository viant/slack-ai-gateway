package gateway

import (
	"context"
	"time"
)

// PreparedOutbound owns an immutable claimed snapshot. Preparation performs only
// local storage work; Send performs policy/network work without a thread owner.
type PreparedOutbound struct {
	send         func(context.Context) OutboundResult
	notSent      func(error) OutboundResult
	ContextOwned bool
	context      context.Context
	release      func()
}

func (p *PreparedOutbound) Send(ctx context.Context) OutboundResult { return p.send(p.Context(ctx)) }

// AcquireContext runs in the same owner command as the native claim. The parent
// is the runtime lifetime, not the short preparation/transaction deadline.
func (p *PreparedOutbound) AcquireContext(ctx context.Context, store Store) error {
	if !p.ContextOwned || p.release != nil {
		return nil
	}
	var err error
	p.context, p.release, err = AcquireContext(ctx, store)
	if err != nil && p.notSent != nil {
		// The claim is already durable. Let the normal receipt stage record
		// known non-submission with its fresh, detached save deadline.
		p.context = nil
		p.send = func(context.Context) OutboundResult { return p.notSent(err) }
		return nil
	}
	return err
}

func (p *PreparedOutbound) Context(ctx context.Context) context.Context {
	if p.context != nil {
		return p.context
	}
	return ctx
}

func (p *PreparedOutbound) Release() {
	if p.release != nil {
		p.release()
	}
}

// OutboundResult separates a known network outcome from its durable receipt.
// The bot permit remains held until Commit finishes. Err is reported afterward;
// a Commit error is a storage failure and takes precedence over Err.
type OutboundResult struct {
	NotBefore time.Time
	Err       error
	commit    func(context.Context, Store) error
}

func (r OutboundResult) Commit(ctx context.Context, local Store) error {
	if r.commit == nil {
		return nil
	}
	return r.commit(ctx, local)
}

func commitOutbound(ctx context.Context, store Store, result OutboundResult) error {
	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	if err := InThread(saveCtx, store, func(local Store) error { return result.Commit(saveCtx, local) }); err != nil {
		return err
	}
	return result.Err
}
