package gateway

import "context"

func (s *outboundPhaseLocal) FinishDelivery(_ context.Context, _ SlackOutgoingMessage, result DeliveryResult) error {
	s.check()
	s.parent.done = "pending"
	if result.Outcome == DeliveryOutcomeDelivered {
		s.parent.done = "delivered"
	} else if result.Outcome == DeliveryOutcomeRejected && result.RateLimitedUntil.IsZero() {
		s.parent.done = "abandoned"
	}
	return nil
}

func (*deliveryMemoryStore) FinishDelivery(context.Context, SlackOutgoingMessage, DeliveryResult) error {
	return nil
}

func (s *accountNoticeStore) FinishDelivery(_ context.Context, d SlackOutgoingMessage, result DeliveryResult) error {
	if result.Outcome == DeliveryOutcomeDelivered {
		s.delivered = d.ID
	} else {
		s.retry = result.FinishedAt.Add(DeliveryRetryDelay(d.Attempts))
	}
	return nil
}

func (s *cleanupDeliveryStore) FinishDelivery(_ context.Context, _ SlackOutgoingMessage, result DeliveryResult) error {
	s.delivered = result.Outcome == DeliveryOutcomeDelivered
	return nil
}
