package agently

import "github.com/viant/slack-ai-gateway/internal/gateway"

var _ gateway.ConversationURLProvider = (*Manager)(nil)

// ConversationURL does not acquire a client or require backend readiness.
func (m *Manager) ConversationURL(conversationID string) string {
	factory, _, _ := m.snapshot()
	if provider, ok := factory.(gateway.ConversationURLProvider); ok {
		return provider.ConversationURL(conversationID)
	}
	return ""
}

// ConversationURL uses the broker's canonical backend factory, without creating
// or attaching a user's browser session.
func (b *BrowserBroker) ConversationURL(conversationID string) string {
	return conversationURL(b.base, conversationID)
}
