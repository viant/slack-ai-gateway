package userauth

import "github.com/viant/slack-ai-gateway/internal/gateway"

var _ gateway.ConversationURLProvider = (*Service)(nil)

// ConversationURL is independent of user sessions, login and backend requests.
func (s *Service) ConversationURL(conversationID string) string {
	if provider, ok := s.options.Broker.(gateway.ConversationURLProvider); ok {
		return provider.ConversationURL(conversationID)
	}
	return ""
}
