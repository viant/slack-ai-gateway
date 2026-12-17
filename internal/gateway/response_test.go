package gateway

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/viant/agently-core/sdk"
	presentation "github.com/viant/agently-core/sdk/slack"
)

type presentationStore struct {
	reviewStore
	result string
	parts  []ReplyPart
}

func (s *presentationStore) Complete(_ context.Context, _ int64, _, result string, parts []ReplyPart, _ ...ProtocolSnapshot) error {
	s.result, s.parts = result, parts
	return nil
}

func TestCompletedPresentationBackendURLAttachmentsAndEmptyResult(t *testing.T) {
	const responseURL = "https://portal.example.org/results/result-1?view=full"
	for _, tc := range []struct {
		name                 string
		mode                 presentation.ResponseMode
		state, content, want string
		format               ReplyFormat
	}{
		{"default_raw", "", "completed", "Hello.", "Hello.", ReplyMarkdown},
		{"text", presentation.ResponseSummary, "completed", "Hello.", "Hello.", ReplyMarkdown},
		{"empty_raw", presentation.ResponseRaw, "completed", "", "The query completed without a text response.", ReplyMarkdown},
		{"empty_text", presentation.ResponseSummary, "completed", "", "The query completed without a text response.", ReplyMarkdown},
		{"failure", presentation.ResponseSummary, "failed", "Ignored upstream detail", "The query did not complete successfully.", ReplyPlain},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &presentationStore{}
			w := Worker{Store: s, ResponseMode: tc.mode}
			j := &GatewayJob{ID: 1, GatewayRequestID: "request"}
			j.HasAttachments = true
			if err := w.settle(context.Background(), j, Turn{ID: "request", State: tc.state, Content: tc.content, ConversationURL: responseURL}, nil); err != nil {
				t.Fatal(err)
			}
			bodyIndex := 0
			if tc.state == "completed" {
				bodyIndex = 1
				if len(s.parts) != 2 || s.parts[0].Text != "[View full response]("+responseURL+")" || s.parts[0].Format != ReplyMarkdown {
					t.Fatalf("missing separate conversation link: %+v", s.parts)
				}
			}
			if len(s.parts) != bodyIndex+1 || s.parts[bodyIndex].Text != tc.want+"\n\nAttachments were not read; paste relevant text if needed." || s.parts[bodyIndex].Format != tc.format {
				t.Fatalf("unexpected presentation: %+v", s.parts)
			}
			wantResult := tc.content
			if tc.content == "" {
				wantResult = "The query completed without a text response."
			}
			if tc.state == "failed" {
				wantResult = "The query did not complete successfully."
			}
			if s.result != wantResult {
				t.Fatal("canonical result overwritten or attachment note persisted as result")
			}
		})
	}
}

func TestPresentationLogsContainMetadataOnly(t *testing.T) {
	var log bytes.Buffer
	s := &presentationStore{}
	w := Worker{Store: s, ResponseMode: presentation.ResponseSummary,
		Log: slog.New(slog.NewJSONHandler(&log, nil))}
	content := "Authored prose example.\n```forge-ui\nRAW_PAYLOAD\n```"
	if err := w.settle(context.Background(), &GatewayJob{ID: 1, GatewayRequestID: "r"}, Turn{ID: "r", State: "completed", Content: content, ConversationURL: "https://example.org/result", StandaloneMessages: []*sdk.TurnMessageState{{Content: "PRIVATE_NOTE"}}}, nil); err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range []string{"RAW_PAYLOAD", "Authored prose", "https://", "forge-ui", "PRIVATE_NOTE"} {
		if strings.Contains(log.String(), forbidden) {
			t.Fatal("presentation log disclosed answer or URL")
		}
	}
	if !strings.Contains(log.String(), `"mode":"summary"`) || !strings.Contains(log.String(), "interactive_content_not_shown") {
		t.Fatal("missing presentation metadata")
	}
}

func TestPublicMessagesDoNotProduceEmptyFinalNotice(t *testing.T) {
	for _, mode := range []presentation.ResponseMode{presentation.ResponseRaw, presentation.ResponseCLICompatible, presentation.ResponseSummary, presentation.ResponseNormalizedSummary, presentation.ResponseReportText} {
		s := &presentationStore{}
		w := Worker{Store: s, ResponseMode: mode, DisplayName: "Example Assistant"}
		err := w.settle(context.Background(), &GatewayJob{ID: 1, GatewayRequestID: "request"}, Turn{ID: "request", State: "completed", ConversationURL: "https://example.org/conversation/example", StandaloneMessages: []*sdk.TurnMessageState{{MessageID: "note", Content: "Public findings."}}}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(s.parts) != 2 || s.parts[0].Text != "[View full response in Example Assistant](https://example.org/conversation/example)" || s.parts[1].Text != "Public findings." || s.parts[0].Format != ReplyMarkdown || s.parts[1].Format != ReplyMarkdown {
			t.Fatal(s.parts)
		}
		if s.result != "The query completed without a text response." {
			t.Fatal("final-only stored result contract changed")
		}
	}
}

func TestConversationLinkIsSeparateFromMultipartBody(t *testing.T) {
	const url = "https://example.org/prefix/conversation/test?view=full"
	const base = "https://example.org/prefix"
	content := "[Download](/v1/api/generated-files/test/download)\n\n" + strings.TrimSpace(strings.Repeat("### Section\n\nA complete paragraph.\n\n", 80))
	for _, mode := range []presentation.ResponseMode{presentation.ResponseRaw, presentation.ResponseCLICompatible, presentation.ResponseSummary, presentation.ResponseNormalizedSummary, presentation.ResponseReportText} {
		for _, name := range []string{"", "Example Assistant"} {
			t.Run(string(mode)+"/"+name, func(t *testing.T) {
				s := &presentationStore{}
				w := Worker{Store: s, ResponseMode: mode, DisplayName: name}
				if err := w.settle(context.Background(), &GatewayJob{ID: 1, GatewayRequestID: "r"}, Turn{ID: "r", State: "completed", Content: content, ConversationURL: url, ResourceBaseURL: base}, nil); err != nil {
					t.Fatal(err)
				}
				label := "View full response"
				if name != "" {
					label += " in " + name
				}
				if len(s.parts) < 3 || s.parts[0].Text != "["+label+"]("+url+")" || s.parts[0].Format != ReplyMarkdown {
					t.Fatalf("unexpected link/body layout: %+v", s.parts)
				}
				var body strings.Builder
				for _, part := range s.parts[1:] {
					body.WriteString(part.Text)
				}
				wantBody := strings.ReplaceAll(content, "](/v1/api/generated-files/", "]("+base+"/v1/api/generated-files/")
				if body.String() != wantBody || strings.Contains(body.String(), url) || s.result != content {
					t.Fatal("body or stored canonical response changed")
				}
			})
		}
	}
}

func TestCompletedResponseWithoutURLDoesNotInventLink(t *testing.T) {
	s := &presentationStore{}
	w := Worker{Store: s, ResponseMode: presentation.ResponseSummary, DisplayName: "Example Assistant"}
	if err := w.settle(context.Background(), &GatewayJob{ID: 1, GatewayRequestID: "r"}, Turn{ID: "r", State: "completed", Content: "Public answer."}, nil); err != nil {
		t.Fatal(err)
	}
	if len(s.parts) != 1 || s.parts[0].Text != "Public answer." || s.parts[0].Format != ReplyMarkdown {
		t.Fatal(s.parts)
	}
}
