package userauth

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	xhtml "golang.org/x/net/html"
)

func TestDisplayNameKeepsInvitationsAndBrowserTextLiteral035(t *testing.T) {
	for _, tc := range []struct {
		name, configured, display, markdown string
	}{
		{name: "missing", markdown: "Sign in"},
		{name: "whitespace", configured: " \t\n ", markdown: "Sign in"},
		{name: "named", configured: " Example Assistant ", display: "Example Assistant", markdown: "Sign in to Example Assistant"},
		{name: "unicode", configured: "Żółw 助手 🐢", display: "Żółw 助手 🐢", markdown: "Sign in to Żółw 助手 🐢"},
		{name: "html", configured: `<b>Example & "Assistant"</b>`, display: `<b>Example & "Assistant"</b>`, markdown: `Sign in to \<b\>Example \& \"Assistant\"\<\/b\>`},
		{name: "markdown", configured: "Ops [East](/signin) *help* _desk_ `code` \\", display: "Ops [East](/signin) *help* _desk_ `code` \\", markdown: "Sign in to Ops \\[East\\]\\(\\/signin\\) \\*help\\* \\_desk\\_ \\`code\\` \\\\"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, core := newMemoryStore(), newCoreFixture(t)
			prototype := testService(t, store, core)
			options := prototype.options
			options.DisplayName = tc.configured
			s, err := New(options)
			if err != nil {
				t.Fatal(err)
			}
			if s.BasePath() != "/auth/agently/steward" {
				t.Fatal("display name changed the registered callback route")
			}
			if err := s.RequireLogin(context.Background(), &gateway.GatewayJob{ID: 1, Message: gateway.Message{AuthorID: "alice"}}); err != nil {
				t.Fatal(err)
			}
			notice := store.requests[0].NoticeText
			if !strings.HasPrefix(notice, "Your question was not submitted. ["+tc.markdown+"](") || !strings.HasSuffix(notice, ", then send it again.") {
				t.Fatalf("ordinary invitation did not retain a literal name and concise guidance: %q", notice)
			}
			if strings.Contains(notice, "Viant Steward") || strings.Contains(notice, "10 minutes") {
				t.Fatal("invitation retained a default brand or expanded lifetime instructions")
			}
			heading, signIn, connected, target := "Connect your account", "Sign in", "Connected", "the configured agent"
			if tc.display != "" {
				heading, signIn, connected, target = "Connect "+tc.display, "Sign in to "+tc.display, "Connected to "+tc.display, tc.display
			}
			preview := httptest.NewRecorder()
			s.ServeHTTP(preview, httptest.NewRequest(http.MethodGet, signInURL(t, notice), nil))
			if preview.Code != http.StatusOK {
				t.Fatalf("confirmation status=%d", preview.Code)
			}
			assertBrowserText035(t, preview.Body.String(), heading, "Connect Slack account alice")
			invalid := httptest.NewRecorder()
			s.ServeHTTP(invalid, httptest.NewRequest(http.MethodGet, s.base+s.path+"/start?ticket=wrong", nil))
			if invalid.Code != http.StatusBadRequest {
				t.Fatalf("invalid link status=%d", invalid.Code)
			}
			assertBrowserText035(t, invalid.Body.String(), signIn, "!account login")

			flow := openFlow(t, s, signInURL(t, notice))
			response := flow.callback(t, flow.state, "code-"+flow.state)
			if response.Code != http.StatusOK {
				t.Fatalf("callback status=%d", response.Code)
			}
			assertBrowserText035(t, response.Body.String(), signIn, connected+" as sid-1.")
			if principal, err := s.Resolve(context.Background(), "alice", "sid-1"); err != nil || principal != "sid-1" {
				t.Fatalf("assistant display name replaced the actual account: principal=%q err=%v", principal, err)
			}
			core.mu.Lock()
			if len(core.redirectURIs) != 1 || core.redirectURIs[0] != s.base+"/auth/agently/steward/callback" || core.creates != 0 {
				t.Error("displayed login changed the callback route or automatically submitted a question")
			}
			core.metadataStatus = http.StatusForbidden
			core.mu.Unlock()
			denied := beginFlow(t, s, store, "bob", 2)
			response = denied.callback(t, denied.state, "code-"+denied.state)
			if response.Code != http.StatusForbidden {
				t.Fatalf("denied account status=%d", response.Code)
			}
			assertBrowserText035(t, response.Body.String(), signIn, "This account cannot access "+target+".")
		})
	}
}

func TestDisplayNamePreservesSubmittedAndAccountInvitationGuidance035(t *testing.T) {
	for _, displayName := range []string{"", "Example Assistant"} {
		for _, kind := range []string{"submitted", "account"} {
			t.Run(displayName+"/"+kind, func(t *testing.T) {
				store := newMemoryStore()
				prototype := testService(t, store, newCoreFixture(t))
				options := prototype.options
				options.DisplayName = displayName
				s, err := New(options)
				if err != nil {
					t.Fatal(err)
				}
				label := "Sign in"
				if displayName != "" {
					label += " to " + displayName
				}
				if kind == "account" {
					err = s.Account(context.Background(), accountJob(store, 1, "alice", gateway.JobAccountLogin))
				} else {
					store.submittedJobs[1] = true
					err = s.RequireLogin(context.Background(), &gateway.GatewayJob{ID: 1, Message: gateway.Message{AuthorID: "alice"}, BackendSubmissionStartedAt: time.Now()})
				}
				if err != nil {
					t.Fatal(err)
				}
				notice := store.requests[0].NoticeText
				suffix := " to check your existing request. Your question will not be submitted again."
				if kind == "account" {
					suffix = ", then return to Slack and send your question."
				}
				if !strings.HasPrefix(notice, "["+label+"](") || !strings.HasSuffix(notice, suffix) {
					t.Fatalf("display name changed submission/account guidance: %q", notice)
				}
			})
		}
	}
}

func TestDisplayNameUnavailableNoticeUsesEscapedPlainText035(t *testing.T) {
	for _, tc := range []struct{ configured, want string }{
		{"", "Authentication"},
		{" \t ", "Authentication"},
		{"Example Assistant", "Authentication to Example Assistant"},
		{"Żółw 助手 🐢", "Authentication to Żółw 助手 🐢"},
		{"<@U_ALICE> & team", "Authentication to &lt;@U_ALICE&gt; &amp; team"},
	} {
		for _, submitted := range []bool{false, true} {
			t.Run(tc.configured+"/"+map[bool]string{false: "foreground", true: "submitted"}[submitted], func(t *testing.T) {
				store := newMemoryStore()
				prototype := testService(t, store, newCoreFixture(t))
				options := prototype.options
				options.DisplayName = tc.configured
				s, err := New(options)
				if err != nil {
					t.Fatal(err)
				}
				job := &gateway.GatewayJob{ID: 1, Message: gateway.Message{AuthorID: "alice"}}
				if submitted {
					job.BackendSubmissionStartedAt = time.Now()
					store.submittedJobs[job.ID] = true
				}
				if err := s.Unavailable(context.Background(), job); err != nil {
					t.Fatal(err)
				}
				suffix := " was temporarily unavailable when this question was processed. Your question was not submitted. Please try again."
				if submitted {
					suffix = " was temporarily unavailable during the last attempt to check this request. Its outcome was not confirmed; the question was not submitted again."
				}
				if got := store.requests[0].NoticeText; got != tc.want+suffix {
					t.Fatalf("unavailable notice=%q want=%q", got, tc.want+suffix)
				}
				if len(store.attempts) != 0 || store.requests[0].TicketHash != "" || store.requests[0].Reason != "authentication_unavailable" {
					t.Fatal("displayed temporary failure started a login attempt")
				}
			})
		}
	}
}

func assertBrowserText035(t *testing.T, body, heading, message string) {
	t.Helper()
	doc, err := xhtml.Parse(strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	var text strings.Builder
	var elementText func(*xhtml.Node) string
	elementText = func(n *xhtml.Node) string {
		if n.Type == xhtml.TextNode {
			return n.Data
		}
		var value strings.Builder
		for child := n.FirstChild; child != nil; child = child.NextSibling {
			value.WriteString(elementText(child))
		}
		return value.String()
	}
	titles, headings := 0, 0
	var visit func(*xhtml.Node)
	visit = func(n *xhtml.Node) {
		if n.Type == xhtml.ElementNode {
			switch n.Data {
			case "title", "h1":
				if got := elementText(n); got != heading {
					t.Errorf("%s text=%q want=%q", n.Data, got, heading)
				}
				if n.Data == "title" {
					titles++
				} else {
					headings++
				}
			case "script", "img", "b", "em", "a":
				t.Errorf("display name became an HTML element: %s", n.Data)
			}
		}
		if n.Type == xhtml.TextNode {
			text.WriteString(n.Data)
		}
		for child := n.FirstChild; child != nil; child = child.NextSibling {
			visit(child)
		}
	}
	visit(doc)
	if titles != 1 || headings != 1 || !strings.Contains(text.String(), message) {
		t.Fatalf("browser page lost its literal title/heading/message: titles=%d headings=%d text=%q want=%q", titles, headings, text.String(), message)
	}
}
