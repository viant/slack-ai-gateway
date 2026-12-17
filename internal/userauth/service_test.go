package userauth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/agently"
	"github.com/viant/slack-ai-gateway/internal/authstate"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

type memoryStore struct {
	mu             sync.Mutex
	sessions       map[string]*authstate.Session
	attempts       map[int64]*authstate.Attempt
	requests       []authstate.RequireRequest
	next           int64
	reads, marks   int
	now            func() time.Time
	finishHook     func()
	accountUsers   map[int64]string
	accountResults map[int64]string
	signOutErr     error
	submittedJobs  map[int64]bool
	terminalJobs   map[int64]bool
	promptResults  map[int64]string
	promptReasons  map[int64]string
}

func newMemoryStore() *memoryStore {
	return &memoryStore{sessions: map[string]*authstate.Session{}, attempts: map[int64]*authstate.Attempt{}, now: time.Now, accountUsers: map[int64]string{}, accountResults: map[int64]string{}, submittedJobs: map[int64]bool{}, terminalJobs: map[int64]bool{}, promptResults: map[int64]string{}, promptReasons: map[int64]string{}}
}
func cloneSession(row *authstate.Session) *authstate.Session {
	if row == nil {
		return nil
	}
	copy := *row
	return &copy
}
func cloneAttempt(row *authstate.Attempt) *authstate.Attempt {
	if row == nil {
		return nil
	}
	copy := *row
	copy.Session = cloneSession(row.Session)
	return &copy
}
func (m *memoryStore) UserSession(_ context.Context, user string) (*authstate.Session, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reads++
	return cloneSession(m.sessions[user]), nil
}
func (m *memoryStore) AccountSnapshot(_ context.Context, user string) (*authstate.AccountSnapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reads++
	row := m.sessions[user]
	result := &authstate.AccountSnapshot{Session: cloneSession(row)}
	if row == nil || usableAccount(row) {
		return result, nil
	}
	var latest *authstate.Attempt
	for _, a := range m.attempts {
		if a.SessionID == row.ID && a.SessionRevision == row.Revision && (latest == nil || a.ID > latest.ID) {
			latest = a
		}
	}
	if latest != nil {
		result.Attempt = &authstate.LoginStatus{State: latest.State, ExpiresAt: latest.ExpiresAt}
	}
	return result, nil
}
func (m *memoryStore) RequireUserAuth(_ context.Context, req authstate.RequireRequest) (*authstate.RequireResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.requests = append(m.requests, req)
	row := m.sessions[req.SlackUserID]
	control := m.accountUsers[req.JobID] != ""
	submitted := m.submittedJobs[req.JobID]
	if control {
		if _, done := m.accountResults[req.JobID]; done {
			return nil, nil
		}
	} else if m.terminalJobs[req.JobID] {
		return nil, nil
	}
	if usableAccount(row) && (control || req.Reason == "" || req.Reason == "authentication_required") {
		if control {
			m.accountResults[req.JobID] = fmt.Sprintf("You are already signed in as %s. To sign in again, use !account logout followed by !account login.", row.PrincipalID)
		} else if !submitted {
			m.terminalJobs[req.JobID] = true
			m.promptReasons[req.JobID] = "authentication_completed"
			m.promptResults[req.JobID] = "Sign-in has completed. Your question was not submitted. Send it again."
		} else if m.promptReasons[req.JobID] == "authentication_required" || m.promptReasons[req.JobID] == "authentication_unavailable" {
			m.promptReasons[req.JobID] = ""
		}
		return &authstate.RequireResult{Session: cloneSession(row)}, nil
	}
	if req.ExpectedRevision != nil && (row == nil && *req.ExpectedRevision != 0 || row != nil && row.Revision != *req.ExpectedRevision) {
		return nil, authstate.ErrInvalidAttempt
	}
	if req.TicketHash == "" {
		if !control {
			m.promptResults[req.JobID], m.promptReasons[req.JobID] = req.NoticeText, req.Reason
			m.terminalJobs[req.JobID] = !submitted
		}
		return nil, nil
	}
	if !control && submitted {
		if row != nil && row.State == "signed_out" {
			m.promptResults[req.JobID] = "You are signed out of the gateway. Use !account login to check requests already submitted. They may still finish."
			m.promptReasons[req.JobID] = "authentication_required"
			return nil, nil
		}
		for _, a := range m.attempts {
			if row != nil && a.SessionID == row.ID && a.SessionRevision == row.Revision && a.ExpiresAt.After(m.now()) && (a.State == "pending" || a.State == "starting" || a.State == "redirected" || a.State == "exchanging") {
				m.promptReasons[req.JobID] = "authentication_required"
				return nil, nil
			}
		}
	}
	if row == nil {
		m.next++
		row = &authstate.Session{ID: m.next, IntegrationID: 7, SlackUserID: req.SlackUserID, State: "required", Revision: 1}
		m.sessions[req.SlackUserID] = row
	} else if control || !submitted {
		row.Revision++
	}
	if control || !submitted {
		for _, a := range m.attempts {
			if a.SessionID == row.ID && (a.State == "pending" || a.State == "starting" || a.State == "redirected" || a.State == "exchanging") {
				a.State = "failed"
			}
		}
	}
	m.next++
	a := &authstate.Attempt{ID: m.next, SessionID: row.ID, JobID: req.JobID, SessionRevision: row.Revision, TicketHash: req.TicketHash, State: "pending", ExpiresAt: req.ExpiresAt, Session: cloneSession(row)}
	m.attempts[a.ID] = a
	if control {
		m.accountResults[req.JobID] = req.NoticeText
	} else {
		m.promptResults[req.JobID], m.promptReasons[req.JobID] = req.NoticeText, "authentication_required"
		m.terminalJobs[req.JobID] = !submitted
	}
	return &authstate.RequireResult{Session: cloneSession(row), Attempt: cloneAttempt(a)}, nil
}
func (m *memoryStore) LoginAttempt(_ context.Context, selector authstate.Selector) (*authstate.Attempt, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, a := range m.attempts {
		if selector.TicketHash != "" && selector.TicketHash == a.TicketHash || selector.StateHash != "" && selector.StateHash == a.StateHash {
			result := cloneAttempt(a)
			result.Session = cloneSession(m.sessions[a.Session.SlackUserID])
			return result, nil
		}
	}
	return nil, nil
}
func (m *memoryStore) valid(id int64, state string) (*authstate.Attempt, error) {
	a := m.attempts[id]
	if a == nil || a.State != state || !a.ExpiresAt.After(m.now()) {
		return nil, authstate.ErrInvalidAttempt
	}
	if row := m.sessions[a.Session.SlackUserID]; row == nil || row.Revision != a.SessionRevision {
		return nil, authstate.ErrInvalidAttempt
	}
	return a, nil
}
func (m *memoryStore) ClaimLogin(_ context.Context, id int64, browser string) (*authstate.Attempt, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, err := m.valid(id, "pending")
	if err != nil {
		return nil, err
	}
	a.State = "starting"
	a.BrowserHash = browser
	return cloneAttempt(a), nil
}
func (m *memoryStore) SetLoginState(_ context.Context, id int64, browser, state string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, err := m.valid(id, "starting")
	if err != nil {
		return err
	}
	if a.BrowserHash != browser {
		return authstate.ErrInvalidAttempt
	}
	a.State = "redirected"
	a.StateHash = state
	return nil
}
func (m *memoryStore) ConsumeLogin(_ context.Context, state, browser string) (*authstate.Attempt, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, a := range m.attempts {
		if a.StateHash == state {
			v, err := m.valid(a.ID, "redirected")
			if err != nil {
				return nil, err
			}
			if v.BrowserHash != browser {
				return nil, authstate.ErrInvalidAttempt
			}
			v.State = "exchanging"
			return cloneAttempt(v), nil
		}
	}
	return nil, authstate.ErrInvalidAttempt
}
func (m *memoryStore) FinishLogin(_ context.Context, id, revision int64, principal, sessionValue, slackUserDisplayName string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, err := m.valid(id, "exchanging")
	if err != nil {
		return err
	}
	row := m.sessions[a.Session.SlackUserID]
	if row.Revision != revision {
		return authstate.ErrInvalidAttempt
	}
	row.PrincipalID = principal
	row.SlackUserDisplayName = slackUserDisplayName
	row.SessionValue = sessionValue
	row.State = "ready"
	row.Revision++
	a.State = "completed"
	if m.finishHook != nil {
		m.finishHook()
	}
	return nil
}
func (m *memoryStore) FailLogin(_ context.Context, id int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if a := m.attempts[id]; a != nil && a.State != "completed" {
		a.State = "failed"
	}
	return nil
}
func (m *memoryStore) MarkSessionRequired(_ context.Context, id, revision int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, row := range m.sessions {
		if row.ID == id && row.Revision == revision {
			row.State = "required"
			row.SessionValue = ""
			row.Revision++
			m.marks++
		}
	}
	return nil
}

func (m *memoryStore) FinishAccount(_ context.Context, id int64, text string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, done := m.accountResults[id]; !done {
		m.accountResults[id] = text
	}
	return nil
}

func (m *memoryStore) SignOut(_ context.Context, id int64) (*authstate.Session, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.signOutErr != nil {
		return nil, m.signOutErr
	}
	user := m.accountUsers[id]
	if user == "" {
		return nil, gateway.ErrConflict
	}
	if _, done := m.accountResults[id]; done {
		return cloneSession(m.sessions[user]), nil
	}
	row := m.sessions[user]
	if row == nil {
		m.next++
		row = &authstate.Session{ID: m.next, IntegrationID: 7, SlackUserID: user}
		m.sessions[user] = row
	}
	changed := row.State != "signed_out" || row.SessionValue != ""
	for _, attempt := range m.attempts {
		if attempt.SessionID == row.ID && (attempt.State == "pending" || attempt.State == "starting" || attempt.State == "redirected" || attempt.State == "exchanging") {
			attempt.State = "failed"
			changed = true
		}
	}
	row.State, row.SessionValue = "signed_out", ""
	if changed {
		row.Revision++
	}
	m.accountResults[id] = "Signed out of the gateway. Requests already submitted may still finish."
	return cloneSession(row), nil
}

type coreFixture struct {
	mu                               sync.Mutex
	server                           *httptest.Server
	start, complete, attach, creates int
	attachStatus                     int
	metadataStatus                   int
	metadataRetryAfter               string
	createStatus                     int
	createRetryAfter                 string
	wrongSubject                     bool
	sharedSubject                    bool
	createdSessions                  []string
	redirectURIs                     []string
	states                           map[string]string
}

func newCoreFixture(t *testing.T) *coreFixture {
	t.Helper()
	f := &coreFixture{states: map[string]string{}}
	f.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost && r.Header.Get("Origin") != f.server.URL {
			http.Error(w, "origin required", 403)
			return
		}
		sid := ""
		if cookie, err := r.Cookie("native_session"); err == nil {
			sid = cookie.Value
		}
		switch r.URL.Path {
		case "/v1/api/auth/oauth/initiate":
			var input map[string]any
			_ = json.NewDecoder(r.Body).Decode(&input)
			if _, ok := input["scopes"]; ok {
				t.Error("gateway must not override Core scopes")
			}
			f.start++
			f.redirectURIs = append(f.redirectURIs, fmt.Sprint(input["redirectURI"]))
			state := fmt.Sprintf("native-state-%d", f.start)
			f.states[state] = fmt.Sprintf("sid-%d", f.start)
			_ = json.NewEncoder(w).Encode(map[string]any{"authURL": f.server.URL + "/idp?state=" + url.QueryEscape(state), "state": state, "redirectURI": input["redirectURI"], "pkce": true})
		case "/v1/api/auth/oauth/callback":
			f.complete++
			var input map[string]string
			_ = json.NewDecoder(r.Body).Decode(&input)
			id := f.states[input["state"]]
			if id == "" || input["code"] != "code-"+input["state"] {
				http.Error(w, "bad code", 401)
				return
			}
			delete(f.states, input["state"])
			http.SetCookie(w, &http.Cookie{Name: "native_session", Value: id, Path: "/", HttpOnly: true, MaxAge: 3600})
			_ = json.NewEncoder(w).Encode(map[string]string{"sessionId": id})
		case "/v1/api/auth/session/attach":
			f.attach++
			if f.attachStatus != 0 && f.attachStatus != 200 {
				http.Error(w, "unavailable", f.attachStatus)
				return
			}
			var input map[string]string
			_ = json.NewDecoder(r.Body).Decode(&input)
			http.SetCookie(w, &http.Cookie{Name: "native_session", Value: input["sessionId"], Path: "/", HttpOnly: true, MaxAge: 3600})
			_, _ = io.WriteString(w, `{"status":"ok"}`)
		case "/v1/api/auth/me":
			if sid == "" {
				http.Error(w, "missing session", 401)
				return
			}
			subject := sid
			if f.sharedSubject {
				subject = "same-backend-user"
			}
			if f.wrongSubject {
				subject = "different-user"
			}
			_ = json.NewEncoder(w).Encode(map[string]string{"subject": subject, "provider": "session", "sessionBinding": "binding-" + sid})
		case "/v1/workspace/metadata":
			if f.metadataStatus != 0 {
				if f.metadataRetryAfter != "" {
					w.Header().Set("Retry-After", f.metadataRetryAfter)
				}
				http.Error(w, "protected metadata denied", f.metadataStatus)
				return
			}
			if sid == "" {
				http.Error(w, "missing session", 401)
				return
			}
			_, _ = io.WriteString(w, `{"agentInfos":[{"id":"steward"}]}`)
		case "/v1/conversations":
			if f.createStatus != 0 {
				if f.createRetryAfter != "" {
					w.Header().Set("Retry-After", f.createRetryAfter)
				}
				http.Error(w, "creation unavailable", f.createStatus)
				return
			}
			if sid == "" {
				http.Error(w, "missing session", 401)
				return
			}
			f.creates++
			f.createdSessions = append(f.createdSessions, sid)
			_ = json.NewEncoder(w).Encode(map[string]string{"Id": "conv-" + sid})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(f.server.Close)
	return f
}
func testService(t *testing.T, store *memoryStore, core *coreFixture) *Service {
	t.Helper()
	broker, err := agently.NewBrowserBroker(core.server.URL, "steward", nil)
	if err != nil {
		t.Fatal(err)
	}
	s, err := New(Options{IntegrationName: "steward", IntegrationID: 7, PublicURL: "http://127.0.0.1:9188", Store: store, Broker: broker})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

type browserFlow struct {
	service                     *Service
	ticket, confirmation, state string
	cookies                     []*http.Cookie
}

var formConfirmation = regexp.MustCompile(`name="confirmation" value="([^"]+)"`)

func signInURL(t *testing.T, notice string) string {
	t.Helper()
	match := regexp.MustCompile(`\[Sign in(?:\\.|[^\\\]])*\]\((https?://[^)\s]+)\)`).FindStringSubmatch(notice)
	if len(match) != 2 {
		t.Fatal("missing labelled sign-in link")
	}
	return match[1]
}

func TestLoginNoticeLinkPreservesTicketAndSubmissionGuidance(t *testing.T) {
	for _, submitted := range []bool{false, true} {
		t.Run(fmt.Sprintf("submitted=%t", submitted), func(t *testing.T) {
			store := newMemoryStore()
			service := testService(t, store, newCoreFixture(t))
			job := &gateway.GatewayJob{ID: 1, Message: gateway.Message{AuthorID: "alice"}}
			if submitted {
				job.BackendSubmissionStartedAt = time.Now()
				store.submittedJobs[job.ID] = true
			}
			if err := service.RequireLogin(context.Background(), job); err != nil {
				t.Fatal(err)
			}
			request := store.requests[0]
			link, err := url.Parse(signInURL(t, request.NoticeText))
			if err != nil {
				t.Fatal(err)
			}
			if link.Scheme != "http" || link.Host != "127.0.0.1:9188" || link.Path != service.BasePath()+"/start" || link.Query().Get("ticket") == "" || tokenHash(link.Query().Get("ticket")) != request.TicketHash {
				t.Fatal("sign-in link lost its route or private ticket")
			}
			guidance := "Your question was not submitted."
			if submitted {
				guidance = "Your question will not be submitted again."
			}
			if !strings.Contains(request.NoticeText, guidance) {
				t.Fatal("sign-in notice lost submission guidance")
			}
		})
	}
}

func beginFlow(t *testing.T, s *Service, store *memoryStore, user string, jobID int64) *browserFlow {
	t.Helper()
	if err := s.RequireLogin(context.Background(), &gateway.GatewayJob{ID: jobID, Message: gateway.Message{AuthorID: user}}); err != nil {
		t.Fatal(err)
	}
	store.mu.Lock()
	notice := store.requests[len(store.requests)-1].NoticeText
	store.mu.Unlock()
	return openFlow(t, s, signInURL(t, notice))
}

func openFlow(t *testing.T, s *Service, link string) *browserFlow {
	t.Helper()
	u, err := url.Parse(link)
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	s.ServeHTTP(w, httptest.NewRequest(http.MethodGet, link, nil))
	if w.Code != 200 {
		t.Fatalf("start status %d", w.Code)
	}
	match := formConfirmation.FindStringSubmatch(w.Body.String())
	if len(match) != 2 {
		t.Fatal("missing confirmation")
	}
	f := &browserFlow{service: s, ticket: u.Query().Get("ticket"), confirmation: match[1], cookies: w.Result().Cookies()}
	if code := f.begin(t, s.base); code != 303 {
		t.Fatalf("begin=%d", code)
	}
	return f
}
func (f *browserFlow) begin(t *testing.T, origin string) int {
	t.Helper()
	values := url.Values{"ticket": {f.ticket}, "confirmation": {f.confirmation}}
	r := httptest.NewRequest(http.MethodPost, f.service.base+f.service.path+"/begin", strings.NewReader(values.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if origin != "" {
		r.Header.Set("Origin", origin)
	}
	for _, c := range f.cookies {
		r.AddCookie(c)
	}
	w := httptest.NewRecorder()
	f.service.ServeHTTP(w, r)
	if w.Code == 303 {
		u, err := url.Parse(w.Header().Get("Location"))
		if err != nil {
			t.Fatal(err)
		}
		f.state = u.Query().Get("state")
	}
	return w.Code
}
func (f *browserFlow) callback(t *testing.T, state, code string) *httptest.ResponseRecorder {
	t.Helper()
	u := f.service.base + f.service.path + "/callback?" + url.Values{"state": {state}, "code": {code}}.Encode()
	r := httptest.NewRequest(http.MethodGet, u, nil)
	for _, c := range f.cookies {
		r.AddCookie(c)
	}
	w := httptest.NewRecorder()
	f.service.ServeHTTP(w, r)
	return w
}

func TestHTTPAccountLinkingTwoUsersAndNativeRestore(t *testing.T) {
	for _, shared := range []bool{false, true} {
		t.Run(fmt.Sprint(shared), func(t *testing.T) {
			store := newMemoryStore()
			core := newCoreFixture(t)
			core.mu.Lock()
			core.sharedSubject = shared
			core.mu.Unlock()
			s := testService(t, store, core)
			if _, err := s.Resolve(context.Background(), "alice", ""); !errors.Is(err, gateway.ErrUserAuthenticationRequired) {
				t.Fatalf("initial resolve=%v", err)
			}
			for i, user := range []string{"alice", "bob"} {
				flow := beginFlow(t, s, store, user, int64(i+1))
				w := flow.callback(t, flow.state, "code-"+flow.state)
				if w.Code != 200 {
					t.Fatalf("callback=%d %s", w.Code, w.Body.String())
				}
				for _, cookie := range w.Result().Cookies() {
					if cookie.Name == "native_session" {
						t.Fatal("native credential leaked to browser")
					}
				}
				if !strings.Contains(w.Body.String(), "Return to Slack") {
					t.Fatal("missing completion guidance")
				}
				if w = flow.callback(t, flow.state, "code-"+flow.state); w.Code != 400 {
					t.Fatalf("replay=%d", w.Code)
				}
			}
			// A new Service has no cached jars: it restores opaque IDs through Core.
			restarted := testService(t, store, core)
			for i, user := range []string{"alice", "bob"} {
				expected := fmt.Sprintf("sid-%d", i+1)
				if shared {
					expected = "same-backend-user"
				}
				principal, err := restarted.Resolve(context.Background(), user, expected)
				if err != nil || principal != expected {
					t.Fatalf("resolve=%q %v", principal, err)
				}
				client, err := restarted.ForIdentity(context.Background(), gateway.ExecutionIdentity{SlackUserID: user, PrincipalID: expected})
				if err != nil {
					t.Fatal(err)
				}
				if _, err = client.CreateConversation(context.Background(), gateway.CreateConversationInput{AgentID: "steward"}); err != nil {
					t.Fatal(err)
				}
				store.mu.Lock()
				sessionValue := store.sessions[user].SessionValue
				store.mu.Unlock()
				if sessionValue != fmt.Sprintf("sid-%d", i+1) {
					t.Fatal("native session ID changed during persistence")
				}
			}
			core.mu.Lock()
			defer core.mu.Unlock()
			if core.attach != 2 || core.complete != 2 || core.creates != 2 {
				t.Fatalf("native calls attach=%d callback=%d create=%d", core.attach, core.complete, core.creates)
			}
			if fmt.Sprint(core.createdSessions) != "[sid-1 sid-2]" {
				t.Fatalf("session crossover %v", core.createdSessions)
			}
		})
	}
}

func TestNativeSessionIDPersistsAndRestoresWithoutEncoding(t *testing.T) {
	for _, id := range []string{"opaque-native-session", "v1:opaque/native-session_+id", "plain:v1:opaque-native-session"} {
		t.Run(id, func(t *testing.T) {
			store := newMemoryStore()
			core := newCoreFixture(t)
			service := testService(t, store, core)
			flow := beginFlow(t, service, store, "alice", 1)
			core.mu.Lock()
			core.states[flow.state] = id
			core.sharedSubject = true // Credential values and account labels are independent.
			core.mu.Unlock()
			response := flow.callback(t, flow.state, "code-"+flow.state)
			if response.Code != http.StatusOK {
				t.Fatalf("callback status = %d", response.Code)
			}
			if strings.Contains(response.Body.String(), id) {
				t.Fatal("native session ID leaked to completion page")
			}
			store.mu.Lock()
			persisted := store.sessions["alice"].SessionValue
			store.mu.Unlock()
			if persisted != id {
				t.Fatal("native session ID changed during persistence")
			}
			restarted := testService(t, store, core)
			principal, err := restarted.Resolve(context.Background(), "alice", "same-backend-user")
			if err != nil || principal != "same-backend-user" {
				t.Fatalf("native restore principal = %q, error = %v", principal, err)
			}
			core.mu.Lock()
			defer core.mu.Unlock()
			if core.attach != 1 || core.complete != 1 || core.creates != 0 {
				t.Fatal("native restore did not use exactly one attachment without submitting a prompt")
			}
		})
	}
}

func TestLoginPreviewOriginBindingExpiryAndSwap(t *testing.T) {
	store := newMemoryStore()
	core := newCoreFixture(t)
	s := testService(t, store, core)
	flow := beginFlow(t, s, store, "alice", 1)
	core.mu.Lock()
	count := core.start
	core.mu.Unlock()
	if flow.begin(t, "https://attacker.example.test") != 403 {
		t.Fatal("foreign origin accepted")
	}
	if flow.begin(t, "") != 403 {
		t.Fatal("missing origin accepted")
	}
	other := beginFlow(t, s, store, "bob", 2)
	if w := other.callback(t, flow.state, "code-"+flow.state); w.Code != 403 {
		t.Fatalf("cross-browser state=%d", w.Code)
	}
	if w := flow.callback(t, flow.state, "code-"+other.state); w.Code != 503 {
		t.Fatalf("swapped code=%d", w.Code)
	}
	core.mu.Lock()
	if core.start != count+1 || core.complete != 1 {
		t.Fatalf("unexpected calls %d %d", core.start, core.complete)
	}
	core.mu.Unlock()
	clock := time.Now().Add(11 * time.Minute)
	s.now = func() time.Time { return clock }
	store.now = s.now
	if w := other.callback(t, other.state, "code-"+other.state); w.Code != 400 {
		t.Fatalf("expired=%d", w.Code)
	}
	core.mu.Lock()
	defer core.mu.Unlock()
	if core.complete != 1 {
		t.Fatal("expired attempt reached native callback")
	}
}

func TestPreviewDoesNotClaimAttempt(t *testing.T) {
	store := newMemoryStore()
	core := newCoreFixture(t)
	s := testService(t, store, core)
	if err := s.RequireLogin(context.Background(), &gateway.GatewayJob{ID: 1, Message: gateway.Message{AuthorID: "alice"}}); err != nil {
		t.Fatal(err)
	}
	link := signInURL(t, store.requests[0].NoticeText)
	for range 2 {
		w := httptest.NewRecorder()
		s.ServeHTTP(w, httptest.NewRequest(http.MethodGet, link, nil))
		if w.Code != 200 {
			t.Fatalf("preview=%d", w.Code)
		}
	}
	for _, a := range store.attempts {
		if a.State != "pending" {
			t.Fatal("preview consumed link")
		}
	}
	if core.start != 0 {
		t.Fatal("preview called OAuth")
	}
}

func TestConfirmationPageUsesBrowserCompatiblePolicy(t *testing.T) {
	store := newMemoryStore()
	core := newCoreFixture(t)
	s := testService(t, store, core)
	if err := s.RequireLogin(context.Background(), &gateway.GatewayJob{ID: 1, Message: gateway.Message{AuthorID: "alice"}}); err != nil {
		t.Fatal(err)
	}
	store.mu.Lock()
	notice := store.requests[0].NoticeText
	store.mu.Unlock()
	link := signInURL(t, notice)
	preview := httptest.NewRecorder()
	s.ServeHTTP(preview, httptest.NewRequest(http.MethodGet, link, nil))
	if preview.Code != http.StatusOK || preview.Header().Get("Referrer-Policy") != "same-origin" {
		t.Fatalf("confirmation page suppresses the browser's form Origin: status=%d policy=%q", preview.Code, preview.Header().Get("Referrer-Policy"))
	}
	csp := preview.Header().Get("Content-Security-Policy")
	if strings.Contains(csp, "form-action") {
		t.Fatal("confirmation page blocks the native form redirect to the external sign-in page")
	}
	for _, directive := range []string{"default-src 'none'", "frame-ancestors 'none'", "base-uri 'none'"} {
		if !strings.Contains(csp, directive) {
			t.Fatalf("confirmation page lost CSP directive %s", directive)
		}
	}
	match := formConfirmation.FindStringSubmatch(preview.Body.String())
	parsed, err := url.Parse(link)
	if err != nil || len(match) != 2 {
		t.Fatal("confirmation form missing")
	}
	values := url.Values{"ticket": {parsed.Query().Get("ticket")}, "confirmation": {match[1]}}
	for _, test := range []struct {
		origin, site string
		status       int
	}{
		{"null", "same-origin", http.StatusForbidden},
		{s.base, "cross-site", http.StatusForbidden},
		{s.base, "same-origin", http.StatusSeeOther},
	} {
		r := httptest.NewRequest(http.MethodPost, s.base+s.path+"/begin", strings.NewReader(values.Encode()))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		r.Header.Set("Origin", test.origin)
		r.Header.Set("Sec-Fetch-Site", test.site)
		for _, cookie := range preview.Result().Cookies() {
			r.AddCookie(cookie)
		}
		result := httptest.NewRecorder()
		s.ServeHTTP(result, r)
		if result.Code != test.status || result.Header().Get("Referrer-Policy") != "no-referrer" {
			t.Fatalf("begin origin=%q site=%q status=%d policy=%q", test.origin, test.site, result.Code, result.Header().Get("Referrer-Policy"))
		}
	}
	core.mu.Lock()
	defer core.mu.Unlock()
	if core.start != 1 {
		t.Fatalf("rejected confirmations reached Agently: %d", core.start)
	}
}

func TestAttachClassificationPreservesUncertainCredentials(t *testing.T) {
	for _, status := range []int{200, 401, 404, 503} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			store := newMemoryStore()
			core := newCoreFixture(t)
			s := testService(t, store, core)
			flow := beginFlow(t, s, store, "alice", 1)
			if w := flow.callback(t, flow.state, "code-"+flow.state); w.Code != 200 {
				t.Fatal(w.Body.String())
			}
			core.mu.Lock()
			core.attachStatus = status
			core.mu.Unlock()
			restart := testService(t, store, core)
			_, err := restart.Resolve(context.Background(), "alice", "")
			switch status {
			case 200:
				if err != nil {
					t.Fatal(err)
				}
			case 401, 404:
				if !errors.Is(err, gateway.ErrUserAuthenticationRequired) {
					t.Fatalf("err=%v", err)
				}
			case 503:
				if !errors.Is(err, gateway.ErrUserAuthenticationUnavailable) {
					t.Fatalf("err=%v", err)
				}
			}
			if (status == 401 || status == 404) != (store.marks == 1) {
				t.Fatalf("marks=%d status=%d", store.marks, status)
			}
			if (store.sessions["alice"].SessionValue == "") != (status == 401 || status == 404) {
				t.Fatal("confirmed expiry and uncertain availability did not preserve their distinct credential dispositions")
			}
		})
	}
}

func TestRestoreDeduplicatesAndRejectsDifferentIdentity(t *testing.T) {
	store := newMemoryStore()
	core := newCoreFixture(t)
	s := testService(t, store, core)
	flow := beginFlow(t, s, store, "alice", 1)
	if flow.callback(t, flow.state, "code-"+flow.state).Code != 200 {
		t.Fatal("login failed")
	}
	restart := testService(t, store, core)
	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := restart.Resolve(context.Background(), "alice", "sid-1"); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	core.mu.Lock()
	if core.attach != 1 {
		t.Errorf("attach=%d", core.attach)
	}
	core.wrongSubject = true
	core.mu.Unlock()
	if _, err := restart.Resolve(context.Background(), "alice", "different"); !errors.Is(err, gateway.ErrDenied) {
		t.Fatalf("wrong expected principal=%v", err)
	}
	restart = testService(t, store, core)
	if _, err := restart.Resolve(context.Background(), "alice", "sid-1"); !errors.Is(err, gateway.ErrDenied) {
		t.Fatalf("restored wrong identity=%v", err)
	}
	if store.marks != 0 {
		t.Fatal("mismatched identity overwrote persisted session")
	}
}

func TestUnavailableDoesNotCreateLoginAttempt(t *testing.T) {
	store := newMemoryStore()
	core := newCoreFixture(t)
	s := testService(t, store, core)
	store.submittedJobs[1] = true
	if err := s.Unavailable(context.Background(), &gateway.GatewayJob{ID: 1, Message: gateway.Message{AuthorID: "alice"}, BackendSubmissionStartedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if len(store.attempts) != 0 || len(store.requests) != 1 || store.requests[0].Reason != "authentication_unavailable" || store.requests[0].TicketHash != "" {
		t.Fatal("transient availability triggered login")
	}
}

type loginProfileDirectory struct {
	gateway.SlackDirectory
	name, workspace, user string
	err                   error
	calls                 int
}

func (d *loginProfileDirectory) User(_ context.Context, workspace, user string) (gateway.UserInfo, error) {
	d.workspace, d.user = workspace, user
	d.calls++
	return gateway.UserInfo{WorkspaceID: workspace, ID: user, DisplayName: d.name}, d.err
}

func TestLoginStoresOptionalOriginalSlackProfile(t *testing.T) {
	for _, test := range []struct {
		name string
		err  error
	}{
		{name: "Slack Alice 🙂"},
		{},
		{err: gateway.ErrMetadataUnavailable},
	} {
		t.Run(fmt.Sprintf("name=%q/error=%t", test.name, test.err != nil), func(t *testing.T) {
			store := newMemoryStore()
			service := testService(t, store, newCoreFixture(t))
			directory := &loginProfileDirectory{name: test.name, err: test.err}
			service.options.Directory, service.options.WorkspaceID = directory, "T-original"
			flow := beginFlow(t, service, store, "alice", 1)
			if flow.callback(t, flow.state, "code-"+flow.state).Code != http.StatusOK {
				t.Fatal("optional Slack profile prevented login")
			}
			row, err := store.UserSession(context.Background(), "alice")
			if err != nil || row == nil || row.State != "ready" || row.SlackUserDisplayName != test.name {
				t.Fatal("login did not publish the original Slack profile")
			}
			if directory.calls != 1 || directory.workspace != "T-original" || directory.user != "alice" {
				t.Fatal("profile lookup used a different Slack identity")
			}
			// A later successful login can clear an unavailable/empty label.
			directory.name, directory.err = "", nil
			if err := service.Account(context.Background(), accountJob(store, 3, "alice", gateway.JobAccountLogout)); err != nil {
				t.Fatal(err)
			}
			second := beginFlow(t, service, store, "alice", 2)
			if second.callback(t, second.state, "code-"+second.state).Code != http.StatusOK {
				t.Fatal("second login failed")
			}
			row, err = store.UserSession(context.Background(), "alice")
			if err != nil || row.SlackUserDisplayName != "" {
				t.Fatal("empty profile did not replace the earlier label")
			}
		})
	}
}

func TestCommitWakeWaitsForPublishedUserCredential(t *testing.T) {
	store := newMemoryStore()
	core := newCoreFixture(t)
	s := testService(t, store, core)
	if _, err := s.Resolve(context.Background(), "alice", ""); !errors.Is(err, gateway.ErrUserAuthenticationRequired) {
		t.Fatal(err)
	}
	flow := beginFlow(t, s, store, "alice", 1)
	started := make(chan struct{})
	resolved := make(chan error, 1)
	store.finishHook = func() {
		go func() {
			close(started)
			_, err := s.Resolve(context.Background(), "alice", "sid-1")
			resolved <- err
		}()
		<-started
		select {
		case err := <-resolved:
			t.Errorf("commit wake observed unpublished credential: %v", err)
		case <-time.After(20 * time.Millisecond):
		}
	}
	if w := flow.callback(t, flow.state, "code-"+flow.state); w.Code != 200 {
		t.Fatalf("callback=%d", w.Code)
	}
	select {
	case err := <-resolved:
		if err != nil {
			t.Fatalf("wake after publication=%v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("commit wake did not resume")
	}
}

func TestNativeIdentityFailureIsLocalToUser(t *testing.T) {
	store := newMemoryStore()
	core := newCoreFixture(t)
	s := testService(t, store, core)
	for i, user := range []string{"alice", "bob"} {
		flow := beginFlow(t, s, store, user, int64(i+1))
		if flow.callback(t, flow.state, "code-"+flow.state).Code != 200 {
			t.Fatal("login failed")
		}
	}
	alice, err := s.ForIdentity(context.Background(), gateway.ExecutionIdentity{SlackUserID: "alice", PrincipalID: "sid-1"})
	if err != nil {
		t.Fatal(err)
	}
	core.mu.Lock()
	core.wrongSubject = true
	core.mu.Unlock()
	if _, err = alice.CreateConversation(context.Background(), gateway.CreateConversationInput{AgentID: "steward"}); !errors.Is(err, gateway.ErrDenied) || errors.Is(err, gateway.ErrBackendAuth) {
		t.Fatalf("identity failure escaped user scope: %v", err)
	}
	core.mu.Lock()
	core.wrongSubject = false
	core.mu.Unlock()
	bob, err := s.ForIdentity(context.Background(), gateway.ExecutionIdentity{SlackUserID: "bob", PrincipalID: "sid-2"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = bob.CreateConversation(context.Background(), gateway.CreateConversationInput{AgentID: "steward"}); err != nil {
		t.Fatalf("other user affected: %v", err)
	}
}

func TestUserAuthOriginAndRouteContract(t *testing.T) {
	store := newMemoryStore()
	core := newCoreFixture(t)
	prototype := testService(t, store, core)
	for _, public := range []string{"http://127.0.0.2:9188", "http://[::ffff:127.0.0.1]:9188", "http://LOCALHOST:80", "https://GATEWAY.example.test:443"} {
		options := prototype.options
		options.PublicURL = public
		if _, err := New(options); err != nil {
			t.Errorf("valid configured origin rejected: %s: %v", public, err)
		}
	}
	for _, name := range []string{".", ".."} {
		options := prototype.options
		options.IntegrationName = name
		if _, err := New(options); err == nil {
			t.Errorf("dot route accepted: %s", name)
		}
	}
}

func TestBeginComparesOriginTupleAndPreservesCallbackURL(t *testing.T) {
	for _, test := range []struct{ public, canonical string }{
		{"https://GATEWAY.example.test:443", "https://gateway.example.test"},
		{"http://LOCALHOST:80", "http://localhost"},
		{"https://GATEWAY.example.test:8443", "https://gateway.example.test:8443"},
	} {
		t.Run(test.public, func(t *testing.T) {
			store := newMemoryStore()
			core := newCoreFixture(t)
			prototype := testService(t, store, core)
			options := prototype.options
			options.PublicURL = test.public
			s, err := New(options)
			if err != nil {
				t.Fatal(err)
			}
			if err = s.RequireLogin(context.Background(), &gateway.GatewayJob{ID: 1, Message: gateway.Message{AuthorID: "alice"}}); err != nil {
				t.Fatal(err)
			}
			store.mu.Lock()
			notice := store.requests[0].NoticeText
			store.mu.Unlock()
			link := signInURL(t, notice)
			parsed, err := url.Parse(link)
			if err != nil {
				t.Fatal(err)
			}
			preview := httptest.NewRecorder()
			s.ServeHTTP(preview, httptest.NewRequest(http.MethodGet, link, nil))
			match := formConfirmation.FindStringSubmatch(preview.Body.String())
			if preview.Code != 200 || len(match) != 2 {
				t.Fatalf("preview=%d", preview.Code)
			}
			flow := &browserFlow{service: s, ticket: parsed.Query().Get("ticket"), confirmation: match[1], cookies: preview.Result().Cookies()}
			for _, origins := range [][]string{
				{"null"}, {"http://gateway.example.test"}, {"https://gateway.example.test:444"},
				{"https://user@gateway.example.test"}, {test.canonical + "/"},
				{test.canonical + "?"}, {test.canonical + "#"},
				{test.canonical + " " + test.canonical}, {test.canonical, test.canonical},
				{"https://gateway.example.test:"}, {"https://gateway.example.test:65536"},
			} {
				values := url.Values{"ticket": {flow.ticket}, "confirmation": {flow.confirmation}}
				r := httptest.NewRequest(http.MethodPost, test.public+s.path+"/begin", strings.NewReader(values.Encode()))
				r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
				for _, value := range origins {
					r.Header.Add("Origin", value)
				}
				for _, cookie := range flow.cookies {
					r.AddCookie(cookie)
				}
				w := httptest.NewRecorder()
				s.ServeHTTP(w, r)
				if w.Code != http.StatusForbidden {
					t.Fatalf("invalid origin %v accepted: %d", origins, w.Code)
				}
			}
			values := url.Values{"ticket": {flow.ticket}, "confirmation": {flow.confirmation}}
			r := httptest.NewRequest(http.MethodPost, test.public+s.path+"/begin", strings.NewReader(values.Encode()))
			r.Host = "untrusted-request-host.invalid"
			r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			r.Header.Set("Origin", test.canonical)
			for _, cookie := range flow.cookies {
				r.AddCookie(cookie)
			}
			accepted := httptest.NewRecorder()
			s.ServeHTTP(accepted, r)
			if accepted.Code != http.StatusSeeOther {
				t.Fatalf("canonical origin rejected: %d", accepted.Code)
			}
			redirect, err := url.Parse(accepted.Header().Get("Location"))
			if err != nil {
				t.Fatal(err)
			}
			flow.state = redirect.Query().Get("state")
			core.mu.Lock()
			calls, callback := core.start, core.redirectURIs[0]
			core.mu.Unlock()
			if calls != 1 || callback != test.public+s.path+"/callback" || s.base != test.public {
				t.Fatalf("callback URL rewritten or invalid origin consumed attempt: calls=%d callback=%s", calls, callback)
			}
			if result := flow.callback(t, flow.state, "code-"+flow.state); result.Code != http.StatusOK {
				t.Fatalf("callback=%d", result.Code)
			}
		})
	}
}

func TestOldClientCannotSendAfterDifferentAccountLogin(t *testing.T) {
	store := newMemoryStore()
	core := newCoreFixture(t)
	s := testService(t, store, core)
	first := beginFlow(t, s, store, "alice", 1)
	if first.callback(t, first.state, "code-"+first.state).Code != 200 {
		t.Fatal("first login failed")
	}
	old, err := s.ForIdentity(context.Background(), gateway.ExecutionIdentity{SlackUserID: "alice", PrincipalID: "sid-1"})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Account(context.Background(), accountJob(store, 3, "alice", gateway.JobAccountLogout)); err != nil {
		t.Fatal(err)
	}
	second := beginFlow(t, s, store, "alice", 2)
	if second.callback(t, second.state, "code-"+second.state).Code != 200 {
		t.Fatal("second login failed")
	}
	if _, err = old.CreateConversation(context.Background(), gateway.CreateConversationInput{AgentID: "steward"}); !errors.Is(err, gateway.ErrUserAuthenticationUnavailable) {
		t.Fatalf("stale client was not fenced: %v", err)
	}
	if core.creates != 0 {
		t.Fatal("stale client reached backend")
	}
	if _, err = s.Resolve(context.Background(), "alice", "sid-1"); !errors.Is(err, gateway.ErrDenied) {
		t.Fatalf("old conversation owner was replaced: %v", err)
	}
	if principal, err := s.Resolve(context.Background(), "alice", ""); err != nil || principal != "sid-2" {
		t.Fatalf("new account unavailable: %q %v", principal, err)
	}
}

func TestStaleCallbackDoesNotRetireSuccessfulLogin(t *testing.T) {
	store := newMemoryStore()
	core := newCoreFixture(t)
	s := testService(t, store, core)
	stale := beginFlow(t, s, store, "alice", 1)
	if err := s.Account(context.Background(), accountJob(store, 2, "alice", gateway.JobAccountLogin)); err != nil {
		t.Fatal(err)
	}
	first := openFlow(t, s, signInURL(t, accountResult(store, 2)))
	if w := first.callback(t, first.state, "code-"+first.state); w.Code != 200 {
		t.Fatalf("winning callback=%d", w.Code)
	}
	winner, err := s.ForIdentity(context.Background(), gateway.ExecutionIdentity{SlackUserID: "alice", PrincipalID: "sid-2"})
	if err != nil {
		t.Fatal(err)
	}
	if w := stale.callback(t, stale.state, "code-"+stale.state); w.Code != 400 {
		t.Fatalf("stale callback=%d", w.Code)
	}
	if principal, err := s.Resolve(context.Background(), "alice", "sid-2"); err != nil || principal != "sid-2" {
		t.Fatalf("winner no longer ready: %q %v", principal, err)
	}
	if _, err := winner.CreateConversation(context.Background(), gateway.CreateConversationInput{AgentID: "steward"}); err != nil {
		t.Fatalf("stale callback fenced winner: %v", err)
	}
	store.mu.Lock()
	row := cloneSession(store.sessions["alice"])
	store.mu.Unlock()
	if row.PrincipalID != "sid-2" || row.Revision != 3 {
		t.Fatal("stale callback overwrote winning durable session")
	}
}

func TestProtectedMetadataDenialIsNotReauthentication(t *testing.T) {
	store := newMemoryStore()
	core := newCoreFixture(t)
	s := testService(t, store, core)
	first := beginFlow(t, s, store, "alice", 1)
	if first.callback(t, first.state, "code-"+first.state).Code != 200 {
		t.Fatal("login failed")
	}
	core.mu.Lock()
	core.metadataStatus = http.StatusForbidden
	core.mu.Unlock()
	restarted := testService(t, store, core)
	if _, err := restarted.Resolve(context.Background(), "alice", "sid-1"); !errors.Is(err, gateway.ErrDenied) {
		t.Fatalf("protected access denial was not preserved: %v", err)
	}
	if store.marks != 0 {
		t.Fatal("permission denial invalidated authentication")
	}
	second := beginFlow(t, s, store, "bob", 2)
	if w := second.callback(t, second.state, "code-"+second.state); w.Code != http.StatusForbidden || !strings.Contains(w.Body.String(), "cannot access") {
		t.Fatalf("callback should explain account permission denial: %d", w.Code)
	}
}

func TestConfirmationNamesOriginalSlackAccountAndEscapesIt(t *testing.T) {
	store := newMemoryStore()
	core := newCoreFixture(t)
	s := testService(t, store, core)
	user := "<script>foreign</script>"
	if err := s.RequireLogin(context.Background(), &gateway.GatewayJob{ID: 1, Message: gateway.Message{AuthorID: user}}); err != nil {
		t.Fatal(err)
	}
	link := signInURL(t, store.requests[0].NoticeText)
	w := httptest.NewRecorder()
	s.ServeHTTP(w, httptest.NewRequest(http.MethodGet, link, nil))
	if w.Code != 200 || strings.Contains(w.Body.String(), user) || !strings.Contains(w.Body.String(), "&lt;script&gt;") || !strings.Contains(w.Body.String(), "steward") || !strings.Contains(w.Body.String(), "do not share") {
		t.Fatal("confirmation lacks an escaped account/integration or link privacy notice")
	}
}

func TestBoundCancellationFailsAttemptWithoutChangingSignedOutSession(t *testing.T) {
	for _, test := range []struct {
		name  string
		query url.Values
	}{
		{"access_denied", url.Values{"error": {"access_denied"}, "error_description": {"private-provider-description"}}},
		{"error_and_code", url.Values{"error": {"access_denied"}, "code": {"replace-with-valid-code"}}},
		{"missing_code", url.Values{}},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := newMemoryStore()
			core := newCoreFixture(t)
			s := testService(t, store, core)
			first := beginFlow(t, s, store, "alice", 1)
			if first.callback(t, first.state, "code-"+first.state).Code != 200 {
				t.Fatal("initial login failed")
			}
			client, err := s.ForIdentity(context.Background(), gateway.ExecutionIdentity{SlackUserID: "alice", PrincipalID: "sid-1"})
			if err != nil {
				t.Fatal(err)
			}
			if err := s.Account(context.Background(), accountJob(store, 3, "alice", gateway.JobAccountLogout)); err != nil {
				t.Fatal(err)
			}
			flow := beginFlow(t, s, store, "alice", 2)
			before, err := store.UserSession(context.Background(), "alice")
			if err != nil {
				t.Fatal(err)
			}
			query := make(url.Values)
			for key, values := range test.query {
				query[key] = append([]string(nil), values...)
			}
			query.Set("state", flow.state)
			if query.Has("code") {
				query.Set("code", "code-"+flow.state)
			}
			r := httptest.NewRequest(http.MethodGet, s.base+s.path+"/callback?"+query.Encode(), nil)
			for _, cookie := range flow.cookies {
				r.AddCookie(cookie)
			}
			w := httptest.NewRecorder()
			s.ServeHTTP(w, r)
			if w.Code != http.StatusBadRequest || strings.Contains(w.Body.String(), "private-provider-description") {
				t.Fatalf("unsafe cancellation response: %d %s", w.Code, w.Body.String())
			}
			attempt, err := store.LoginAttempt(context.Background(), authstate.Selector{StateHash: tokenHash(flow.state)})
			if err != nil || attempt.State != "failed" {
				t.Fatalf("attempt not failed: %+v %v", attempt, err)
			}
			after, err := store.UserSession(context.Background(), "alice")
			if err != nil || after.Revision != before.Revision || after.PrincipalID != before.PrincipalID || after.SessionValue != before.SessionValue || after.State != before.State {
				t.Fatal("cancellation changed the signed-out account")
			}
			core.mu.Lock()
			calls := core.complete
			core.mu.Unlock()
			if calls != 1 {
				t.Fatal("cancellation reached native token exchange")
			}
			if _, err = client.CreateConversation(context.Background(), gateway.CreateConversationInput{AgentID: "steward"}); !errors.Is(err, gateway.ErrUserAuthenticationRequired) && !errors.Is(err, gateway.ErrUserAuthenticationUnavailable) {
				t.Fatalf("logout left the old client usable: %v", err)
			}
			if w = flow.callback(t, flow.state, "code-"+flow.state); w.Code != http.StatusBadRequest {
				t.Fatalf("cancelled callback replay=%d", w.Code)
			}
		})
	}
}

func TestUnboundCancellationDoesNotConsumeAttempt(t *testing.T) {
	for _, test := range []string{"unknown_state", "missing_state", "missing_cookie", "wrong_cookie"} {
		t.Run(test, func(t *testing.T) {
			store := newMemoryStore()
			core := newCoreFixture(t)
			s := testService(t, store, core)
			flow := beginFlow(t, s, store, "alice", 1)
			state := flow.state
			if test == "unknown_state" {
				state = "foreign-state"
			}
			query := url.Values{"error": {"access_denied"}, "state": {state}}
			if test == "missing_state" {
				query.Del("state")
			}
			r := httptest.NewRequest(http.MethodGet, s.base+s.path+"/callback?"+query.Encode(), nil)
			if test != "missing_cookie" {
				for _, cookie := range flow.cookies {
					copy := *cookie
					if test == "wrong_cookie" {
						copy.Value = "foreign-browser"
					}
					r.AddCookie(&copy)
				}
			}
			w := httptest.NewRecorder()
			s.ServeHTTP(w, r)
			if w.Code != http.StatusBadRequest && w.Code != http.StatusForbidden {
				t.Fatalf("unbound cancellation=%d", w.Code)
			}
			attempt, err := store.LoginAttempt(context.Background(), authstate.Selector{StateHash: tokenHash(flow.state)})
			if err != nil || attempt.State != "redirected" {
				t.Fatalf("unbound cancellation consumed attempt: %+v %v", attempt, err)
			}
			if core.complete != 0 {
				t.Fatal("unbound cancellation reached Core")
			}
			if w = flow.callback(t, flow.state, "code-"+flow.state); w.Code != 200 {
				t.Fatalf("valid original callback rejected: %d", w.Code)
			}
		})
	}
}

func TestNativeMetadataRetryFloorsPreventEarlyRestore(t *testing.T) {
	for _, test := range []struct {
		name   string
		status int
		header string
		floor  time.Duration
	}{
		{"server_rate_limit", http.StatusTooManyRequests, "120", 120 * time.Second},
		{"native_refresh_cooldown", http.StatusUnauthorized, "", 30 * time.Second},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := newMemoryStore()
			core := newCoreFixture(t)
			s := testService(t, store, core)
			flow := beginFlow(t, s, store, "alice", 1)
			if flow.callback(t, flow.state, "code-"+flow.state).Code != 200 {
				t.Fatal("initial login failed")
			}
			core.mu.Lock()
			core.metadataStatus = test.status
			core.metadataRetryAfter = test.header
			core.mu.Unlock()
			restarted := testService(t, store, core)
			clock := time.Now()
			restarted.now = func() time.Time { return clock }
			if _, err := restarted.Resolve(context.Background(), "alice", "sid-1"); !errors.Is(err, gateway.ErrUserAuthenticationUnavailable) {
				t.Fatalf("initial restore=%v", err)
			}
			clock = clock.Add(test.floor - time.Millisecond)
			if _, err := restarted.Resolve(context.Background(), "alice", "sid-1"); !errors.Is(err, gateway.ErrUserAuthenticationUnavailable) {
				t.Fatalf("cached restore=%v", err)
			}
			core.mu.Lock()
			calls := core.attach
			core.mu.Unlock()
			if calls != 1 || store.marks != 0 {
				t.Fatalf("early retry or invalidation: attaches=%d marks=%d", calls, store.marks)
			}
			clock = clock.Add(2 * time.Millisecond)
			if _, err := restarted.Resolve(context.Background(), "alice", "sid-1"); !errors.Is(err, gateway.ErrUserAuthenticationUnavailable) {
				t.Fatalf("next restore=%v", err)
			}
			core.mu.Lock()
			calls = core.attach
			core.mu.Unlock()
			if calls != 2 {
				t.Fatalf("retry did not resume at native floor: %d", calls)
			}
		})
	}
}

func TestNativeClientRateLimitPreservesServerRetryFloor(t *testing.T) {
	store := newMemoryStore()
	core := newCoreFixture(t)
	s := testService(t, store, core)
	flow := beginFlow(t, s, store, "alice", 1)
	if flow.callback(t, flow.state, "code-"+flow.state).Code != 200 {
		t.Fatal("initial login failed")
	}
	clock := time.Now()
	s.now = func() time.Time { return clock }
	client, err := s.ForIdentity(context.Background(), gateway.ExecutionIdentity{SlackUserID: "alice", PrincipalID: "sid-1"})
	if err != nil {
		t.Fatal(err)
	}
	core.mu.Lock()
	core.createStatus = http.StatusTooManyRequests
	core.createRetryAfter = "120"
	core.mu.Unlock()
	if _, err = client.CreateConversation(context.Background(), gateway.CreateConversationInput{AgentID: "steward"}); !errors.Is(err, gateway.ErrUserAuthenticationUnavailable) {
		t.Fatalf("create=%v", err)
	}
	clock = clock.Add(119 * time.Second)
	if _, err = s.Resolve(context.Background(), "alice", "sid-1"); !errors.Is(err, gateway.ErrUserAuthenticationUnavailable) {
		t.Fatalf("early restore=%v", err)
	}
	core.mu.Lock()
	calls := core.attach
	core.mu.Unlock()
	if calls != 0 || store.marks != 0 {
		t.Fatal("rate limit retried early or logged user out")
	}
	clock = clock.Add(2 * time.Second)
	if _, err = s.Resolve(context.Background(), "alice", "sid-1"); err != nil {
		t.Fatalf("restore after floor=%v", err)
	}
	core.mu.Lock()
	calls = core.attach
	core.mu.Unlock()
	if calls != 1 {
		t.Fatalf("attach=%d", calls)
	}
}
