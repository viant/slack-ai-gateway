package slack

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sdk "github.com/slack-go/slack"
	"github.com/slack-go/slack/socketmode"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

type elicitationHandlerFixture struct {
	open     func(context.Context, gateway.ElicitationInteraction) (*gateway.ElicitationViewData, error)
	snapshot func(context.Context, gateway.ElicitationInteraction) (*gateway.ElicitationViewData, error)
	submit   func(context.Context, gateway.ElicitationInteraction, string, json.RawMessage) error
	activate func(context.Context, gateway.ElicitationInteraction) error
}

func (f *elicitationHandlerFixture) OpenElicitation(ctx context.Context, i gateway.ElicitationInteraction) (*gateway.ElicitationViewData, error) {
	return f.open(ctx, i)
}

func (f *elicitationHandlerFixture) SnapshotElicitation(ctx context.Context, i gateway.ElicitationInteraction) (*gateway.ElicitationViewData, error) {
	return f.snapshot(ctx, i)
}

func (f *elicitationHandlerFixture) SubmitElicitation(ctx context.Context, i gateway.ElicitationInteraction, hash string, raw json.RawMessage) error {
	return f.submit(ctx, i, hash, raw)
}

func (f *elicitationHandlerFixture) ActivateElicitation(ctx context.Context, i gateway.ElicitationInteraction) error {
	return f.activate(ctx, i)
}

type elicitationSessionFixture struct {
	fakeSession
	ackPayload func(string, any) error
}

func (f *elicitationSessionFixture) AckCtx(_ context.Context, id string, payload any) error {
	return f.ackPayload(id, payload)
}

func elicitationCallbackFixture(kind sdk.InteractionType) sdk.InteractionCallback {
	return sdk.InteractionCallback{Type: kind, APIAppID: "A", Team: sdk.Team{ID: "T"}, User: sdk.User{ID: "U1"},
		Channel: sdk.Channel{GroupConversation: sdk.GroupConversation{Conversation: sdk.Conversation{ID: "C"}}}}
}

func elicitationRequest(t *testing.T, callback sdk.InteractionCallback) socketmode.Request {
	t.Helper()
	raw, err := json.Marshal(callback)
	if err != nil {
		t.Fatal(err)
	}
	return socketmode.Request{Type: socketmode.RequestTypeInteractive, EnvelopeID: "interaction-envelope", Payload: raw}
}

func TestElicitationSourceUsesNativeLoadingModalBeforeBackend(t *testing.T) {
	data := elicitationTestData(elicitationAllFields)
	loadingOpened, backendEntered, releaseBackend := make(chan struct{}), make(chan struct{}), make(chan struct{})
	defer close(releaseBackend)
	var mu sync.Mutex
	var updates []sdk.ModalViewRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer synthetic-bot" {
			t.Error("native SDK bot credential missing")
		}
		var request struct {
			TriggerID string               `json:"trigger_id"`
			ViewID    string               `json:"view_id"`
			Hash      string               `json:"hash"`
			View      sdk.ModalViewRequest `json:"view"`
		}
		if json.NewDecoder(r.Body).Decode(&request) != nil {
			t.Error("invalid native view request")
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/views.open":
			if request.TriggerID != "trigger" || len(elicitationInputs(request.View)) != 0 {
				t.Error("loading view did not precede authenticated backend access")
			}
			close(loadingOpened)
			fmt.Fprint(w, `{"ok":true,"view":{"id":"V1","hash":"loading-hash"}}`)
		case "/views.update":
			if request.ViewID != "V1" || request.Hash != "loading-hash" || len(elicitationInputs(request.View)) != 8 {
				t.Errorf("form did not replace the same loading modal: %+v", request)
			}
			mu.Lock()
			updates = append(updates, request.View)
			mu.Unlock()
			fmt.Fprint(w, `{"ok":true,"view":{"id":"V1","hash":"form-hash"}}`)
		default:
			t.Error("unexpected Slack endpoint", r.URL.Path)
		}
	}))
	defer server.Close()
	acked := false
	source := &Source{route: testRoute, log: quietLog(), views: sdk.New("synthetic-bot", sdk.OptionAPIURL(server.URL+"/")),
		session: &elicitationSessionFixture{ackPayload: func(string, any) error { acked = true; return nil }}}
	source.SetElicitationHandler(&elicitationHandlerFixture{open: func(ctx context.Context, i gateway.ElicitationInteraction) (*gateway.ElicitationViewData, error) {
		select {
		case <-loadingOpened:
		default:
			t.Error("backend call consumed the trigger before loading view")
		}
		if i.ViewID != "V1" || i.Reference != data.Reference || i.UserID != "U1" {
			t.Errorf("interaction lost original owner or view binding: %+v", i)
		}
		close(backendEntered)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-releaseBackend:
			return &data, nil
		}
	}})
	callback := elicitationCallbackFixture(sdk.InteractionTypeBlockActions)
	callback.TriggerID = "trigger"
	callback.ActionCallback.BlockActions = []*sdk.BlockAction{{ActionID: elicitationAction, Value: data.Reference}}
	start := time.Now()
	if err := source.handle(t.Context(), elicitationRequest(t, callback), nil); err != nil || !acked || time.Since(start) > time.Second {
		t.Fatal("slow backend delayed Socket Mode ACK", err)
	}
	select {
	case <-backendEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("loading view or backend request missing")
	}
	// Finish outside the deferred close, then join tracked source work.
	go func() { releaseBackend <- struct{}{} }()
	source.interactionWorkers.Wait()
	mu.Lock()
	defer mu.Unlock()
	if len(updates) != 1 {
		t.Fatal("form not loaded once")
	}
}

func TestElicitationSubmissionCommitsBeforeACKAndActivatesAfter(t *testing.T) {
	data := elicitationTestData(`{"type":"object","properties":{"count":{"type":"integer"},"enabled":{"type":"boolean"}},"required":["count","enabled"]}`)
	form, _ := compileElicitationForm(data.Request.Schema)
	view, _ := form.view(data)
	callback := elicitationCallbackFixture(sdk.InteractionTypeViewSubmission)
	callback.View = sdk.View{ID: "V-submit", Hash: "form-hash", CallbackID: view.CallbackID, PrivateMetadata: view.PrivateMetadata,
		State: &sdk.ViewState{Values: elicitationStateFor(form, map[string]sdk.BlockAction{
			"count": {Value: "0"}, "enabled": {SelectedOption: sdk.OptionBlockObject{Value: "o1"}},
		})}}
	var events []string
	source := &Source{route: testRoute, log: quietLog(), session: &elicitationSessionFixture{ackPayload: func(_ string, payload any) error {
		events = append(events, "ack")
		ack, ok := payload.(*sdk.ViewSubmissionResponse)
		if !ok || ack.ResponseAction != sdk.RAUpdate || ack.View == nil || len(elicitationInputs(*ack.View)) != 0 {
			t.Fatalf("accepted response did not ACK processing view: %+v", payload)
		}
		return nil
	}}}
	source.SetElicitationHandler(&elicitationHandlerFixture{
		snapshot: func(_ context.Context, i gateway.ElicitationInteraction) (*gateway.ElicitationViewData, error) {
			events = append(events, "snapshot")
			if i.SchemaHash != data.SchemaHash || i.ViewID != "V-submit" {
				t.Fatal("shown schema hash or submitted view was lost")
			}
			return &data, nil
		},
		submit: func(_ context.Context, _ gateway.ElicitationInteraction, hash string, raw json.RawMessage) error {
			events = append(events, "commit")
			if hash != data.SchemaHash || string(raw) != `{"count":0,"enabled":false}` {
				t.Fatalf("durable response changed native values: %s", raw)
			}
			return nil
		},
		activate: func(context.Context, gateway.ElicitationInteraction) error {
			events = append(events, "activate")
			return nil
		},
	})
	if err := source.handle(t.Context(), elicitationRequest(t, callback), nil); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(events, []string{"snapshot", "commit", "ack", "activate"}) {
		t.Fatal("submission violated durable ACK/dispatch ordering", events)
	}
}

func TestElicitationSubmissionUsesLayoutOfOpenedModal(t *testing.T) {
	options := segmentOptionNames(37)
	data := elicitationPropertiesTestData(t, map[string]any{"selections": segmentElicitationProperty(options)}, "selections")
	view, err := (&Source{}).renderElicitationForm(data)
	if err != nil {
		t.Fatal(err)
	}
	inputs := checkboxTestInputs(view)
	if view.CallbackID != elicitationCheckboxCallback || len(inputs) != 4 {
		t.Fatal("the default modal should contain four groups")
	}
	want, err := json.Marshal(map[string][]string{"selections": {options[36]}})
	if err != nil {
		t.Fatal(err)
	}

	for _, test := range []struct {
		name       string
		callbackID string
		values     map[string]map[string]sdk.BlockAction
	}{
		{"dropdown_opened_before_upgrade", elicitationCallback, map[string]map[string]sdk.BlockAction{
			inputs[0].BlockID: {elicitationValueAction: {SelectedOptions: []sdk.OptionBlockObject{{Value: "o36"}}}},
		}},
		{"default_checkboxes", view.CallbackID, checkboxTestSelections(inputs, map[int][]int{3: {6}})},
	} {
		t.Run(test.name, func(t *testing.T) {
			var acknowledged, activated bool
			source := &Source{route: testRoute, log: quietLog(), session: &elicitationSessionFixture{ackPayload: func(_ string, payload any) error {
				ack, ok := payload.(*sdk.ViewSubmissionResponse)
				acknowledged = ok && ack.ResponseAction == sdk.RAUpdate && ack.View != nil && ack.View.Title != nil && ack.View.Title.Text == "Processing your input"
				return nil
			}}}
			source.SetElicitationHandler(&elicitationHandlerFixture{
				snapshot: func(_ context.Context, interaction gateway.ElicitationInteraction) (*gateway.ElicitationViewData, error) {
					if interaction.SchemaHash != data.SchemaHash {
						t.Fatal("submission detached from its original schema")
					}
					return &data, nil
				},
				submit: func(_ context.Context, _ gateway.ElicitationInteraction, hash string, raw json.RawMessage) error {
					if hash != data.SchemaHash || string(raw) != string(want) {
						t.Fatalf("submission used a different layout or values: %s", raw)
					}
					return nil
				},
				activate: func(context.Context, gateway.ElicitationInteraction) error {
					activated = true
					return nil
				},
			})
			callback := elicitationCallbackFixture(sdk.InteractionTypeViewSubmission)
			callback.View = sdk.View{ID: "V-submit", Hash: "form-hash", CallbackID: test.callbackID,
				PrivateMetadata: view.PrivateMetadata, State: &sdk.ViewState{Values: test.values}}
			if err := source.handle(t.Context(), elicitationRequest(t, callback), nil); err != nil {
				t.Fatal(err)
			}
			if !acknowledged || !activated {
				t.Fatal("opened modal could not be submitted")
			}
		})
	}
}

func TestElicitationSubmissionFailureNeverActivatesAndKeepsValuesOnRollback(t *testing.T) {
	for _, test := range []struct {
		name, tx string
		observed bool
		ackError bool
	}{
		{name: "definite_rollback", tx: "rolled_back", observed: true},
		{name: "commit_unknown", tx: "commit_unknown", observed: true},
		{name: "completion_unobserved"},
		{name: "ack_failed", ackError: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			data := elicitationTestData(`{"type":"object","properties":{"input":{"type":"string"}}}`)
			form, _ := compileElicitationForm(data.Request.Schema)
			view, _ := form.view(data)
			callback := elicitationCallbackFixture(sdk.InteractionTypeViewSubmission)
			callback.View = sdk.View{ID: "V", CallbackID: view.CallbackID, PrivateMetadata: view.PrivateMetadata,
				Blocks: view.Blocks, State: &sdk.ViewState{Values: elicitationStateFor(form, map[string]sdk.BlockAction{"input": {Value: "my edited value"}})}}
			activated := false
			source := &Source{route: testRoute, log: quietLog(), session: &elicitationSessionFixture{ackPayload: func(_ string, payload any) error {
				ack := payload.(*sdk.ViewSubmissionResponse)
				if test.tx == "rolled_back" {
					if ack.ResponseAction != sdk.RAErrors || len(ack.Errors) != 1 {
						t.Fatal("definite rollback discarded Slack's entered values")
					}
				} else if ack.ResponseAction != sdk.RAUpdate || ack.View == nil || len(elicitationInputs(*ack.View)) != 0 {
					t.Fatal("unknown outcome permitted changing an uncertain response")
				}
				if test.ackError {
					return errors.New("synthetic lost ACK")
				}
				return nil
			}}}
			source.SetElicitationHandler(&elicitationHandlerFixture{
				snapshot: func(context.Context, gateway.ElicitationInteraction) (*gateway.ElicitationViewData, error) {
					return &data, nil
				},
				submit: func(context.Context, gateway.ElicitationInteraction, string, json.RawMessage) error {
					if test.ackError {
						return nil
					}
					return &gateway.StorageError{TransactionState: test.tx, CompletionObserved: test.observed, Attempts: 1}
				},
				activate: func(context.Context, gateway.ElicitationInteraction) error { activated = true; return nil },
			})
			if err := source.handle(t.Context(), elicitationRequest(t, callback), nil); err != nil || activated {
				t.Fatal("failed persistence/ACK activated dispatch", err)
			}
		})
	}
}

func TestElicitationSourceRejectsStaleAndForeignSubmissions(t *testing.T) {
	for _, scenario := range []string{"stale_schema", "url_mode", "future_status", "other_app", "other_workspace", "closed"} {
		t.Run(scenario, func(t *testing.T) {
			data := elicitationTestData(`{"type":"object","properties":{"input":{"type":"string"}}}`)
			form, _ := compileElicitationForm(data.Request.Schema)
			view, _ := form.view(data)
			callback := elicitationCallbackFixture(sdk.InteractionTypeViewSubmission)
			callback.View = sdk.View{ID: "V", CallbackID: view.CallbackID, PrivateMetadata: view.PrivateMetadata,
				State: &sdk.ViewState{Values: elicitationStateFor(form, map[string]sdk.BlockAction{"input": {Value: "answer"}})}}
			switch scenario {
			case "stale_schema":
				data.SchemaHash = "new-schema-hash"
			case "url_mode":
				data.Request.Mode = "url"
			case "future_status":
				data.Request.Status = "future_input_state"
			case "other_app":
				callback.APIAppID = "other"
			case "other_workspace":
				callback.Team.ID = "other"
			case "closed":
				callback.Type = sdk.InteractionTypeViewClosed
			}
			acknowledged := false
			source := &Source{route: testRoute, log: quietLog(), session: &elicitationSessionFixture{ackPayload: func(string, any) error { acknowledged = true; return nil }}}
			source.SetElicitationHandler(&elicitationHandlerFixture{
				snapshot: func(context.Context, gateway.ElicitationInteraction) (*gateway.ElicitationViewData, error) {
					return &data, nil
				},
				submit: func(context.Context, gateway.ElicitationInteraction, string, json.RawMessage) error {
					t.Fatal("stale/foreign/closed form queued a response")
					return nil
				},
				activate: func(context.Context, gateway.ElicitationInteraction) error {
					t.Fatal("invalid form activated a response")
					return nil
				},
			})
			if err := source.handle(t.Context(), elicitationRequest(t, callback), nil); err != nil || !acknowledged {
				t.Fatal("invalid interaction disrupted Socket Mode", err)
			}
		})
	}
}

func TestElicitationDuplicateSubmissionCannotOverwriteTerminalModal(t *testing.T) {
	for _, state := range []string{"staged", "pending", "sending", "uncertain", "accepted", "resolved"} {
		t.Run(state, func(t *testing.T) {
			data := elicitationTestData(`{"type":"object","properties":{"input":{"type":"string"}}}`)
			form, _ := compileElicitationForm(data.Request.Schema)
			view, _ := form.view(data)
			data.State, data.Response = state, json.RawMessage(`{"input":"already committed"}`)
			callback := elicitationCallbackFixture(sdk.InteractionTypeViewSubmission)
			callback.View = sdk.View{ID: "V", CallbackID: view.CallbackID, PrivateMetadata: view.PrivateMetadata,
				State: &sdk.ViewState{Values: elicitationStateFor(form, map[string]sdk.BlockAction{"input": {Value: "different late input"}})}}
			acked, activated := false, false
			source := &Source{route: testRoute, log: quietLog(), session: &elicitationSessionFixture{ackPayload: func(_ string, payload any) error {
				acked = true
				if payload != nil {
					t.Fatal("duplicate ACK could overwrite terminal UI")
				}
				return nil
			}}}
			source.SetElicitationHandler(&elicitationHandlerFixture{
				snapshot: func(context.Context, gateway.ElicitationInteraction) (*gateway.ElicitationViewData, error) {
					return &data, nil
				},
				submit: func(context.Context, gateway.ElicitationInteraction, string, json.RawMessage) error {
					t.Fatal("duplicate replaced committed response")
					return nil
				},
				activate: func(context.Context, gateway.ElicitationInteraction) error {
					activated = true
					if !acked {
						t.Fatal("activation preceded ACK")
					}
					return nil
				},
			})
			if err := source.handle(t.Context(), elicitationRequest(t, callback), nil); err != nil || !acked || activated != (state == "staged") {
				t.Fatalf("unexpected duplicate disposition: ack=%v activated=%v err=%v", acked, activated, err)
			}
		})
	}
}

func TestElicitationNativeViewCompletionRestoresExactResponse(t *testing.T) {
	data := elicitationTestData(elicitationAllFields)
	record := gateway.ElicitationRecord{ElicitationKey: gateway.ElicitationKey{JobID: 1, NativeID: "native-form"}, Request: data.Request,
		SchemaHash: data.SchemaHash, ViewID: "V-result", ViewHash: "old-submission-hash",
		Response: json.RawMessage(`{"tekst Żółć":"edited","count":0,"enabled":false,"channels":[]}`)}
	views := make(chan sdk.ModalViewRequest, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			ViewID string               `json:"view_id"`
			Hash   string               `json:"hash"`
			View   sdk.ModalViewRequest `json:"view"`
		}
		if r.URL.Path != "/views.update" || json.NewDecoder(r.Body).Decode(&request) != nil || request.ViewID != record.ViewID || request.Hash != "" {
			t.Error("completion targeted a different view or stale submitted hash")
		}
		views <- request.View
		fmt.Fprint(w, `{"ok":true,"view":{"id":"V-result","hash":"new-hash"}}`)
	}))
	defer server.Close()
	source := &Source{views: sdk.New("synthetic-bot", sdk.OptionAPIURL(server.URL+"/"))}
	if err := source.UpdateElicitationView(t.Context(), record, "failed"); err != nil {
		t.Fatal(err)
	}
	inputs := elicitationInputs(<-views)
	if got := inputs["Message"].Element.(*sdk.PlainTextInputBlockElement); got.InitialValue != "edited" {
		t.Fatal("producer validation failure lost edited response")
	}
	if got := inputs["enabled"].Element.(*sdk.SelectBlockElement); got.InitialOption == nil || got.InitialOption.Value != "o1" {
		t.Fatal("false was lost while restoring rejected input")
	}
	if got := inputs["optional"].Element.(*sdk.PlainTextInputBlockElement); got.InitialValue != "" {
		t.Fatal("optional original default reappeared after rejection")
	}
	if err := source.UpdateElicitationView(t.Context(), record, "accepted"); err != nil {
		t.Fatal("accepted response still showed an editable form", err)
	}
	if len(elicitationInputs(<-views)) != 0 {
		t.Fatal("accepted response still showed an editable form")
	}
}

func TestElicitationSenderPreservesPersistedBlocks(t *testing.T) {
	data := elicitationTestData(elicitationAllFields)
	part := (&Source{}).ElicitationInvitation(data)
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/chat.postMessage" || r.ParseForm() != nil {
			t.Error("unexpected native message request")
		}
		var got, want any
		if json.Unmarshal([]byte(r.FormValue("blocks")), &got) != nil || json.Unmarshal([]byte(part.Blocks), &want) != nil || !reflect.DeepEqual(got, want) || r.FormValue("text") != part.Text || r.FormValue("thread_ts") != "1.000001" || r.FormValue("channel") != "C" {
			t.Error("native message delivery altered durable blocks, fallback or destination")
		}
		fmt.Fprint(w, `{"ok":true,"channel":"C","ts":"2.000001"}`)
	}))
	defer server.Close()
	sender := &Sender{api: sdk.New("synthetic-bot", sdk.OptionAPIURL(server.URL+"/")), route: testRoute}
	out := gateway.SlackOutgoingMessage{ThreadKey: gateway.ThreadKey{WorkspaceID: "T", ChannelID: "C", RootTS: "1.000001"}, Kind: gateway.DeliveryElicitationNotice, Text: part.Text, Format: part.Format, Blocks: part.Blocks}
	if _, err := sender.Send(t.Context(), out); err != nil || calls.Load() != 1 {
		t.Fatal("durable invitation was not delivered once", err)
	}
	for _, invalid := range []string{"not json", "[]", "{}", strings.Repeat("[", 2)} {
		out.Blocks = invalid
		if _, err := sender.Send(t.Context(), out); err == nil || calls.Load() != 1 {
			t.Fatal("malformed durable blocks reached Slack")
		}
	}
}
