package slack

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	sdk "github.com/slack-go/slack"
	"github.com/slack-go/slack/socketmode"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

type elicitationViewAPI interface {
	OpenViewContext(context.Context, string, sdk.ModalViewRequest) (*sdk.ViewResponse, error)
	UpdateViewContext(context.Context, sdk.ModalViewRequest, string, string, string) (*sdk.ViewResponse, error)
}

type elicitationViewMetadata struct {
	Reference  string `json:"reference"`
	SchemaHash string `json:"schemaHash"`
}

var _ gateway.ElicitationUI = (*Source)(nil)

// SetElicitationHandler is called during runtime construction, before Run.
func (s *Source) SetElicitationHandler(handler gateway.ElicitationInteractionHandler) {
	s.interactions = handler
}

func elicitationCanForm(request gateway.Elicitation) bool {
	return (request.Mode == "" || request.Mode == "form") && (request.Status == "" || request.Status == "pending")
}

func (s *Source) renderElicitationForm(data gateway.ElicitationViewData) (sdk.ModalViewRequest, error) {
	if !elicitationCanForm(data.Request) {
		return sdk.ModalViewRequest{}, gateway.ErrElicitationInvalid
	}
	form, err := compileElicitationForm(data.Request.Schema)
	if err != nil {
		return sdk.ModalViewRequest{}, err
	}
	return form.view(data)
}

func elicitationFullFormAction(url string) *sdk.ActionBlock {
	button := sdk.NewButtonBlockElement("elicitation_full_form", "", elicitationPlain("Open full form"))
	button.URL = url
	return sdk.NewActionBlock("", button)
}

func (s *Source) ElicitationInvitation(data gateway.ElicitationViewData) gateway.ReplyPart {
	message := data.Request.Message
	lead := "The agent needs your input to continue."
	if name := strings.TrimSpace(data.DisplayName); name != "" {
		lead = name + " needs your input to continue."
	}
	if runes := []rune(lead); len(runes) > 2800 {
		lead = string(runes[:2800]) + "…"
	}
	// The invitation is a summary; the full instructions remain in the form.
	if runes := []rune(message); len(runes) > 2800 {
		message = string(runes[:2800]) + "…"
	}
	blocks := []sdk.Block{sdk.NewSectionBlock(elicitationPlain(lead), nil, nil)}
	if strings.TrimSpace(message) != "" {
		blocks = append(blocks, sdk.NewSectionBlock(elicitationPlain(message), nil, nil))
	}
	var buttons []sdk.BlockElement
	if data.URL != "" {
		full := sdk.NewButtonBlockElement("elicitation_full_form", "", elicitationPlain("Open full form"))
		full.URL = data.URL
		buttons = append(buttons, full)
	}
	if _, err := s.renderElicitationForm(data); err == nil {
		buttons = append(buttons, sdk.NewButtonBlockElement(elicitationAction, data.Reference, elicitationPlain("Fill in here")))
	}
	if len(buttons) > 0 {
		blocks = append(blocks, sdk.NewActionBlock("", buttons...))
	}
	text := lead
	if strings.TrimSpace(message) != "" {
		text += "\n" + message
	}
	if data.URL != "" {
		text += "\nOpen the full form: " + data.URL
	}
	var fallback strings.Builder
	for _, part := range gateway.RenderText(text) {
		fallback.WriteString(part.Text)
	}
	raw, _ := json.Marshal(blocks)
	return gateway.ReplyPart{Text: fallback.String(), Format: gateway.ReplyPlain, Blocks: string(raw)}
}

func elicitationMessageView(title, message string) sdk.ModalViewRequest {
	view := sdk.ModalViewRequest{Type: sdk.VTModal, Title: elicitationPlain(title), Close: elicitationPlain("Back")}
	if message != "" {
		view.Blocks.BlockSet = []sdk.Block{sdk.NewSectionBlock(elicitationPlain(message), nil, nil)}
	}
	return view
}

func elicitationProcessingView() sdk.ModalViewRequest {
	return elicitationMessageView("Processing your input", "Your response is being checked. You can close this window; the result will return to the original Slack thread.")
}

func elicitationFullFormView(url string) sdk.ModalViewRequest {
	view := elicitationMessageView("Your input", "Please complete this input using the full form.")
	if url != "" {
		view.Blocks.BlockSet = append(view.Blocks.BlockSet, elicitationFullFormAction(url))
	}
	return view
}

func elicitationUnconfirmedView(url string) sdk.ModalViewRequest {
	view := elicitationMessageView("Check the full form", "We could not confirm whether your response was accepted. Open the full form to check. The result will return to the original Slack thread.")
	if url != "" {
		view.Blocks.BlockSet = append(view.Blocks.BlockSet, elicitationFullFormAction(url))
	}
	return view
}

func elicitationErrorView(err error) sdk.ModalViewRequest {
	message := "The form is temporarily unavailable. Reopen it from the Slack thread, or use the full form."
	switch {
	case errors.Is(err, gateway.ErrElicitationResolved):
		message = "This form has already been completed. The task will continue in the original Slack thread."
	case errors.Is(err, gateway.ErrUserAuthenticationRequired):
		message = "Sign in with the original account using !account login in Slack, then reopen this form."
	case errors.Is(err, gateway.ErrBackendAuth):
		message = "The backend connection needs attention. Reopen this form after the connection is restored."
	case errors.Is(err, gateway.ErrDenied):
		message = "This form belongs to another user or account. Use the Slack user and account that started this task."
	case errors.Is(err, gateway.ErrElicitationInvalid), errors.Is(err, gateway.ErrConflict):
		message = "This form has changed or a response is already being processed. Reopen it from the Slack thread."
	}
	return elicitationMessageView("Your input", message)
}

func (s *Source) UpdateElicitationView(ctx context.Context, record gateway.ElicitationRecord, state string) error {
	if record.ViewID == "" || s.views == nil {
		return nil
	}
	view := elicitationProcessingView()
	switch state {
	case "accepted":
		view = elicitationMessageView("Input received", "Your response was accepted. The result will return to the original Slack thread.")
	case "resolved":
		view = elicitationErrorView(gateway.ErrElicitationResolved)
	case "uncertain":
		view = elicitationUnconfirmedView(record.Request.ConversationURL)
	case "failed":
		if record.LastError == "authentication_required" {
			view = elicitationErrorView(gateway.ErrUserAuthenticationRequired)
			break
		}
		if record.LastError == "access_denied" {
			view = elicitationErrorView(gateway.ErrDenied)
			break
		}
		reference, _ := json.Marshal(record.ElicitationKey)
		data := gateway.ElicitationViewData{Reference: string(reference), Request: record.Request, SchemaHash: record.SchemaHash,
			URL: record.Request.ConversationURL, Response: record.Response, State: state}
		if restored, err := s.renderElicitationForm(data); err == nil {
			view = restored
		} else {
			view = elicitationFullFormView(data.URL)
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	// The submission ACK replaced the form with a processing view; its hash is
	// newer than the persisted submitted view's hash. Address this exact view ID.
	_, err := s.views.UpdateViewContext(ctx, view, "", "", record.ViewID)
	if err != nil {
		return operationFailure(err, "bot", "update_view", nil)
	}
	return nil
}

func (s *Source) handleElicitationInteraction(ctx context.Context, req socketmode.Request) bool {
	if req.Type != socketmode.RequestTypeInteractive || s.interactions == nil {
		return false
	}
	var callback sdk.InteractionCallback
	if json.Unmarshal(req.Payload, &callback) != nil || callback.APIAppID != s.route.AppID || callback.Team.ID != s.route.WorkspaceID || callback.User.ID == "" {
		s.ack(ctx, req.EnvelopeID)
		return true
	}
	interaction := gateway.ElicitationInteraction{AppID: callback.APIAppID, WorkspaceID: callback.Team.ID, UserID: callback.User.ID,
		ChannelID: callback.Channel.ID, MessageTS: callback.Message.Timestamp, ViewID: callback.View.ID, ViewHash: callback.View.Hash}
	if interaction.ChannelID == "" {
		interaction.ChannelID = callback.Container.ChannelID
	}
	if interaction.MessageTS == "" {
		interaction.MessageTS = callback.Container.MessageTs
	}
	switch callback.Type {
	case sdk.InteractionTypeBlockActions:
		for _, action := range callback.ActionCallback.BlockActions {
			if action != nil && action.ActionID == elicitationAction && action.Value != "" && callback.TriggerID != "" && s.views != nil {
				interaction.Reference = action.Value
				s.ack(ctx, req.EnvelopeID)
				s.interactionWorkers.Add(1)
				go func() {
					defer s.interactionWorkers.Done()
					s.openElicitationView(ctx, callback.TriggerID, interaction)
				}()
				return true
			}
		}
		s.ack(ctx, req.EnvelopeID) // Includes the ordinary full-form URL button.
	case sdk.InteractionTypeViewSubmission:
		if callback.View.CallbackID != elicitationCallback && callback.View.CallbackID != elicitationCheckboxCallback {
			return false
		}
		s.submitElicitationView(ctx, req.EnvelopeID, callback, interaction)
	default:
		s.ack(ctx, req.EnvelopeID) // Closing a modal never declines an elicitation.
	}
	return true
}

func (s *Source) openElicitationView(ctx context.Context, trigger string, interaction gateway.ElicitationInteraction) {
	openCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	opened, err := s.views.OpenViewContext(openCtx, trigger, elicitationMessageView("Your input", "Loading your form…"))
	cancel()
	if err != nil || opened == nil || opened.ID == "" {
		s.log.Warn("elicitation_view_unavailable", "phase", "open_view")
		return
	}
	interaction.ViewID, interaction.ViewHash = opened.ID, opened.Hash
	loadCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	data, err := s.interactions.OpenElicitation(loadCtx, interaction)
	view := elicitationErrorView(err)
	if err == nil && data != nil {
		view = elicitationFullFormView(data.URL)
		switch data.State {
		case "uncertain":
			view = elicitationUnconfirmedView(data.URL)
		case "staged", "pending", "sending":
			if len(data.Response) != 0 {
				view = elicitationProcessingView()
				break
			}
			fallthrough
		case "", "waiting", "failed":
			if rendered, err := s.renderElicitationForm(*data); err == nil {
				view = rendered
			}
		case "accepted", "resolved":
			view = elicitationErrorView(gateway.ErrElicitationResolved)
		}
	}
	updateCtx, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	if _, err = s.views.UpdateViewContext(updateCtx, view, "", opened.Hash, opened.ID); err != nil {
		s.log.Warn("elicitation_view_unavailable", "phase", "update_view")
	}
}

func (s *Source) submitElicitationView(ctx context.Context, envelope string, callback sdk.InteractionCallback, interaction gateway.ElicitationInteraction) {
	var metadata elicitationViewMetadata
	if json.Unmarshal([]byte(callback.View.PrivateMetadata), &metadata) != nil || metadata.Reference == "" || metadata.SchemaHash == "" || callback.View.State == nil {
		s.ackElicitationPayload(ctx, envelope, sdk.NewUpdateViewSubmissionResponse(viewPointer(elicitationErrorView(gateway.ErrElicitationInvalid))))
		return
	}
	interaction.Reference, interaction.SchemaHash = metadata.Reference, metadata.SchemaHash
	acceptCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	data, err := s.interactions.SnapshotElicitation(acceptCtx, interaction)
	if err != nil || data == nil || data.SchemaHash != metadata.SchemaHash {
		if err != nil && !errors.Is(err, gateway.ErrDenied) && !errors.Is(err, gateway.ErrUserAuthenticationRequired) && !errors.Is(err, gateway.ErrElicitationResolved) && !errors.Is(err, gateway.ErrElicitationInvalid) && !errors.Is(err, gateway.ErrConflict) {
			// Snapshot is read-only: no response was queued, so Slack can keep
			// every current value in place and offer a safe local retry.
			for block := range callback.View.State.Values {
				s.ackElicitationPayload(ctx, envelope, sdk.NewErrorsViewSubmissionResponse(map[string]string{block: "The form could not be checked. Your values are preserved; please try again."}))
				return
			}
		}
		if err == nil {
			err = gateway.ErrElicitationInvalid
		}
		s.ackElicitationPayload(ctx, envelope, sdk.NewUpdateViewSubmissionResponse(viewPointer(elicitationErrorView(err))))
		return
	}
	if data.State == "accepted" || data.State == "resolved" {
		s.ackElicitationPayload(ctx, envelope, nil)
		return
	}
	if len(data.Response) != 0 && (data.State == "staged" || data.State == "pending" || data.State == "sending" || data.State == "uncertain") {
		// An ACK can be retried after dispatch or completion. Closing this stale
		// submitted view avoids overwriting a terminal view with late processing UI.
		if ackErr := s.ackElicitationPayload(ctx, envelope, nil); ackErr == nil && data.State == "staged" {
			activateCtx, stop := context.WithTimeout(ctx, time.Second)
			defer stop()
			if s.interactions.ActivateElicitation(activateCtx, interaction) != nil {
				s.log.Warn("elicitation_activation_deferred")
			}
		}
		return
	}
	form, err := compileElicitationForm(data.Request.Schema)
	if err != nil || !elicitationCanForm(data.Request) {
		s.ackElicitationPayload(ctx, envelope, sdk.NewUpdateViewSubmissionResponse(viewPointer(elicitationFullFormView(data.URL))))
		return
	}
	// An opened modal can still use the dropdown layout after an upgrade.
	response, fieldErrors := form.decode(callback.View.State.Values, callback.View.CallbackID == elicitationCheckboxCallback)
	if len(fieldErrors) > 0 {
		s.ackElicitationPayload(ctx, envelope, sdk.NewErrorsViewSubmissionResponse(fieldErrors))
		return
	}
	if err = s.interactions.SubmitElicitation(acceptCtx, interaction, metadata.SchemaHash, response); err != nil {
		var storage *gateway.StorageError
		if errors.As(err, &storage) {
			if storage.Attempts == 0 || storage.CompletionObserved && storage.TransactionState == "rolled_back" {
				s.ackElicitationPayload(ctx, envelope, sdk.NewErrorsViewSubmissionResponse(map[string]string{form.fields[0].blockID(): "Your response could not be saved. Your values are preserved; please try again."}))
			} else {
				view := elicitationMessageView("Checking your response", "We could not confirm whether your response was saved. It may still be processed. Reopen the form from the Slack thread to check its current state.")
				s.ackElicitationPayload(ctx, envelope, sdk.NewUpdateViewSubmissionResponse(&view))
			}
			return
		}
		s.ackElicitationPayload(ctx, envelope, sdk.NewUpdateViewSubmissionResponse(viewPointer(elicitationErrorView(err))))
		return
	}
	if err = s.ackElicitationPayload(ctx, envelope, sdk.NewUpdateViewSubmissionResponse(viewPointer(elicitationProcessingView()))); err == nil {
		activateCtx, stop := context.WithTimeout(ctx, time.Second)
		defer stop()
		if s.interactions.ActivateElicitation(activateCtx, interaction) != nil {
			s.log.Warn("elicitation_activation_deferred")
		}
	}
}

func viewPointer(view sdk.ModalViewRequest) *sdk.ModalViewRequest { return &view }

func (s *Source) ackElicitationPayload(ctx context.Context, id string, payload any) error {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	err := s.session.AckCtx(ctx, id, payload)
	if err != nil {
		s.log.Warn("slack_ack_failed")
	}
	return err
}
