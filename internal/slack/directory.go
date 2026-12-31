package slack

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
)

// The SDK exposes optional security flags as bool, losing absent/null versus
// false. This narrow read-only projection preserves presence. Posting and
// Socket Mode continue to use the pinned slack-go SDK.
type Directory struct {
	client                    *http.Client
	baseURL, token, workspace string
	mu                        sync.Mutex
	methods                   map[string]*directoryMethod
	recoveryEnabled, running  bool
	epoch                     uint64
	changes                   chan struct{}
}

const (
	channelMethod = "conversations.info"
	userMethod    = "users.info"
)

func NewDirectory(token, workspace string) *Directory {
	return &Directory{
		client:  &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
		baseURL: "https://slack.com/api/", token: token, workspace: workspace,
		methods: map[string]*directoryMethod{
			channelMethod: {wake: make(chan struct{}, 1)},
			userMethod:    {wake: make(chan struct{}, 1)},
		},
		changes: make(chan struct{}, 1),
	}
}

func (d *Directory) Channel(ctx context.Context, workspace, id string, _ bool) (gateway.ChannelInfo, error) {
	if workspace != d.workspace || workspace == "" || id == "" {
		return gateway.ChannelInfo{}, gateway.ErrDenied
	}
	return directoryLookup(ctx, d, channelMethod, id, d.fetchChannel)
}

func (d *Directory) fetchChannel(ctx context.Context, id string) (gateway.ChannelInfo, error) {
	workspace := d.workspace
	var response struct {
		OK      *bool  `json:"ok"`
		Error   string `json:"error"`
		Channel struct {
			ID              string `json:"id"`
			Team            string `json:"context_team_id"`
			User            string `json:"user"`
			Private         *bool  `json:"is_private"`
			Member          *bool  `json:"is_member"`
			Archived        *bool  `json:"is_archived"`
			External        *bool  `json:"is_ext_shared"`
			PendingExternal *bool  `json:"is_pending_ext_shared"`
			IM              *bool  `json:"is_im"`
			MPIM            *bool  `json:"is_mpim"`
		} `json:"channel"`
	}
	if err := d.read(ctx, channelMethod, "channel", id, &response); err != nil {
		return gateway.ChannelInfo{}, err
	}
	if err := metadataResponseError(channelMethod, response.OK, response.Error); err != nil {
		return gateway.ChannelInfo{}, err
	}
	c := response.Channel
	if c.ID == "" {
		return gateway.ChannelInfo{}, incompleteMetadata("conversations.info")
	}
	if c.ID != id || (c.Team != "" && c.Team != workspace) {
		return gateway.ChannelInfo{}, gateway.ErrDenied
	}
	if c.IM != nil && *c.IM {
		if c.User == "" {
			return gateway.ChannelInfo{}, incompleteMetadata("conversations.info")
		}
		if (c.MPIM != nil && *c.MPIM) || (c.External != nil && *c.External) || (c.PendingExternal != nil && *c.PendingExternal) {
			return gateway.ChannelInfo{}, gateway.ErrDenied
		}
		return gateway.ChannelInfo{WorkspaceID: workspace, ID: id, IM: true, PeerID: c.User}, nil
	}
	if c.Private == nil || c.Member == nil || c.Archived == nil || c.External == nil || c.PendingExternal == nil || c.IM == nil || c.MPIM == nil {
		return gateway.ChannelInfo{}, incompleteMetadata("conversations.info")
	}
	return gateway.ChannelInfo{WorkspaceID: workspace, ID: id, Private: *c.Private, Member: *c.Member, Archived: *c.Archived,
		ExternalShared: *c.External, PendingExternalShared: *c.PendingExternal, IM: *c.IM, MPIM: *c.MPIM}, nil
}

func (d *Directory) User(ctx context.Context, workspace, id string) (gateway.UserInfo, error) {
	if workspace != d.workspace || workspace == "" || id == "" {
		return gateway.UserInfo{}, gateway.ErrDenied
	}
	return directoryLookup(ctx, d, userMethod, id, d.fetchUser)
}

func (d *Directory) fetchUser(ctx context.Context, id string) (gateway.UserInfo, error) {
	workspace := d.workspace
	var response struct {
		OK    *bool  `json:"ok"`
		Error string `json:"error"`
		User  struct {
			ID         string          `json:"id"`
			Team       string          `json:"team_id"`
			RealName   json.RawMessage `json:"real_name"`
			Profile    json.RawMessage `json:"profile"`
			Deleted    *bool           `json:"deleted"`
			Bot        *bool           `json:"is_bot"`
			Guest      *bool           `json:"is_restricted"`
			Single     *bool           `json:"is_ultra_restricted"`
			External   *bool           `json:"is_external"`
			Stranger   *bool           `json:"is_stranger"`
			Enterprise struct {
				Teams []string `json:"teams"`
			} `json:"enterprise_user"`
		} `json:"user"`
	}
	if err := d.read(ctx, userMethod, "user", id, &response); err != nil {
		return gateway.UserInfo{}, err
	}
	if err := metadataResponseError(userMethod, response.OK, response.Error); err != nil {
		return gateway.UserInfo{}, err
	}
	u := response.User
	if u.ID == "" || (u.Team == "" && len(u.Enterprise.Teams) == 0) {
		return gateway.UserInfo{}, incompleteMetadata("users.info")
	}
	if u.ID != id || (u.Team != workspace && !slices.Contains(u.Enterprise.Teams, workspace)) ||
		(u.External != nil && *u.External) || (u.Stranger != nil && *u.Stranger) {
		return gateway.UserInfo{}, gateway.ErrDenied
	}
	if u.Deleted == nil || u.Bot == nil || u.Guest == nil || u.Single == nil {
		return gateway.UserInfo{}, incompleteMetadata("users.info")
	}
	// Names are optional display metadata. A missing or malformed cosmetic
	// field must not change the admission result of the security projection.
	var profile struct {
		DisplayName json.RawMessage `json:"display_name"`
		RealName    json.RawMessage `json:"real_name"`
	}
	_ = json.Unmarshal(u.Profile, &profile)
	var displayName string
	for _, raw := range []json.RawMessage{profile.DisplayName, profile.RealName, u.RealName} {
		var name string
		if json.Unmarshal(raw, &name) == nil && strings.TrimSpace(name) != "" {
			displayName = strings.TrimSpace(name)
			break
		}
	}
	return gateway.UserInfo{WorkspaceID: workspace, ID: id, DisplayName: displayName, Deleted: *u.Deleted, Bot: *u.Bot, Guest: *u.Guest, SingleChannelGuest: *u.Single}, nil
}

func (d *Directory) read(ctx context.Context, method, key, id string, result any) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	endpoint := d.baseURL + method + "?" + url.Values{key: {id}}.Encode()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		failure := operationFailure(err, "bot", "metadata", gateway.ErrMetadataUnavailable)
		failure.Operation = method
		return failure
	}
	request.Header.Set("Authorization", "Bearer "+d.token)
	response, err := d.client.Do(request)
	if err != nil {
		failure := operationFailure(err, "bot", "metadata", gateway.ErrMetadataUnavailable)
		failure.Operation = method
		return failure
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusUnauthorized || response.StatusCode == http.StatusForbidden {
		return metadataFailure(method, gateway.ErrSlackAuth, "http_error", "", response.StatusCode)
	}
	if response.StatusCode != http.StatusOK {
		failure := metadataFailure(method, gateway.ErrMetadataUnavailable, "http_error", "", response.StatusCode)
		if gateway.IsTransientSlack(failure) {
			failure.RetryAfter = d.deferMethod(method, response.Header.Get("Retry-After"))
		}
		return failure
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, (1<<20)+1))
	if err != nil || len(data) > 1<<20 || json.Unmarshal(data, result) != nil {
		return metadataFailure(method, gateway.ErrMetadataUnavailable, "invalid_json", "", response.StatusCode)
	}
	return nil
}

func (d *Directory) deferMethod(method, header string) time.Duration {
	header = strings.TrimSpace(header)
	if header == "" {
		return 0
	}
	now := time.Now()
	var until time.Time
	if seconds, err := strconv.ParseUint(header, 10, 31); err == nil {
		until = now.Add(time.Duration(seconds) * time.Second)
	} else {
		until, _ = http.ParseTime(header)
	}
	if !until.After(now) {
		return 0
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	state := d.methods[method]
	if until.After(state.retryAt) {
		state.retryAt = until
	}
	return state.retryAt.Sub(now)
}

// An incomplete response cannot authorize this user or channel. Keep the
// operation identifiable so another lookup can retry without stale data.
func incompleteMetadata(method string) *gateway.SlackFailure {
	return metadataFailure(method, gateway.ErrMetadataUnavailable, "incomplete_metadata", "", http.StatusOK)
}

func metadataFailure(method string, cause error, category, code string, status int) *gateway.SlackFailure {
	diagnostic := gateway.NewSlackFailure("bot", "metadata", cause)
	diagnostic.Category, diagnostic.Code, diagnostic.HTTPStatus = category, safeSlackErrorCode(code), status
	diagnostic.Operation = method
	switch category {
	case "slack_api_error":
		diagnostic.Stage, diagnostic.ErrorOrigin = "response", "slack_api"
	case "http_error":
		diagnostic.Stage, diagnostic.ErrorOrigin = "response", "transport"
	case "invalid_json":
		diagnostic.Stage, diagnostic.ErrorOrigin = "decode", "transport"
	case "incomplete_metadata":
		diagnostic.Stage, diagnostic.ErrorOrigin = "decode", "slack_api"
	}
	return diagnostic
}

func metadataResponseError(method string, ok *bool, code string) error {
	if ok != nil && *ok {
		return nil
	}
	switch strings.TrimSpace(code) {
	case "":
		return incompleteMetadata(method)
	case "invalid_auth", "not_authed", "token_revoked", "account_inactive", "token_expired":
		return metadataFailure(method, gateway.ErrSlackAuth, "slack_api_error", code, http.StatusOK)
	case "channel_not_found", "not_in_channel", "user_not_found", "is_archived":
		return metadataFailure(method, gateway.ErrDenied, "slack_api_error", code, http.StatusOK)
	default:
		return metadataFailure(method, gateway.ErrMetadataUnavailable, "slack_api_error", code, http.StatusOK)
	}
}
