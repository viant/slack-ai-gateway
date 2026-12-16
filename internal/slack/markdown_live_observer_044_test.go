package slack

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	sdk "github.com/slack-go/slack"
)

type liveTransport044 func(*http.Request) (*http.Response, error)

func (f liveTransport044) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type liveTrackedBody044 struct {
	io.Reader
	closed *bool
}

func (b liveTrackedBody044) Close() error { *b.closed = true; return nil }

func TestLiveObserver044RetainsExactResponseAndSelectedNativeRequestOnly(t *testing.T) {
	const response = `{"ok":true,"channel":"D0CH29AFE6P","ts":"440.1","message":{"thread_ts":"440.0","future_message_field":"retained","blocks":[{"type":"rich_text","elements":[],"future_block_field":true}]},"future_top_level_field":17}`
	closed := false
	transportCalls := 0
	recorder := &liveRecorder044{dir: t.TempDir(), base: &http.Client{Transport: liveTransport044(func(r *http.Request) (*http.Response, error) {
		transportCalls++
		return &http.Response{StatusCode: 200, Header: http.Header{"X-Slack-Req-Id": []string{"native-request044"}}, Body: liveTrackedBody044{Reader: strings.NewReader(response), closed: &closed}, Request: r}, nil
	})}}
	api := sdk.New("xoxb-test-only-do-not-retain044", sdk.OptionHTTPClient(recorder))
	channel, ts, err := api.PostMessageContext(context.Background(), liveDM044, sdk.MsgOptionText("visible &amp; text", false), sdk.MsgOptionTS("440.0"), sdk.MsgOptionDisableMarkdown(), sdk.MsgOptionParse(false))
	if err != nil || channel != liveDM044 || ts != "440.1" || !closed || transportCalls != 1 {
		t.Fatalf("observer altered native SDK receipt/body lifecycle: channel=%s ts=%s error_type=%T closed=%v calls=%d", channel, ts, err, closed, transportCalls)
	}
	calls := recorder.snapshot()
	if len(calls) != 1 || string(calls[0].body) != response || calls[0].SlackRequestID != "native-request044" || !calls[0].TextPresent || calls[0].Text != "visible &amp; text" || calls[0].Thread != "440.0" {
		t.Fatal("observer lost exact raw response or selected request facts")
	}
	b, err := os.ReadFile(filepath.Join(recorder.dir, calls[0].Response))
	if err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256(b)
	if string(b) != response || calls[0].SHA256 != hex.EncodeToString(hash[:]) || calls[0].Truncated || calls[0].ReadError != "" {
		t.Fatal("observer response artifact is not complete and exact")
	}
	manifest, err := os.ReadFile(filepath.Join(recorder.dir, "calls.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !json.Valid(manifest) || strings.Contains(string(manifest), "xoxb-") || strings.Contains(string(manifest), "Authorization") || strings.Contains(string(manifest), "token") {
		t.Fatal("observer persisted request credentials or invalid manifest")
	}
}

func TestLiveObserver044RefusesWrongTargetAndPublicationOverflowBeforeTransport(t *testing.T) {
	for _, test := range []struct {
		name, channel string
		count         int
	}{{"wrong_destination", "C_NOT_APPROVED", 0}, {"bounded_publications", liveDM044, 64}} {
		t.Run(test.name, func(t *testing.T) {
			network := 0
			recorder := &liveRecorder044{dir: t.TempDir(), calls: make([]liveCall044, test.count), base: &http.Client{Transport: liveTransport044(func(*http.Request) (*http.Response, error) {
				network++
				t.Error("refused request reached transport")
				return nil, nil
			})}}
			_, _, err := sdk.New("offline044", sdk.OptionHTTPClient(recorder)).PostMessageContext(context.Background(), test.channel, sdk.MsgOptionText("not published", false))
			if err == nil || network != 0 || len(recorder.snapshot()) != test.count {
				t.Fatal("observer did not enforce the explicit live boundary")
			}
		})
	}
}

func TestLiveObserver044ClosesOriginalResponseWhenArtifactCannotBeSaved(t *testing.T) {
	closed := false
	recorder := &liveRecorder044{dir: filepath.Join(t.TempDir(), "missing"), base: &http.Client{Transport: liveTransport044(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: liveTrackedBody044{Reader: strings.NewReader(`{"ok":true,"channel":"D0CH29AFE6P","ts":"440.1"}`), closed: &closed}, Request: r}, nil
	})}}
	_, _, err := sdk.New("offline044", sdk.OptionHTTPClient(recorder)).PostMessageContext(context.Background(), liveDM044, sdk.MsgOptionText("synthetic", false))
	if err == nil || !closed {
		t.Fatal("failed observer artifact write leaked the original HTTP body")
	}
}
