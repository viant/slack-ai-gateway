package slack

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	sdk "github.com/slack-go/slack"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

const fileDownloadCanary = "file-download-private-canary"

func fileSource(t *testing.T, handler func(http.ResponseWriter, *http.Request, string)) *Source {
	t.Helper()
	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { handler(w, r, server.URL) }))
	t.Cleanup(server.Close)
	client := server.Client()
	client.Timeout = fileDownloadTimeout
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &Source{files: sdk.New("xoxb-"+fileDownloadCanary, sdk.OptionAPIURL(server.URL+"/"), sdk.OptionDebug(false), sdk.OptionHTTPClient(client))}
}

func TestNativeFileDownloadRefreshesURLAndMetadata(t *testing.T) {
	for _, privateOnly := range []bool{false, true} {
		t.Run(fmt.Sprint(privateOnly), func(t *testing.T) {
			var info, downloads atomic.Int32
			source := fileSource(t, func(w http.ResponseWriter, r *http.Request, base string) {
				if r.URL.Path == "/files.info" {
					n := info.Add(1)
					if err := r.ParseForm(); err != nil {
						t.Error(err)
					}
					if r.Form.Get("file") != "F1" || r.Form.Get("token") != "xoxb-"+fileDownloadCanary || r.Form.Get("count") != "1" || r.Form.Get("page") != "1" {
						t.Error("file lookup bypassed the native files.info contract")
					}
					file := map[string]any{"id": "F1", "name": "fresh cat.jpeg", "mimetype": "image/jpeg", "size": 3, "url_private": base + fmt.Sprintf("/fresh/%d", n)}
					if !privateOnly {
						file["url_private_download"] = file["url_private"]
						file["url_private"] = base + "/unused-private-url"
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "file": file})
					return
				}
				downloads.Add(1)
				if r.URL.Path != fmt.Sprintf("/fresh/%d", info.Load()) || r.Method != http.MethodGet || r.Header.Get("Authorization") != "Bearer xoxb-"+fileDownloadCanary {
					t.Error("download did not use the fresh private URL and native bearer header")
				}
				_, _ = w.Write([]byte{0, 1, 255})
			})
			for range 2 {
				content, err := source.DownloadFile(t.Context(), gateway.SlackFile{ID: "F1", Name: "old.txt", MIMEType: "text/plain"})
				if err != nil || content.Name != "fresh cat.jpeg" || content.MIMEType != "image/jpeg" || !bytes.Equal(content.Data, []byte{0, 1, 255}) {
					t.Fatalf("native file content or fresh metadata lost: name=%s mime=%s size=%d err=%v", content.Name, content.MIMEType, len(content.Data), err)
				}
			}
			if info.Load() != 2 || downloads.Load() != 2 {
				t.Fatalf("file URL cached or requests repeated: info=%d downloads=%d", info.Load(), downloads.Load())
			}
		})
	}
}

func TestNativeFileDownloadRejectsUnsupportedMetadataAndSanitizesFailures(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		change       func(map[string]any)
	}{
		{"external_flag", "attachment_unsupported", func(f map[string]any) { f["is_external"] = true }},
		{"external_mode", "attachment_unsupported", func(f map[string]any) { f["mode"] = "external" }},
		{"remote_type", "attachment_unsupported", func(f map[string]any) { f["filetype"] = "remote" }},
		{"too_large", "attachment_too_large", func(f map[string]any) { f["size"] = gateway.MaxAttachmentBytes + 1 }},
		{"negative_size", "attachment_download_failed", func(f map[string]any) { f["size"] = -1 }},
		{"wrong_id", "attachment_download_failed", func(f map[string]any) { f["id"] = "FOTHER" }},
		{"missing_url", "attachment_download_failed", func(f map[string]any) { delete(f, "url_private_download") }},
		{"unsafe_url", "attachment_download_failed", func(f map[string]any) { f["url_private_download"] = "http://files.slack.com/" + fileDownloadCanary }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			source := fileSource(t, func(w http.ResponseWriter, r *http.Request, base string) {
				calls++
				if r.URL.Path != "/files.info" {
					t.Error("unsupported metadata reached binary download")
				}
				file := map[string]any{"id": "F1", "name": "cat.jpeg", "size": 1, "url_private_download": base + "/" + fileDownloadCanary}
				tc.change(file)
				_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "file": file})
			})
			content, err := source.DownloadFile(t.Context(), gateway.SlackFile{ID: "F1"})
			assertFileDownloadError(t, err, tc.reason)
			if calls != 1 || len(content.Data) != 0 {
				t.Fatal("unsupported file was downloaded or returned partial bytes")
			}
		})
	}
	for _, code := range []string{"missing_scope", "file_not_found", "not_allowed", fileDownloadCanary, "invalid_auth", "not_authed", "token_revoked"} {
		t.Run(code, func(t *testing.T) {
			source := fileSource(t, func(w http.ResponseWriter, r *http.Request, _ string) {
				if r.URL.Path != "/files.info" {
					t.Error("failed metadata lookup reached binary download")
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": code, "response_metadata": map[string]any{"messages": []string{fileDownloadCanary}}})
			})
			_, err := source.DownloadFile(t.Context(), gateway.SlackFile{ID: "F1"})
			if code == "invalid_auth" || code == "not_authed" || code == "token_revoked" {
				if !errors.Is(err, gateway.ErrSlackAuth) {
					t.Fatalf("installation auth failure lost existing runtime policy: %v", err)
				}
			} else {
				assertFileDownloadError(t, err, "attachment_download_failed")
			}
			if strings.Contains(fmt.Sprintf("%#v", err), fileDownloadCanary) || strings.Contains(err.Error(), fileDownloadCanary) {
				t.Fatal("private SDK error data retained")
			}
		})
	}
}

func TestNativeFileDownloadDoesNotForwardTokenToExternalHostOrRedirect(t *testing.T) {
	var leaked atomic.Int32
	external := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		leaked.Add(1)
		t.Error("external host received a request")
	}))
	defer external.Close()
	for _, redirect := range []bool{false, true} {
		t.Run(fmt.Sprint(redirect), func(t *testing.T) {
			var downloads atomic.Int32
			source := fileSource(t, func(w http.ResponseWriter, r *http.Request, base string) {
				if r.URL.Path == "/files.info" {
					u := external.URL + "/" + fileDownloadCanary
					if redirect {
						u = base + "/redirect"
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "file": map[string]any{"id": "F1", "name": "cat.jpeg", "url_private_download": u}})
					return
				}
				downloads.Add(1)
				http.Redirect(w, r, external.URL+"/"+fileDownloadCanary, http.StatusFound)
			})
			_, err := source.DownloadFile(t.Context(), gateway.SlackFile{ID: "F1"})
			assertFileDownloadError(t, err, "attachment_download_failed")
			if leaked.Load() != 0 || (redirect && downloads.Load() != 1) || (!redirect && downloads.Load() != 0) {
				t.Fatal("native token URL guard or no-redirect policy was bypassed")
			}
		})
	}
}

func TestNativeFileDownloadEnforcesActualByteLimit(t *testing.T) {
	source := fileSource(t, func(w http.ResponseWriter, r *http.Request, base string) {
		if r.URL.Path == "/files.info" {
			// Deliberately understate metadata: actual streamed bytes own the limit.
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "file": map[string]any{"id": "F1", "name": "large.bin", "size": 1, "url_private_download": base + "/bytes"}})
			return
		}
		_, _ = io.CopyN(w, zeroFileReader{}, gateway.MaxAttachmentBytes+4096)
	})
	content, err := source.DownloadFile(t.Context(), gateway.SlackFile{ID: "F1"})
	assertFileDownloadError(t, err, "attachment_too_large")
	if len(content.Data) != 0 {
		t.Fatal("oversized download exposed partial content")
	}
}

type zeroFileReader struct{}

func (zeroFileReader) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

func TestFileDownloadMissingIDAndClient(t *testing.T) {
	source := &Source{}
	_, err := source.DownloadFile(t.Context(), gateway.SlackFile{})
	assertFileDownloadError(t, err, "attachment_metadata_missing")
	_, err = source.DownloadFile(t.Context(), gateway.SlackFile{ID: "F1"})
	assertFileDownloadError(t, err, "attachment_download_failed")
}

func assertFileDownloadError(t *testing.T, err error, reason string) {
	t.Helper()
	var failure *gateway.AttachmentError
	if !errors.As(err, &failure) || failure.Reason != reason {
		t.Fatalf("unexpected file download error: %v; want %s", err, reason)
	}
	for _, diagnostic := range []string{err.Error(), fmt.Sprintf("%#v", err)} {
		if strings.Contains(diagnostic, fileDownloadCanary) || strings.Contains(diagnostic, "xoxb-") || strings.Contains(diagnostic, "https://") {
			t.Fatal("private token, URL, body or raw error retained")
		}
	}
}
