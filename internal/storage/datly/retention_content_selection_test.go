package datly_test

import (
	"database/sql"
	"fmt"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storage"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

// Fixture SQL sets up persisted states only. Every assertion goes through the
// native Store, generated retention reader, typed output and cursor conversion.
type contentSelectionFixture struct {
	db        *sql.DB
	retention gateway.RetentionStore
	a, b      storage.Integration
	cutoff    time.Time
	old       time.Time
}

func newContentSelectionFixture(t *testing.T, driver string) *contentSelectionFixture {
	t.Helper()
	root, db := sharedFixture(t, driver)
	a, b := testIdentity("content-selection", "A"), testIdentity("other-content-selection", "B")
	registerNativeIntegrations(t, root, &a, &b)
	now := time.Date(2026, 12, 3, 12, 0, 0, 123000000, time.UTC)
	return &contentSelectionFixture{db: db, retention: root.(gateway.RetentionStore), a: a, b: b,
		cutoff: now.Add(-7 * 24 * time.Hour), old: now.Add(-14 * 24 * time.Hour)}
}

func (f *contentSelectionFixture) job(t *testing.T, label string, identity storage.Integration, bindingState string) gateway.RetentionCandidate {
	t.Helper()
	channel, thread := "C", "content-"+label
	var bindingID int64
	var binding any
	if bindingState != "" {
		r, err := f.db.ExecContext(t.Context(), `INSERT INTO conversation_binding
(integration_id,slack_channel_id,slack_thread_root_message_id,backend_conversation_id,gateway_access_mode,backend_principal_id,gateway_binding_owner_id,gateway_binding_state,created_at,updated_at,last_activity_at)
VALUES (?,?,?,?, 'shared_channel','shared','shared',?,?,?,?)`, identity.ID, channel, thread, "backend-"+label, bindingState, f.old, f.old, f.old)
		storetest.Must(t, err)
		bindingID, err = r.LastInsertId()
		storetest.Must(t, err)
		binding = bindingID
	}
	r, err := f.db.ExecContext(t.Context(), `INSERT INTO gateway_job
(integration_id,conversation_binding_id,slack_channel_id,slack_thread_root_message_id,slack_event_id,slack_prompt_author_id,slack_prompt_message_id,prompt_has_attachments,gateway_request_id,prompt_text,gateway_execution_result_text,gateway_execution_state,gateway_execution_outcome,slack_progress_state,created_at,gateway_execution_updated_at,gateway_status_updated_at,gateway_execution_finished_at)
VALUES (?,?,?,?,?,'alice',?,0,?,'fixture prompt','fixture result','completed','completed','settled',?,?,?,?)`,
		identity.ID, binding, channel, thread, "event-"+label, "prompt-"+label, "request-"+label, f.old, f.old, f.old, f.old)
	storetest.Must(t, err)
	id, err := r.LastInsertId()
	storetest.Must(t, err)
	return gateway.RetentionCandidate{Kind: gateway.RetentionContent, IntegrationName: identity.Name, IntegrationID: identity.ID,
		BindingID: bindingID, JobID: id, At: f.old,
		Thread: gateway.PhysicalThreadKey{AppID: identity.AppID, WorkspaceID: identity.WorkspaceID, ChannelID: channel, RootTS: thread}}
}

func (f *contentSelectionFixture) publication(t *testing.T, label string, owner, latest, source int64, state string, revision, sent int64) {
	t.Helper()
	_, err := f.db.ExecContext(t.Context(), `INSERT INTO slack_agent_session_publication
(initial_integration_id,slack_channel_id,slack_thread_root_message_id,latest_status_job_id,status_source_job_id,slack_initiator_user_id,slack_publication_state,slack_publication_revision,slack_publication_sent_revision,created_at,updated_at)
VALUES (?,'C',?,?,?,'alice',?,?,?,?,?)`, owner, "publication-"+label, latest, source, state, revision, sent, f.old, f.old)
	storetest.Must(t, err)
}

func (f *contentSelectionFixture) outgoing(t *testing.T, job int64, index int, state string, updated time.Time) {
	t.Helper()
	_, err := f.db.ExecContext(t.Context(), `INSERT INTO slack_outgoing_message
(job_id,slack_message_index,slack_message_text,slack_delivery_state,created_at,updated_at)
VALUES (?,?,'fixture delivered part',?,?,?)`, job, index, state, f.old, updated)
	storetest.Must(t, err)
}

func (f *contentSelectionFixture) update(t *testing.T, statement string, args ...any) {
	t.Helper()
	result, err := f.db.ExecContext(t.Context(), statement, args...)
	storetest.Must(t, err)
	n, err := result.RowsAffected()
	storetest.Must(t, err)
	// MySQL reports zero changed rows for an update preserving the old value;
	// SQLite reports its matched row. Both are legitimate fixture operations.
	if n < 0 || n > 1 {
		t.Fatalf("fixture update affected %d rows, expected at most one", n)
	}
}

func (f *contentSelectionFixture) expect(t *testing.T, expected []gateway.RetentionCandidate, limit int) {
	t.Helper()
	sort.Slice(expected, func(i, j int) bool {
		if expected[i].At.Equal(expected[j].At) {
			return expected[i].JobID < expected[j].JobID
		}
		return expected[i].At.Before(expected[j].At)
	})
	scan := gateway.RetentionScan{Kind: gateway.RetentionContent, Name: f.a.Name, Cutoff: f.cutoff, Limit: limit}
	for start := 0; ; {
		page, err := f.retention.RetentionCandidates(t.Context(), scan)
		storetest.Must(t, err)
		end := min(start+limit, len(expected))
		want := expected[start:end]
		if len(page.Candidates) != len(want) {
			t.Fatalf("page at %+v: got %d candidates, expected %d; jobs=%+v", scan.After, len(page.Candidates), len(want), page.Candidates)
		}
		for i, candidate := range page.Candidates {
			candidate.At = candidate.At.UTC()
			if !reflect.DeepEqual(candidate, want[i]) {
				t.Fatalf("page candidate %d: got %+v, expected %+v", start+i, candidate, want[i])
			}
		}
		if page.More != (end < len(expected)) {
			t.Fatalf("page at %d: More=%v, expected %v", start, page.More, end < len(expected))
		}
		if len(want) == 0 {
			if page.Next != (gateway.RetentionCursor{}) {
				t.Fatalf("empty page advanced cursor: %+v", page.Next)
			}
			break
		}
		last := want[len(want)-1]
		if !page.Next.At.Equal(last.At) || page.Next.ID != last.JobID {
			t.Fatalf("wrong next cursor: %+v, last candidate %+v", page.Next, last)
		}
		if !scan.After.At.IsZero() && !page.Next.At.After(scan.After.At) && !(page.Next.At.Equal(scan.After.At) && page.Next.ID > scan.After.ID) {
			t.Fatalf("cursor did not advance: before=%+v after=%+v", scan.After, page.Next)
		}
		scan.After = page.Next
		start = end
		// Read once past the final nonempty page as well, including an exact
		// multiple of Limit: there must be neither duplicates nor a stale cursor.
	}
}

func TestRetentionContentPublicationSelection(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			f := newContentSelectionFixture(t, driver)
			var expected []gateway.RetentionCandidate
			add := func(label string, eligible bool) gateway.RetentionCandidate {
				j := f.job(t, label, f.a, "")
				if eligible {
					expected = append(expected, j)
				}
				return j
			}
			add("no-publication", true)
			peer := f.job(t, "foreign-peer", f.b, "")
			for _, tc := range []struct {
				name, pointer, state string
				revision, sent       int64
				eligible             bool
			}{
				{"latest-ready", "latest", "ready", 1, 0, false},
				{"source-ready", "source", "ready", 1, 0, false},
				{"same-sending", "same", "sending", 2, 1, false},
				{"settled-unsent-latest", "latest", "settled", 2, 1, false},
				{"settled-unsent-source", "source", "settled", 2, 1, false},
				{"settled-equal", "same", "settled", 2, 2, true},
				{"settled-sent-ahead", "same", "settled", 2, 3, true},
				{"skipped-unsent", "same", "skipped", 3, 0, true},
				{"failed-unsent", "same", "failed", 3, 0, true},
			} {
				j := add(tc.name, tc.eligible)
				latest, source := j.JobID, j.JobID
				if tc.pointer == "latest" {
					source = peer.JobID
				} else if tc.pointer == "source" {
					latest = peer.JobID
				}
				f.publication(t, tc.name, f.a.ID, latest, source, tc.state, tc.revision, tc.sent)
			}
			first, second := add("different-first", false), add("different-second", false)
			f.publication(t, "different-pointers", f.a.ID, first.JobID, second.JobID, "ready", 1, 0)
			repeated := add("repeated-nonblocking", true)
			f.publication(t, "repeated-same", f.a.ID, repeated.JobID, repeated.JobID, "settled", 3, 3)
			f.publication(t, "repeated-latest", f.a.ID, repeated.JobID, peer.JobID, "failed", 4, 0)
			f.publication(t, "repeated-source", f.a.ID, peer.JobID, repeated.JobID, "skipped", 4, 0)
			mixed := add("mixed-one-blocking", false)
			f.publication(t, "mixed-nonblocking", f.a.ID, mixed.JobID, mixed.JobID, "settled", 2, 2)
			f.publication(t, "mixed-blocking", f.a.ID, peer.JobID, mixed.JobID, "settled", 3, 2)
			// Original semantics examine all publications, including references
			// whose initial integration differs from the selected job's owner.
			foreignLatest, foreignSource := add("foreign-owner-latest", false), add("foreign-owner-source", false)
			f.publication(t, "foreign-owner-latest", f.b.ID, foreignLatest.JobID, peer.JobID, "ready", 1, 0)
			f.publication(t, "foreign-owner-source", f.b.ID, peer.JobID, foreignSource.JobID, "sending", 1, 0)
			f.expect(t, expected, 50)
		})
	}
}

func TestRetentionContentSelectionBoundaries(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			f := newContentSelectionFixture(t, driver)
			var expected []gateway.RetentionCandidate
			add := func(label string, eligible bool, binding string) gateway.RetentionCandidate {
				j := f.job(t, label, f.a, binding)
				if eligible {
					expected = append(expected, j)
				}
				return j
			}
			add("unbound", true, "")
			add("ready-binding", true, "ready")
			add("review-binding", false, "needs_review")
			for _, state := range []string{"pending", "processing", "querying", "needs_review", "rejected"} {
				j := add("execution-"+state, state == "rejected", "")
				f.update(t, "UPDATE gateway_job SET gateway_execution_state=? WHERE id=?", state, j.JobID)
			}
			for _, state := range []string{"ready", "sending", "delivery_unknown", "failed", "skipped"} {
				j := add("progress-"+state, state == "failed" || state == "skipped", "")
				f.update(t, "UPDATE gateway_job SET slack_progress_state=? WHERE id=?", state, j.JobID)
			}
			purged := add("already-purged", false, "")
			f.update(t, "UPDATE gateway_job SET content_purged_at=? WHERE id=?", f.old, purged.JobID)
			for _, tc := range []struct {
				name string
				at   any
			}{
				{"finished-at-cutoff", f.cutoff},
				{"finished-after-cutoff", f.cutoff.Add(time.Millisecond)},
				{"unfinished", nil},
			} {
				j := add(tc.name, false, "")
				f.update(t, "UPDATE gateway_job SET gateway_execution_finished_at=? WHERE id=?", tc.at, j.JobID)
			}
			before := f.job(t, "finished-before-cutoff", f.a, "")
			before.At = f.cutoff.Add(-time.Millisecond)
			f.update(t, "UPDATE gateway_job SET gateway_execution_finished_at=? WHERE id=?", before.At, before.JobID)
			expected = append(expected, before)
			// Legacy failed rows still need local finalization; only the new
			// abandoned/skipped states and confirmed deliveries permit purging.
			for _, state := range []string{"pending", "sending", "delivery_unknown", "delivered", "failed", "abandoned", "skipped"} {
				j := add("outgoing-"+state, state == "delivered" || state == "abandoned" || state == "skipped", "")
				f.outgoing(t, j.JobID, 0, state, f.old)
			}
			for _, tc := range []struct {
				name     string
				at       time.Time
				eligible bool
			}{
				{"outgoing-before-cutoff", f.cutoff.Add(-time.Millisecond), true},
				{"outgoing-at-cutoff", f.cutoff, false},
				{"outgoing-after-cutoff", f.cutoff.Add(time.Millisecond), false},
			} {
				j := add(tc.name, tc.eligible, "")
				f.outgoing(t, j.JobID, 0, "delivered", tc.at)
			}
			mixed := add("outgoing-one-blocking", false, "")
			f.outgoing(t, mixed.JobID, 0, "delivered", f.old)
			f.outgoing(t, mixed.JobID, 1, "pending", f.old)
			f.job(t, "other-integration", f.b, "ready")
			f.expect(t, expected, 50)
		})
	}
}

func TestRetentionContentSelectionPaging(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			f := newContentSelectionFixture(t, driver)
			var expected []gateway.RetentionCandidate
			for i := range 180 {
				label := fmt.Sprintf("page-%03d", i)
				j := f.job(t, label, f.a, "")
				// Insertion order intentionally differs from timestamp order;
				// large ties exercise the secondary id key across page boundaries.
				j.At = f.old.Add(time.Duration((i*7)%5) * time.Minute)
				f.update(t, "UPDATE gateway_job SET gateway_execution_finished_at=? WHERE id=?", j.At, j.JobID)
				if i%3 == 0 {
					f.publication(t, label, f.a.ID, j.JobID, j.JobID, "ready", 1, 0)
				} else {
					expected = append(expected, j)
				}
			}
			if len(expected) != 120 {
				t.Fatalf("paging fixture has %d eligible rows", len(expected))
			}
			f.expect(t, expected, 50)
			f.expect(t, expected, 40) // Exact multiple: final full page has More=false.
		})
	}
}
