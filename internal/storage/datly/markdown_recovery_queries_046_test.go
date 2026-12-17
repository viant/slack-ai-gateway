package datly_test

import (
	"database/sql"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

type markdownRecovery046Summary struct {
	RootID                                              int64
	MaximumDepth, SplitEvents, Leaves, Delivered, Plain int
	Result                                              string
}

type markdownRecovery046Attempt struct {
	RootID, OutgoingID                           int64
	ParentID                                     sql.NullInt64
	Depth, Part                                  int
	Format, State                                string
	Attempt                                      sql.NullInt64
	Outcome, Code, Category, Decision, RequestID sql.NullString
	Details                                      sql.NullString
}

// Execute the shipped operator SQL, rather than a test copy of its recursive
// logic. Only the documented job-ID literal is substituted.
func markdownRecovery046Queries(t *testing.T, f *delivery040Fixture) ([]markdownRecovery046Summary, []markdownRecovery046Attempt) {
	t.Helper()
	source, err := os.ReadFile("../../../script/diagnostics/markdown_recovery.sql")
	storetest.Must(t, err)
	var queries []string
	for _, statement := range strings.Split(string(source), ";") {
		if strings.TrimSpace(statement) != "" {
			queries = append(queries, strings.ReplaceAll(statement, "12345", fmt.Sprint(f.job.ID)))
		}
	}
	if len(queries) != 2 {
		t.Fatalf("expected two documented recovery queries, got %d", len(queries))
	}
	rows, err := f.db.QueryContext(t.Context(), queries[0])
	storetest.Must(t, err)
	var summary []markdownRecovery046Summary
	for rows.Next() {
		var row markdownRecovery046Summary
		storetest.Must(t, rows.Scan(&row.RootID, &row.MaximumDepth, &row.SplitEvents, &row.Leaves, &row.Delivered, &row.Plain, &row.Result))
		summary = append(summary, row)
	}
	storetest.Must(t, rows.Err())
	storetest.Must(t, rows.Close())
	rows, err = f.db.QueryContext(t.Context(), queries[1])
	storetest.Must(t, err)
	var attempts []markdownRecovery046Attempt
	for rows.Next() {
		var row markdownRecovery046Attempt
		storetest.Must(t, rows.Scan(&row.RootID, &row.OutgoingID, &row.ParentID, &row.Depth, &row.Part, &row.Format, &row.State,
			&row.Attempt, &row.Outcome, &row.Code, &row.Category, &row.Decision, &row.RequestID, &row.Details))
		attempts = append(attempts, row)
	}
	storetest.Must(t, rows.Err())
	storetest.Must(t, rows.Close())
	return summary, attempts
}

func assertMarkdownRecovery046Summary(t *testing.T, f *delivery040Fixture, want markdownRecovery046Summary) []markdownRecovery046Attempt {
	t.Helper()
	summary, attempts := markdownRecovery046Queries(t, f)
	if !reflect.DeepEqual(summary, []markdownRecovery046Summary{want}) {
		t.Fatalf("incorrect recovery summary: got %+v want %+v", summary, want)
	}
	// Compare the public operator projection with the actual recursive-query
	// rows, including SQL NULL roots and nonzero parent/depth on children.
	snapshot, err := f.root.Status(t.Context(), 1000)
	storetest.Must(t, err)
	nodes := make(map[int64]markdownRecovery046Attempt)
	for _, row := range attempts {
		nodes[row.OutgoingID] = row
	}
	seen := 0
	for _, metadata := range snapshot.SlackOutgoingMessages {
		if row, ok := nodes[metadata.ID]; ok {
			seen++
			if metadata.JobID != f.job.ID || metadata.MarkdownSplitDepth != row.Depth ||
				(metadata.ParentOutgoingMessageID != nil) != row.ParentID.Valid ||
				(row.ParentID.Valid && *metadata.ParentOutgoingMessageID != row.ParentID.Int64) {
				t.Fatalf("public status lost nullable ancestry/depth for node %d: %+v", row.OutgoingID, metadata)
			}
		}
	}
	if seen != len(nodes) {
		t.Fatal("public status omitted recovery-tree nodes")
	}
	return attempts
}

func finishMarkdownRecovery046(t *testing.T, f *delivery040Fixture, row *gateway.SlackOutgoingMessage) {
	t.Helper()
	ack := delivery040Result(gateway.DeliveryOutcomeDelivered)
	ack.SlackTS = fmt.Sprintf("460.%06d", row.ID)
	storetest.Must(t, f.store.FinishDelivery(t.Context(), *row, ack))
}

func TestMarkdownRecovery046OperatorQueriesOnNativeTrees(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			// Both branches split. Three global split events produce a deepest
			// branch of two, which a linear-chain fixture cannot distinguish.
			body := "One complete paragraph.\n\nTwo complete paragraphs.\n\nThree complete paragraphs.\n\nFour complete paragraphs.\n\nFive complete paragraphs.\n\nSix complete paragraphs.\n\nSeven complete paragraphs.\n\nEight complete paragraphs."
			f := delivery040New(t, driver, gateway.ReplyPart{Text: body, Format: gateway.ReplyMarkdown})
			if summary, attempts := markdownRecovery046Queries(t, f); len(summary) != 0 || len(attempts) != 0 {
				t.Fatal("ordinary parts without a committed recovery decision appeared in recovery history")
			}
			root := delivery040Claim(t, f.store)
			unknown := delivery040Result(gateway.DeliveryOutcomeUnknown)
			unknown.Code, unknown.Category, unknown.HTTPStatus = "http_503", "slack_http_error", 503
			unknown.Stage, unknown.ErrorOrigin, unknown.SlackRequestID = "send_message", "http_status", "query046-first-http-attempt"
			storetest.Must(t, f.store.FinishDelivery(t.Context(), *root, unknown))
			delivery040Due(t, f.db, root.ID)
			retried := delivery040Claim(t, f.store)
			if retried.ID != root.ID || retried.Attempts != 2 || retried.MarkdownSplitDepth != 0 {
				t.Fatal("an HTTP retry changed the original recovery node or depth")
			}
			rejection := split046Result(t, retried, 2)
			rejection.HTTPStatus, rejection.SlackRequestID = 200, "query046-root-split"
			storetest.Must(t, f.store.FinishDelivery(t.Context(), *retried, rejection))
			storetest.Must(t, f.store.FinishDelivery(t.Context(), *retried, rejection))
			pending := assertMarkdownRecovery046Summary(t, f, markdownRecovery046Summary{RootID: root.ID, MaximumDepth: 1, SplitEvents: 1, Leaves: 2, Result: "incomplete"})
			if len(pending) != 4 {
				t.Fatalf("two root attempts and two unclaimed children must produce four detail rows, got %d", len(pending))
			}
			var rootAttempts, pendingChildren int
			for _, row := range pending {
				if row.RootID != root.ID {
					t.Fatal("detail row escaped its original recovery root")
				}
				if row.OutgoingID == root.ID {
					rootAttempts++
					if row.ParentID.Valid || row.Depth != 0 || row.State != "skipped" || !row.Attempt.Valid {
						t.Fatalf("root attempt has incorrect ancestry/state: %+v", row)
					}
					if row.Attempt.Int64 == 1 && (row.Outcome.String != "unknown" || row.Code.String != "http_503" || row.RequestID.String != unknown.SlackRequestID) {
						t.Fatalf("first HTTP attempt was lost: %+v", row)
					}
					if row.Attempt.Int64 == 2 && (row.Decision.String != "markdown_split" || row.Code.String != rejection.Code || row.RequestID.String != rejection.SlackRequestID || !row.Details.Valid) {
						t.Fatalf("split receipt diagnostics were lost: %+v", row)
					}
				} else {
					pendingChildren++
					if !row.ParentID.Valid || row.ParentID.Int64 != root.ID || row.Depth != 1 || row.State != "pending" || row.Attempt.Valid {
						t.Fatalf("an unclaimed child must remain visible with no fabricated attempt: %+v", row)
					}
				}
			}
			if rootAttempts != 2 || pendingChildren != 2 {
				t.Fatal("repeated receipts or HTTP attempts duplicated recovery nodes")
			}
			for range 2 {
				branch := delivery040Claim(t, f.store)
				if branch.ParentOutgoingMessageID != root.ID || branch.MarkdownSplitDepth != 1 {
					t.Fatal("original branch order was lost")
				}
				storetest.Must(t, f.store.FinishDelivery(t.Context(), *branch, split046Result(t, branch, 2)))
				for range 2 {
					leaf := delivery040Claim(t, f.store)
					if leaf.ParentOutgoingMessageID != branch.ID || leaf.MarkdownSplitDepth != 2 {
						t.Fatal("second-level leaf has incorrect native ancestry")
					}
					finishMarkdownRecovery046(t, f, leaf)
				}
			}
			complete := markdownRecovery046Summary{RootID: root.ID, MaximumDepth: 2, SplitEvents: 3, Leaves: 4, Delivered: 4, Result: "recovered_in_markdown"}
			attempts := assertMarkdownRecovery046Summary(t, f, complete)
			nodes := make(map[int64]bool)
			for _, row := range attempts {
				nodes[row.OutgoingID] = true
			}
			if len(attempts) != 8 || len(nodes) != 7 {
				t.Fatalf("attempt detail rows must not be counted as tree nodes: attempts=%d nodes=%d", len(attempts), len(nodes))
			}
			t.Run("content_retention", func(t *testing.T) {
				// Age/status updates only prepare the fixture; candidate discovery
				// and the content purge use the unchanged native retention path.
				old := time.Now().UTC().Add(-90 * 24 * time.Hour).Truncate(time.Millisecond)
				_, err := f.db.Exec("UPDATE gateway_job SET gateway_execution_finished_at=?,slack_progress_state='settled',slack_progress_phase='completed' WHERE id=?", old, f.job.ID)
				storetest.Must(t, err)
				_, err = f.db.Exec("UPDATE slack_outgoing_message SET updated_at=? WHERE job_id=?", old, f.job.ID)
				storetest.Must(t, err)
				retention := f.root.Scope(0).(gateway.RetentionStore)
				page, err := retention.RetentionCandidates(t.Context(), gateway.RetentionScan{Kind: gateway.RetentionContent, Name: "default", Cutoff: time.Now().Add(-7 * 24 * time.Hour), Limit: 10})
				storetest.Must(t, err)
				if len(page.Candidates) != 1 || page.Candidates[0].JobID != f.job.ID {
					t.Fatalf("missing completed recovery content candidate: %+v", page)
				}
				done := false
				for range 20 {
					result, err := retention.RetentionStep(t.Context(), page.Candidates[0], 3, time.Now())
					storetest.Must(t, err)
					if result.Rows > 3 {
						t.Fatal("content purge exceeded its existing physical row budget")
					}
					if result.Done {
						done = true
						break
					}
				}
				if !done {
					t.Fatal("content purge failed to complete")
				}
				var remaining int
				storetest.Must(t, f.db.QueryRow(`SELECT
 (SELECT COUNT(*) FROM slack_outgoing_message WHERE job_id=? AND slack_message_text IS NOT NULL)+
 (SELECT COUNT(*) FROM slack_delivery_attempt a JOIN slack_outgoing_message m ON m.id=a.outgoing_message_id WHERE m.job_id=? AND a.details IS NOT NULL)+
 (SELECT COUNT(*) FROM gateway_job WHERE id=? AND (prompt_text IS NOT NULL OR gateway_execution_result_text IS NOT NULL OR content_purged_at IS NULL))`, f.job.ID, f.job.ID, f.job.ID).Scan(&remaining))
				if remaining != 0 {
					t.Fatal("content purge retained source text or diagnostic descriptions")
				}
				after := assertMarkdownRecovery046Summary(t, f, complete)
				for i := range attempts {
					attempts[i].Details = sql.NullString{}
				}
				if !reflect.DeepEqual(after, attempts) {
					t.Fatal("content retention changed ancestry, depths, decisions or technical attempt facts")
				}
			})
		})
	}
}

func TestMarkdownRecovery046OperatorQueriesIdentifyPlainFallback(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			f := delivery040New(t, driver, gateway.ReplyPart{Text: "First complete paragraph.\n\nSecond complete paragraph.\n\nThird complete paragraph.\n\nFourth complete paragraph.", Format: gateway.ReplyMarkdown})
			root := delivery040Claim(t, f.store)
			storetest.Must(t, f.store.FinishDelivery(t.Context(), *root, split046Result(t, root, 1)))
			finishMarkdownRecovery046(t, f, delivery040Claim(t, f.store))
			right := delivery040Claim(t, f.store)
			fallback := split046Result(t, right, 1)
			storetest.Must(t, f.store.FinishDelivery(t.Context(), *right, fallback))
			storetest.Must(t, f.store.FinishDelivery(t.Context(), *right, fallback))
			assertMarkdownRecovery046Summary(t, f, markdownRecovery046Summary{RootID: root.ID, MaximumDepth: 1, SplitEvents: 1, Leaves: 2, Delivered: 1, Plain: 1, Result: "incomplete"})
			plain := delivery040Claim(t, f.store)
			if plain.Format != gateway.ReplyPlain || plain.MarkdownSplitDepth != 1 || plain.ParentOutgoingMessageID != right.ID {
				t.Fatal("native text fallback lost its branch/depth")
			}
			finishMarkdownRecovery046(t, f, plain)
			attempts := assertMarkdownRecovery046Summary(t, f, markdownRecovery046Summary{RootID: root.ID, MaximumDepth: 1, SplitEvents: 1, Leaves: 2, Delivered: 2, Plain: 1, Result: "recovered_with_plain_text"})
			if len(attempts) != 4 {
				t.Fatal("text fallback receipt was duplicated or a branch was omitted")
			}
			var fallbackDecisions int
			for _, row := range attempts {
				if row.Decision.String == "plain_fallback" {
					fallbackDecisions++
					if row.OutgoingID != right.ID || row.ParentID.Int64 != root.ID {
						t.Fatal("text recovery decision is attached to the wrong source node")
					}
				}
			}
			if fallbackDecisions != 1 {
				t.Fatal("query lost or duplicated the committed plain-text recovery event")
			}
		})
	}
}

func TestMarkdownRecovery046OperatorQueriesDoNotGuessLegacyLineage(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			f := delivery040New(t, driver, gateway.ReplyPart{Text: "Historical response content.", Format: gateway.ReplyMarkdown})
			root := delivery040Claim(t, f.store)
			storetest.Must(t, f.store.FinishDelivery(t.Context(), *root, fallback044Result(root, "invalid_blocks")))
			finishMarkdownRecovery046(t, f, delivery040Claim(t, f.store))
			assertMarkdownRecovery046Summary(t, f, markdownRecovery046Summary{RootID: root.ID, Leaves: 1, Delivered: 1, Plain: 1, Result: "recovered_with_plain_text"})

			// Pre-046 rows gain NULL parent / depth zero during migration. This
			// fixture deliberately removes only that newly recorded ancestry;
			// publication and attempt history remain real native transactions.
			_, err := f.db.Exec("UPDATE slack_outgoing_message SET parent_outgoing_message_id=NULL,markdown_split_depth=0 WHERE parent_outgoing_message_id=?", root.ID)
			storetest.Must(t, err)
			attempts := assertMarkdownRecovery046Summary(t, f, markdownRecovery046Summary{RootID: root.ID, Leaves: 1, Result: "lineage_unavailable"})
			if len(attempts) != 1 || attempts[0].OutgoingID != root.ID || attempts[0].Decision.String != "plain_fallback" || attempts[0].State != "skipped" {
				t.Fatal("legacy diagnostics guessed an unrecorded relationship")
			}
			var delivered int
			storetest.Must(t, f.db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE job_id=? AND slack_delivery_state='delivered'", f.job.ID).Scan(&delivered))
			if delivered != 1 {
				t.Fatal("legacy fixture lost the already delivered fallback child")
			}
		})
	}
}
