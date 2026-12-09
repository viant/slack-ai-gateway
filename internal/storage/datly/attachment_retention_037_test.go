package datly_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestAttachment037RetentionContentAndTechnical(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		for _, kind := range []gateway.RetentionKind{gateway.RetentionContent, gateway.RetentionTechnical} {
			t.Run(driver+"/"+string(kind), func(t *testing.T) {
				f := newRetentionFixture(t, driver)
				ctx := context.Background()
				var jobID int64
				if kind == gateway.RetentionContent {
					_, jobID, _ = f.turn(t, "files-content", "content-thread", false)
				} else {
					account031Enqueue(t, f.store, "files-technical", "technical-thread", "alice", gateway.JobAccountStatus)
					j := account031Claim(t, f.store, gateway.JobAccountStatus)
					jobID = j.ID
					storetest.Must(t, f.store.(gateway.AccountStore).FinishAccount(ctx, jobID, "old account response"))
					for {
						d, err := f.store.ClaimDelivery(ctx)
						storetest.Must(t, err)
						if d == nil {
							break
						}
						storetest.Must(t, f.store.Delivered(ctx, d.ID, "200.000037"))
					}
				}
				old := time.Now().UTC().Add(-90 * 24 * time.Hour).Truncate(time.Millisecond)
				_, err := f.db.Exec("UPDATE gateway_job SET gateway_execution_finished_at=?,slack_progress_state='settled' WHERE id=?", old, jobID)
				storetest.Must(t, err)
				_, err = f.db.Exec("UPDATE slack_outgoing_message SET updated_at=? WHERE job_id=?", old, jobID)
				storetest.Must(t, err)
				for n := 0; n < 3; n++ {
					_, err = f.db.Exec("INSERT INTO gateway_job_attachment(job_id,attachment_index,slack_file_id,file_name,upload_state,backend_file_id,backend_file_uri,created_at,updated_at) VALUES(?,?,?,'private filename','uploaded','native-id','artifact://private',?,?)", jobID, n, fmt.Sprintf("F-%d", n), old, old)
					storetest.Must(t, err)
				}
				root := f.root.Scope(0).(gateway.RetentionStore)
				page, err := root.RetentionCandidates(ctx, gateway.RetentionScan{Kind: kind, Name: "retention", Cutoff: time.Now().Add(-60 * 24 * time.Hour), Limit: 10})
				storetest.Must(t, err)
				if len(page.Candidates) != 1 {
					t.Fatalf("candidates=%+v", page)
				}
				c := page.Candidates[0]
				for n := 0; n < 15; n++ {
					var before int
					storetest.Must(t, f.db.QueryRow("SELECT COUNT(*) FROM gateway_job_attachment WHERE job_id=?", jobID).Scan(&before))
					r, err := root.RetentionStep(ctx, c, 1, time.Now())
					storetest.Must(t, err)
					var after int
					storetest.Must(t, f.db.QueryRow("SELECT COUNT(*) FROM gateway_job_attachment WHERE job_id=?", jobID).Scan(&after))
					if r.Rows > 1 || before-after > 1 {
						t.Fatalf("child cascade exceeded budget: before=%d after=%d result=%+v", before, after, r)
					}
					var marked int
					storetest.Must(t, f.db.QueryRow("SELECT COUNT(*) FROM gateway_job WHERE id=? AND content_purged_at IS NOT NULL", jobID).Scan(&marked))
					if marked != 0 && after != 0 {
						t.Fatal("content marker hid unpurged filenames and references")
					}
					if r.Done {
						if after != 0 {
							t.Fatal("attachment metadata survived cleanup")
						}
						return
					}
				}
				t.Fatal("bounded child cleanup did not finish")
			})
		}
	}
}
