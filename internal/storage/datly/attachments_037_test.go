package datly_test

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storage"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func attachment037Message(event, thread string) gateway.Message {
	m := storetest.Message(event, thread, "alice")
	size := int64(12)
	m.Text = "Read both files"
	m.Files = []gateway.SlackFile{{ID: "F-FIRST", Name: "first.txt", MIMEType: "text/plain", SizeBytes: &size}, {ID: "F-SECOND", Name: "second.csv", MIMEType: "text/csv"}}
	return m
}

func attachment037Prepare(t *testing.T, s storage.Store, m gateway.Message) (*gateway.GatewayJob, *gateway.ConversationBinding, gateway.AttachmentClaim) {
	t.Helper()
	ctx := context.Background()
	inserted, err := s.Enqueue(ctx, m)
	storetest.Must(t, err)
	if !inserted {
		t.Fatal("missing event")
	}
	j, err := s.ClaimJob(ctx)
	storetest.Must(t, err)
	if j == nil {
		t.Fatal("missing claim")
	}
	b, err := s.BindJob(ctx, j.ID, gateway.Decision{Mode: "shared_channel", PrincipalID: "shared", OwnerID: "shared"})
	storetest.Must(t, err)
	if b.State == "reserved" {
		storetest.Must(t, s.BeginCreate(ctx, b.ID))
		storetest.Must(t, s.SetConversation(ctx, b.ID, "conversation-"+m.RootTS))
	}
	b, err = s.GetBinding(ctx, m.ThreadKey)
	storetest.Must(t, err)
	c := gateway.AttachmentClaim{JobID: j.ID, ClaimCount: j.ClaimCount, GatewayRequestID: j.GatewayRequestID, ConversationBindingID: b.ID, ConversationID: b.ConversationID}
	return j, b, c
}

func attachment037Reference(index int) gateway.FileReference {
	return gateway.FileReference{ID: []string{"native-first", "native-second"}[index], URI: []string{"artifact://first", "artifact://second"}[index], Name: []string{"canonical-first.txt", "canonical-second.csv"}[index], MIMEType: "text/plain; charset=utf-8", SizeBytes: int64(20 + index)}
}

func TestAttachment037NativePersistence(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			root, db := sharedFixture(t, driver)
			s := root.Scope(storetest.RegisterDefault(t, root))
			a := s.(gateway.AttachmentStore)
			m := attachment037Message("attachments", "thread")
			j, b, c := attachment037Prepare(t, s, m)
			if !j.HasAttachments || len(j.Attachments) != 2 || len(j.Files) != 2 || j.Attachments[0].Index != 0 || j.Attachments[1].Index != 1 || !reflect.DeepEqual(j.Files, m.Files) {
				t.Fatalf("durable original file set=%+v", j)
			}
			duplicate := m
			duplicate.Files = []gateway.SlackFile{{ID: "F-ALTERED", Name: "changed.txt"}}
			inserted, err := s.Enqueue(ctx, duplicate)
			storetest.Must(t, err)
			if inserted {
				t.Fatal("duplicate replaced original files")
			}
			if err := s.BeginQuery(ctx, j.ID); err == nil {
				t.Fatal("dispatched before upload")
			}
			for _, mutate := range []func(*gateway.AttachmentClaim){func(v *gateway.AttachmentClaim) { v.ClaimCount++ }, func(v *gateway.AttachmentClaim) { v.GatewayRequestID = "other" }, func(v *gateway.AttachmentClaim) { v.ConversationBindingID++ }, func(v *gateway.AttachmentClaim) { v.ConversationID = "other" }} {
				bad := c
				mutate(&bad)
				if err := a.BeginAttachmentUpload(ctx, bad, 0); err == nil {
					t.Fatal("stale/wrong claim accepted")
				}
			}
			wrongThread := gateway.ForThread(s, gateway.PhysicalThreadKey{AppID: "A", WorkspaceID: "T", ChannelID: "C", RootTS: "other"}).(gateway.AttachmentStore)
			if err := wrongThread.BeginAttachmentUpload(ctx, c, 0); err == nil {
				t.Fatal("other thread changed upload")
			}
			for i := 0; i < 2; i++ {
				storetest.Must(t, a.BeginAttachmentUpload(ctx, c, i))
				if err := a.BeginAttachmentUpload(ctx, c, i); err == nil {
					t.Fatal("upload marker replay accepted")
				}
				bad := attachment037Reference(i)
				bad.URI = ""
				if err := a.SaveAttachmentUpload(ctx, c, i, bad); err == nil {
					t.Fatal("invalid receipt accepted")
				}
				storetest.Must(t, a.SaveAttachmentUpload(ctx, c, i, attachment037Reference(i)))
				if i == 0 {
					if err := s.BeginQuery(ctx, j.ID); err == nil {
						t.Fatal("partial upload dispatched")
					}
				}
			}
			storetest.Must(t, s.BeginQuery(ctx, j.ID))
			if err := a.SaveAttachmentUpload(ctx, c, 0, attachment037Reference(0)); err == nil {
				t.Fatal("late receipt changed submitted request")
			}
			if err := a.RejectAttachments(ctx, c, "attachment_upload_failed"); err == nil {
				t.Fatal("upload rejection changed submitted request")
			}
			storetest.Must(t, s.SchedulePoll(ctx, j.ID, time.Now().Add(-time.Second)))
			resumed, err := s.ClaimJob(ctx)
			storetest.Must(t, err)
			if resumed == nil || len(resumed.Attachments) != 2 || resumed.ConversationBindingID != b.ID {
				t.Fatalf("missing reconstructed references: %+v", resumed)
			}
			for i, f := range resumed.Attachments {
				r := attachment037Reference(i)
				if f.State != "uploaded" || f.BackendFileID != r.ID || f.BackendURI != r.URI || f.Name != r.Name || f.MIMEType != r.MIMEType || f.SizeBytes == nil || *f.SizeBytes != r.SizeBytes {
					t.Fatalf("receipt %d=%+v", i, f)
				}
			}
			var n int
			storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM gateway_job_attachment WHERE job_id=?", j.ID).Scan(&n))
			if n != 2 {
				t.Fatal("snapshot duplicated")
			}
		})
	}
}

func TestAttachment037EnqueueAtomicity(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			root, db := sharedFixture(t, driver)
			s := root.Scope(storetest.RegisterDefault(t, root))
			m := attachment037Message("rollback", "thread")
			m.Files[1].ID = m.Files[0].ID
			if _, err := s.Enqueue(context.Background(), m); err == nil {
				t.Fatal("duplicate child file accepted")
			}
			for _, table := range []string{"gateway_job", "gateway_job_attachment"} {
				var n int
				storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM "+table).Scan(&n))
				if n != 0 {
					t.Fatalf("parent/child escaped rollback: %s=%d", table, n)
				}
			}
			m.Files[1].ID = "F-SECOND"
			ok, err := s.Enqueue(context.Background(), m)
			storetest.Must(t, err)
			if !ok {
				t.Fatal("rolled back event became dedup tombstone")
			}
		})
	}
}

func TestAttachment037Recovery(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		for _, uncertain := range []bool{false, true} {
			t.Run(driver+map[bool]string{false: "/confirmed", true: "/uncertain"}[uncertain], func(t *testing.T) {
				ctx := context.Background()
				root, db := sharedFixture(t, driver)
				s := root.Scope(storetest.RegisterDefault(t, root))
				a := s.(gateway.AttachmentStore)
				j, b, c := attachment037Prepare(t, s, attachment037Message("recover", "thread"))
				storetest.Must(t, a.BeginAttachmentUpload(ctx, c, 0))
				storetest.Must(t, a.SaveAttachmentUpload(ctx, c, 0, attachment037Reference(0)))
				if uncertain {
					storetest.Must(t, a.BeginAttachmentUpload(ctx, c, 1))
					_, err := s.Enqueue(ctx, storetest.Message("next", "thread", "alice"))
					storetest.Must(t, err)
				}
				storetest.Must(t, root.Recover(ctx))
				storetest.Must(t, root.Recover(ctx))
				next, err := s.ClaimJob(ctx)
				storetest.Must(t, err)
				if next == nil {
					t.Fatal("recovery blocked question")
				}
				if uncertain {
					if next.EventID != "next" {
						t.Fatalf("uncertain upload replayed: %+v", next)
					}
					var state, reason string
					var notices int
					storetest.Must(t, db.QueryRow("SELECT upload_state,upload_reason FROM gateway_job_attachment WHERE job_id=? AND attachment_index=1", j.ID).Scan(&state, &reason))
					if state != "uncertain" || reason != "attachment_upload_uncertain" {
						t.Fatalf("lost uncertainty: %s %s", state, reason)
					}
					storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE job_id=?", j.ID).Scan(&notices))
					if notices != 1 {
						t.Fatalf("notices=%d", notices)
					}
					bound, err := s.GetBinding(ctx, j.ThreadKey)
					storetest.Must(t, err)
					if bound.State != "ready" || bound.ID != b.ID {
						t.Fatalf("ready conversation was closed: %+v", bound)
					}
					d, err := s.ClaimDelivery(ctx)
					storetest.Must(t, err)
					if d == nil || d.Text != gateway.AttachmentNotice("attachment_upload_uncertain") {
						t.Fatalf("no terminal file notice: %+v", d)
					}
				} else {
					if next.ID != j.ID || next.ClaimCount <= c.ClaimCount || next.Attachments[0].State != "uploaded" || next.Attachments[1].State != "pending" {
						t.Fatalf("confirmed upload lost: %+v", next)
					}
					if err := a.BeginAttachmentUpload(ctx, c, 1); err == nil {
						t.Fatal("pre-recovery claim accepted")
					}
					c.ClaimCount = next.ClaimCount
					storetest.Must(t, a.BeginAttachmentUpload(ctx, c, 1))
					storetest.Must(t, a.SaveAttachmentUpload(ctx, c, 1, attachment037Reference(1)))
					storetest.Must(t, s.BeginQuery(ctx, j.ID))
				}
			})
		}
	}
}

func TestAttachment037UnboundRejectionAndLegacyGuard(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			root, db := sharedFixture(t, driver)
			s := root.Scope(storetest.RegisterDefault(t, root))
			a := s.(gateway.AttachmentStore)
			m := attachment037Message("invalid", "invalid-thread")
			_, err := s.Enqueue(ctx, m)
			storetest.Must(t, err)
			j, err := s.ClaimJob(ctx)
			storetest.Must(t, err)
			c := gateway.AttachmentClaim{JobID: j.ID, ClaimCount: j.ClaimCount, GatewayRequestID: j.GatewayRequestID}
			if err := a.RejectAttachments(ctx, c, "untrusted-free-text"); err == nil {
				t.Fatal("arbitrary notice accepted")
			}
			storetest.Must(t, a.RejectAttachments(ctx, c, "attachment_too_large"))
			var bindings int
			storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM conversation_binding").Scan(&bindings))
			if bindings != 0 {
				t.Fatal("rejection created a conversation")
			}
			m = storetest.Message("legacy", "legacy-thread", "alice")
			m.HasAttachments = true
			j, _, c = attachment037Prepare(t, s, m)
			if err := s.BeginQuery(ctx, j.ID); err == nil {
				t.Fatal("legacy boolean-only attachments dispatched as plain text")
			}
			storetest.Must(t, a.RejectAttachments(ctx, c, "attachment_metadata_missing"))
			var started sql.NullTime
			var reason, outcome string
			storetest.Must(t, db.QueryRow("SELECT backend_submission_started_at,gateway_execution_reason,gateway_execution_outcome FROM gateway_job WHERE id=?", j.ID).Scan(&started, &reason, &outcome))
			if started.Valid || reason != "attachment_metadata_missing" || outcome != "not_submitted" {
				t.Fatal("legacy rejection lost no-submit evidence")
			}
		})
	}
}

func TestAttachment037ManagerFailureWinsLateUpload(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			root, db := sharedFixture(t, driver)
			s := root.Scope(storetest.RegisterDefault(t, root))
			a := s.(gateway.AttachmentStore)
			j, _, claim := attachment037Prepare(t, s, attachment037Message("late-file", "late-thread"))
			storetest.Must(t, a.BeginAttachmentUpload(ctx, claim, 0))
			storetest.Must(t, s.FailUnstarted(ctx, "backend_unavailable"))
			var noticesBefore int
			storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE job_id=?", j.ID).Scan(&noticesBefore))
			if err := a.SaveAttachmentUpload(ctx, claim, 0, attachment037Reference(0)); err == nil {
				t.Fatal("late upload receipt revived a terminal job")
			}
			storetest.Must(t, a.RejectAttachments(ctx, claim, "attachment_upload_uncertain"))
			bad := claim
			bad.ClaimCount++
			if err := a.RejectAttachments(ctx, bad, "attachment_upload_uncertain"); err == nil {
				t.Fatal("terminal upload bypassed claim fencing")
			}
			var reason string
			var started sql.NullTime
			var noticesAfter int
			storetest.Must(t, db.QueryRow("SELECT gateway_execution_reason,backend_submission_started_at FROM gateway_job WHERE id=?", j.ID).Scan(&reason, &started))
			storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE job_id=?", j.ID).Scan(&noticesAfter))
			if started.Valid || reason != "backend_unavailable" || noticesAfter != noticesBefore {
				t.Fatal("late upload changed the manager's terminal disposition")
			}
		})
	}
}

func TestAttachment037RetirementFencesLateReceipt(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			ctx := context.Background()
			root, db := sharedFixture(t, driver)
			s := root.Scope(storetest.RegisterDefault(t, root))
			j, b, claim := attachment037Prepare(t, s, attachment037Message("retired-file", "retired-thread"))
			native := gateway.ForThread(s, j.PhysicalThread())
			a := native.(gateway.AttachmentStore)
			storetest.Must(t, a.BeginAttachmentUpload(ctx, claim, 0))
			lifetime := native.(gateway.ThreadContextLifetime)
			late, release, err := lifetime.AcquireContext(ctx)
			storetest.Must(t, err)
			defer release()
			_, err = db.Exec("UPDATE conversation_binding SET gateway_binding_state='closed',retention_delete_started_at=? WHERE id=?", time.Now().UTC().Truncate(time.Millisecond), b.ID)
			storetest.Must(t, err)
			storetest.Must(t, lifetime.RetireContext(ctx))
			_, err = db.Exec("DELETE FROM gateway_job WHERE id=?", j.ID)
			storetest.Must(t, err)
			if err := a.SaveAttachmentUpload(context.WithoutCancel(late), claim, 0, attachment037Reference(0)); !errors.Is(err, gateway.ErrThreadRetiring) {
				t.Fatalf("late upload receipt reached purged context: %v", err)
			}
			if err := a.RejectAttachments(context.WithoutCancel(late), claim, "attachment_upload_uncertain"); !errors.Is(err, gateway.ErrThreadRetiring) {
				t.Fatalf("late notice reached purged context: %v", err)
			}
			var n int
			storetest.Must(t, db.QueryRow("SELECT COUNT(*) FROM gateway_job_attachment WHERE job_id=?", j.ID).Scan(&n))
			if n != 0 {
				t.Fatal("late receipt restored purged file metadata")
			}
			release()
			storetest.Must(t, lifetime.DrainContext(ctx))
		})
	}
}
