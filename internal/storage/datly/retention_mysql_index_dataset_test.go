package datly_test

import (
	"crypto/sha256"
	"database/sql"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storage"
	store "github.com/viant/slack-ai-gateway/internal/storage/datly"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

// This deterministic dataset belongs only to an owned MySQL fixture. Bulk SQL
// prepares the workload; its duration is never an application-write benchmark.
type mysqlIndexDataset struct {
	Name                                       string
	Bindings, Jobs, Parts, Publications        int
	AsOf                                       time.Time
	Seed                                       int64
	IntegrationIDs                             []int64
	Integrations                               []storage.Integration
	SoftIDs, HardBindingIDs, ProtectedIDs      []int64
	RecentIDs                                  []int64
	SoftTargets, HardTargets, ProtectedTargets []gateway.RetentionCandidate
	RecentTargets                              []gateway.RetentionCandidate
	ExtremeTarget, ClosedTarget, ReviewTarget  gateway.RetentionCandidate
	WritableTarget                             gateway.RetentionCandidate
	CohortJobs                                 map[string]int
	Digest                                     string
}

type mysqlIndexBinding struct {
	id, integrationID int64
	integration       int
	channel, root     string
	surface, mode     string
	principal, state  string
	cohort            string
	protection        int
	at                time.Time
	jobs              []int64
}

type mysqlIndexJob struct {
	id      int64
	binding int
	parts   int
	at      time.Time
}

func mysqlIndexSeed(t *testing.T, root *store.Store, db *sql.DB, scale string) mysqlIndexDataset {
	t.Helper()
	return mysqlIndexSeedAt(t, root, db, scale, time.Now().UTC().Truncate(time.Millisecond))
}

func mysqlIndexSeedAt(t *testing.T, root *store.Store, db *sql.DB, scale string, asOf time.Time) mysqlIndexDataset {
	t.Helper()
	d := mysqlIndexDataset{Name: scale, AsOf: asOf.UTC().Truncate(time.Millisecond), Seed: 20261203, CohortJobs: map[string]int{}}
	groups := []struct{ bindings, jobs int }{{12000, 2}, {6000, 6}, {2000, 20}}
	if scale == "control" {
		for n := range groups {
			groups[n].bindings /= 10
		}
	} else if scale != "main" && scale != "extreme_binding" && scale != "extreme_parts_0" && scale != "extreme_parts_50" && scale != "extreme_parts_90" {
		t.Fatalf("unsupported MySQL index dataset %q", scale)
	}
	var foreignKeys int
	storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT @@foreign_key_checks").Scan(&foreignKeys))
	if foreignKeys != 1 {
		t.Fatal("MySQL index dataset requires enabled foreign keys")
	}
	for _, table := range []string{"conversation_binding", "gateway_job", "slack_outgoing_message", "slack_agent_session_publication"} {
		var count int
		storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM "+table).Scan(&count))
		if count != 0 {
			t.Fatalf("MySQL index dataset requires a fresh owned database: %s contains %d rows", table, count)
		}
	}
	identities := make([]storage.Integration, 4)
	pointers := make([]*storage.Integration, 4)
	for i := range identities {
		app, workspace := fmt.Sprintf("IA%d", i), "T"
		if i == 0 {
			app = "A"
		}
		if i >= 2 {
			workspace = "IT1"
		}
		identities[i] = testIdentity(fmt.Sprintf("index-%d", i), app)
		identities[i].WorkspaceID = workspace
		pointers[i] = &identities[i]
	}
	registerNativeIntegrations(t, root, pointers...)
	d.Integrations = identities
	for _, identity := range identities {
		d.IntegrationIDs = append(d.IntegrationIDs, identity.ID)
		_, err := db.ExecContext(t.Context(), "UPDATE integration SET created_at=?,updated_at=? WHERE id=?", d.AsOf.Add(-120*24*time.Hour), d.AsOf, identity.ID)
		storetest.Must(t, err)
	}
	var bindings []mysqlIndexBinding
	var jobs []mysqlIndexJob
	extremePartsBinding := -1
	addBinding := func(cohort string, jobCount, protection int) {
		ordinal := len(bindings)
		integration := ordinal % len(identities)
		b := mysqlIndexBinding{id: int64(ordinal + 1), integrationID: identities[integration].ID, integration: integration,
			channel: fmt.Sprintf("CINDEX%03d", (ordinal/16)%64), root: fmt.Sprintf("1700000000.%06d", ordinal+1),
			surface: "channel", mode: "shared_channel", principal: "shared", state: "ready", cohort: cohort, protection: protection}
		if integration == 0 {
			b.channel = "C"
		}
		if (ordinal/40)%4 == 3 {
			b.channel, b.surface, b.mode, b.principal = fmt.Sprintf("DINDEX%d", integration), "direct_message", "slack_user", "alice"
		}
		days := 14 + (ordinal*17)%32
		switch cohort {
		case "hard":
			days = 90
		case "recent":
			days = (ordinal * 17) % 7
		}
		b.at = d.AsOf.Add(-time.Duration(days)*24*time.Hour - 12*time.Hour)
		if cohort == "protected" && protection == 3 {
			b.state = "needs_review"
		}
		if cohort == "recent" && d.ClosedTarget.BindingID == 0 && integration == 0 && b.surface == "channel" {
			b.state = "closed"
		}
		for j := range jobCount {
			id := int64(len(jobs) + 1)
			parts := 1 + int((id-1)%4)
			if ordinal == extremePartsBinding {
				parts = 10000
			}
			job := mysqlIndexJob{id: id, binding: ordinal, parts: parts, at: b.at.Add(time.Duration((j*37)%1000) * time.Millisecond)}
			jobs = append(jobs, job)
			b.jobs = append(b.jobs, id)
			d.Parts += parts
			d.CohortJobs[cohort]++
		}
		bindings = append(bindings, b)
		for _, id := range b.jobs {
			c := mysqlIndexTarget(d, b, id, gateway.RetentionContent)
			switch cohort {
			case "soft":
				d.SoftIDs, d.SoftTargets = append(d.SoftIDs, id), append(d.SoftTargets, c)
			case "protected":
				d.ProtectedIDs, d.ProtectedTargets = append(d.ProtectedIDs, id), append(d.ProtectedTargets, c)
				if b.state == "needs_review" && d.ReviewTarget.JobID == 0 {
					d.ReviewTarget = c
				}
			case "recent":
				d.RecentIDs, d.RecentTargets = append(d.RecentIDs, id), append(d.RecentTargets, c)
				if b.state == "closed" && d.ClosedTarget.BindingID == 0 {
					d.ClosedTarget = c
				}
				if b.state == "ready" && integration == 0 && b.channel == "C" && d.WritableTarget.BindingID == 0 {
					d.WritableTarget = c
				}
			}
		}
		if cohort == "hard" {
			d.HardBindingIDs = append(d.HardBindingIDs, b.id)
			d.HardTargets = append(d.HardTargets, mysqlIndexTarget(d, b, 0, gateway.RetentionConversation))
		}
	}
	for _, group := range groups {
		for local := range group.bindings {
			cohort := "recent"
			bucket := ((local/4)*3 + (local%4)*7 + int(d.Seed%10)) % 10
			switch {
			case bucket == 0:
				cohort = "hard"
			case bucket <= 3:
				cohort = "soft"
			case bucket == 4:
				cohort = "protected"
			}
			addBinding(cohort, group.jobs, (local/40)%5)
		}
	}
	mainParts := d.Parts
	clearedPercent := 0
	if scale == "extreme_binding" {
		addBinding("hard", 10000, 0)
		d.ExtremeTarget = d.HardTargets[len(d.HardTargets)-1]
	} else if strings.HasPrefix(scale, "extreme_parts_") {
		extremePartsBinding = len(bindings)
		var err error
		clearedPercent, err = strconv.Atoi(strings.TrimPrefix(scale, "extreme_parts_"))
		storetest.Must(t, err)
		addBinding("soft", 1, 0)
		d.ExtremeTarget = d.SoftTargets[len(d.SoftTargets)-1]
	}
	d.Bindings, d.Jobs = len(bindings), len(jobs)
	bind := newMySQLIndexBatch(t, db, "conversation_binding", "id,integration_id,slack_channel_id,slack_thread_root_message_id,backend_conversation_id,gateway_access_mode,backend_principal_id,gateway_binding_owner_id,gateway_binding_state,created_at,updated_at,last_activity_at,closed_at")
	for _, b := range bindings {
		var closed any
		if b.state == "closed" {
			closed = b.at.Add(time.Second)
		}
		bind.add(b.id, b.integrationID, b.channel, b.root, fmt.Sprintf("backend-index-%d", b.id), b.mode, b.principal, b.principal, b.state, b.at, b.at, b.at.Add(time.Second), closed)
	}
	bind.flush()
	jobBatch := newMySQLIndexBatch(t, db, "gateway_job", "id,gateway_request_id,integration_id,conversation_binding_id,slack_event_id,slack_channel_id,slack_conversation_type,slack_thread_root_message_id,slack_prompt_message_id,slack_prompt_author_id,prompt_text,prompt_has_attachments,gateway_execution_state,gateway_execution_outcome,gateway_execution_result_text,slack_progress_state,slack_progress_message_id,slack_progress_revision,slack_progress_sent_revision,created_at,gateway_execution_updated_at,gateway_status_updated_at,gateway_execution_finished_at,content_purged_at")
	prompt, answer := strings.Repeat("p", 256), strings.Repeat("r", 1024)
	for _, j := range jobs {
		b := bindings[j.binding]
		var p, a, purged any = prompt, answer, nil
		if b.cohort == "hard" {
			p, a, purged = nil, nil, j.at.Add(time.Hour)
		}
		jobBatch.add(j.id, fmt.Sprintf("index-request-%010d", j.id), b.integrationID, b.id, fmt.Sprintf("index-event-%010d", j.id), b.channel, b.surface, b.root, fmt.Sprintf("1700000001.%06d", j.id), "alice", p, 0, "completed", "completed", a, "settled", fmt.Sprintf("1700000002.%06d", j.id), 1, 1, j.at, j.at, j.at, j.at, purged)
	}
	jobBatch.flush()
	partBatch := newMySQLIndexBatch(t, db, "slack_outgoing_message", "id,job_id,slack_message_index,slack_message_text,slack_delivery_state,slack_message_id,created_at,updated_at")
	bodies := []string{strings.Repeat("b", 128), strings.Repeat("b", 512), strings.Repeat("b", 4096)}
	partOrdinal := 0
	interleaveStart := mainParts - 10000
	for _, j := range jobs {
		b := bindings[j.binding]
		for index := range j.parts {
			partOrdinal++
			id, messageIndex := int64(partOrdinal), index
			extremePart := extremePartsBinding >= 0 && j.id == d.ExtremeTarget.JobID
			if extremePartsBinding >= 0 {
				if extremePart {
					id = int64(interleaveStart) + 2*int64(index+1)
					messageIndex = (index * 7919) % 10000
				} else if partOrdinal > interleaveStart {
					id = int64(interleaveStart) + 2*int64(partOrdinal-interleaveStart) - 1
				}
			}
			var body any = bodies[0]
			if partOrdinal%20 == 0 {
				body = bodies[2]
			} else if partOrdinal%20 >= 15 {
				body = bodies[1]
			}
			if b.cohort == "hard" {
				body = nil
			}
			if extremePart {
				if index < j.parts*clearedPercent/100 {
					body = nil
				}
			}
			state := "delivered"
			if j.id%19 == 0 {
				state = "failed"
			}
			if b.cohort == "protected" {
				switch b.protection {
				case 0:
					state = "pending"
				case 1:
					state = "sending"
				case 2:
					state = "delivery_unknown"
				case 4:
					if j.id != b.jobs[0] {
						state = "pending"
					}
				}
			}
			messageID := ""
			if state == "delivered" {
				messageID = fmt.Sprintf("1700000003.%06d", id)
			}
			partBatch.add(id, j.id, messageIndex, body, state, messageID, j.at, j.at)
		}
	}
	partBatch.flush()
	pub := newMySQLIndexBatch(t, db, "slack_agent_session_publication", "initial_integration_id,slack_channel_id,slack_thread_root_message_id,latest_status_job_id,status_source_job_id,slack_initiator_user_id,slack_publication_state,created_at,updated_at")
	for _, b := range bindings {
		if b.cohort == "protected" && b.protection == 4 {
			pub.add(b.integrationID, b.channel, b.root, b.jobs[0], b.jobs[0], "alice", "ready", b.at, b.at)
			d.Publications++
		}
	}
	pub.flush()
	for table, want := range map[string]int{"conversation_binding": d.Bindings, "gateway_job": d.Jobs, "slack_outgoing_message": d.Parts, "slack_agent_session_publication": d.Publications} {
		var actual int
		storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM "+table).Scan(&actual))
		if actual != want {
			t.Fatalf("%s fixture count=%d, want %d", table, actual, want)
		}
	}
	d.Digest = mysqlIndexDatasetDigest(t, db)
	return d
}

// History is an auxiliary read fixture, deliberately added after the base
// manifest/digest. The empty historical binding exercises the positive
// NOT EXISTS result; its sibling requires checking a populated child index.
func mysqlIndexSeedHistory(t *testing.T, db *sql.DB, data mysqlIndexDataset) gateway.RetentionCandidate {
	t.Helper()
	identity := data.Integrations[0]
	var integrationID, bindingID, jobID, partID int64
	for table, destination := range map[string]*int64{
		"integration": &integrationID, "conversation_binding": &bindingID,
		"gateway_job": &jobID, "slack_outgoing_message": &partID,
	} {
		storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT COALESCE(MAX(id),0) FROM "+table).Scan(destination))
	}
	anchorID := bindingID + 1
	old := data.AsOf.Add(-24 * time.Hour)
	history := newMySQLIndexBatch(t, db, "integration", "id,name,active,slack_app_id,slack_workspace_id,backend_type,backend_endpoint,backend_agent_id,backend_principal_id,backend_identity_mode,created_at,updated_at")
	identityMode := identity.IdentityMode
	if identityMode == "" {
		identityMode = "shared"
	}
	for n := int64(1); n <= 2; n++ {
		history.add(integrationID+n, identity.Name, 0, identity.AppID, identity.WorkspaceID, identity.BackendType,
			fmt.Sprintf("%s/history-%d", strings.TrimRight(identity.BackendURL, "/"), n), identity.BackendAgentID,
			identity.PrincipalID, identityMode, data.AsOf.Add(-120*24*time.Hour), old)
	}
	history.flush()
	bindings := newMySQLIndexBatch(t, db, "conversation_binding", "id,integration_id,slack_channel_id,slack_thread_root_message_id,backend_conversation_id,gateway_access_mode,backend_principal_id,gateway_binding_owner_id,gateway_binding_state,created_at,updated_at,last_activity_at,closed_at")
	bindings.add(anchorID, identity.ID, "C", "index-history-read", "history-current-backend", "shared_channel", "shared", "shared", "ready", old, old, old, nil)
	for n := int64(1); n <= 2; n++ {
		bindings.add(anchorID+n, integrationID+n, "C", "index-history-read", fmt.Sprintf("history-backend-%d", n),
			"shared_channel", "shared", "shared", "closed", old, old, old, old)
	}
	bindings.flush()
	jobs := newMySQLIndexBatch(t, db, "gateway_job", "id,gateway_request_id,integration_id,conversation_binding_id,slack_event_id,slack_channel_id,slack_thread_root_message_id,slack_prompt_message_id,slack_prompt_author_id,prompt_text,prompt_has_attachments,gateway_execution_state,gateway_execution_outcome,gateway_execution_result_text,slack_progress_state,created_at,gateway_execution_updated_at,gateway_status_updated_at,gateway_execution_finished_at")
	parts := newMySQLIndexBatch(t, db, "slack_outgoing_message", "id,job_id,slack_message_index,slack_message_text,slack_delivery_state,slack_message_id,created_at,updated_at")
	for n := int64(1); n <= 100; n++ {
		id := jobID + n
		jobs.add(id, fmt.Sprintf("index-history-request-%d", n), integrationID+2, anchorID+2,
			fmt.Sprintf("index-history-event-%d", n), "C", "index-history-read", fmt.Sprintf("1700000004.%06d", n), "alice",
			"Recent historical prompt", 0, "completed", "completed", "Recent historical answer", "settled", old, old, old, old)
		parts.add(partID+n, id, 0, "Recent historical answer", "delivered", fmt.Sprintf("1700000005.%06d", n), old, old)
	}
	// Parents are committed before their children, with FK checks still enabled.
	jobs.flush()
	parts.flush()
	return gateway.RetentionCandidate{Kind: gateway.RetentionConversation, IntegrationName: identity.Name,
		IntegrationID: identity.ID, BindingID: anchorID, At: old,
		Thread: gateway.PhysicalThreadKey{AppID: identity.AppID, WorkspaceID: identity.WorkspaceID, ChannelID: "C", RootTS: "index-history-read"}}
}

func mysqlIndexTarget(d mysqlIndexDataset, b mysqlIndexBinding, jobID int64, kind gateway.RetentionKind) gateway.RetentionCandidate {
	i := d.Integrations[b.integration]
	at := b.at.Add(time.Second)
	if jobID != 0 {
		at = b.at.Add(time.Duration(((jobID-b.jobs[0])*37)%1000) * time.Millisecond)
	}
	return gateway.RetentionCandidate{Kind: kind, IntegrationName: i.Name, IntegrationID: i.ID, BindingID: b.id, JobID: jobID,
		Thread: gateway.PhysicalThreadKey{AppID: i.AppID, WorkspaceID: i.WorkspaceID, ChannelID: b.channel, RootTS: b.root}, At: at}
}

type mysqlIndexBatch struct {
	t      *testing.T
	db     *sql.DB
	prefix string
	tuple  string
	args   []any
	rows   int
}

func newMySQLIndexBatch(t *testing.T, db *sql.DB, table, columns string) *mysqlIndexBatch {
	width := strings.Count(columns, ",") + 1
	return &mysqlIndexBatch{t: t, db: db, prefix: "INSERT INTO " + table + " (" + columns + ") VALUES ", tuple: "(" + strings.TrimSuffix(strings.Repeat("?,", width), ",") + ")"}
}
func (b *mysqlIndexBatch) add(values ...any) {
	b.args = append(b.args, values...)
	b.rows++
	if b.rows == 500 {
		b.flush()
	}
}
func (b *mysqlIndexBatch) flush() {
	if b.rows == 0 {
		return
	}
	b.t.Helper()
	query := b.prefix + strings.TrimSuffix(strings.Repeat(b.tuple+",", b.rows), ",")
	_, err := b.db.ExecContext(b.t.Context(), query, b.args...)
	storetest.Must(b.t, err)
	b.args, b.rows = b.args[:0], 0
}

// Aggregate the actual stored fixture values, not only the generator's inputs.
// The digest detects accidental variation between independently seeded trials.
func mysqlIndexDatasetDigest(t *testing.T, db *sql.DB) string {
	t.Helper()
	h := sha256.New()
	for _, query := range []string{
		"SELECT COUNT(*),COALESCE(SUM(id),0),COALESCE(SUM(CRC32(CONCAT_WS('|',id,name,active,slack_app_id,slack_workspace_id,backend_type,backend_endpoint,backend_principal_id,created_at,updated_at))),0) FROM integration",
		"SELECT COUNT(*),COALESCE(SUM(id),0),COALESCE(SUM(CRC32(CONCAT_WS('|',id,integration_id,slack_channel_id,slack_thread_root_message_id,gateway_access_mode,backend_principal_id,gateway_binding_state,created_at,updated_at,last_activity_at))),0) FROM conversation_binding",
		"SELECT COUNT(*),COALESCE(SUM(id),0),COALESCE(SUM(CRC32(CONCAT_WS('|',id,integration_id,conversation_binding_id,gateway_request_id,slack_event_id,slack_conversation_type,COALESCE(prompt_text,'<NULL>'),COALESCE(gateway_execution_result_text,'<NULL>'),gateway_execution_state,slack_progress_state,created_at,gateway_execution_finished_at,COALESCE(CAST(content_purged_at AS CHAR),'<NULL>')))),0) FROM gateway_job",
		"SELECT COUNT(*),COALESCE(SUM(id),0),COALESCE(SUM(CRC32(CONCAT_WS('|',id,job_id,slack_message_index,COALESCE(slack_message_text,'<NULL>'),slack_delivery_state,slack_message_id,created_at,updated_at))),0) FROM slack_outgoing_message",
		"SELECT COUNT(*),COALESCE(SUM(id),0),COALESCE(SUM(CRC32(CONCAT_WS('|',initial_integration_id,slack_channel_id,slack_thread_root_message_id,latest_status_job_id,status_source_job_id,slack_publication_state,created_at,updated_at))),0) FROM slack_agent_session_publication",
	} {
		var count, sumID, sumCRC string
		storetest.Must(t, db.QueryRowContext(t.Context(), query).Scan(&count, &sumID, &sumCRC))
		fmt.Fprintf(h, "%s/%s/%s\n", count, sumID, sumCRC)
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}

func TestMySQLIndexDatasetControl(t *testing.T) {
	if os.Getenv("SLACK_AI_GATEWAY_RETENTION_LOAD") != "1" {
		t.Skip("set SLACK_AI_GATEWAY_RETENTION_LOAD=1 for the owned MySQL index dataset check")
	}
	root, db := sharedFixture(t, "mysql")
	d := mysqlIndexSeed(t, root.(*store.Store), db, "control")
	if d.Bindings != 2000 || d.Jobs != 10000 || d.Parts != 25000 || len(d.SoftIDs) != 3000 || len(d.HardBindingIDs) != 200 || len(d.ProtectedIDs) != 1000 || len(d.RecentIDs) != 5000 {
		t.Fatalf("unexpected control manifest: bindings=%d jobs=%d parts=%d cohorts=%v", d.Bindings, d.Jobs, d.Parts, d.CohortJobs)
	}
	if d.ClosedTarget.BindingID == 0 || d.ReviewTarget.BindingID == 0 || d.WritableTarget.BindingID == 0 || len(d.Digest) != 64 {
		t.Fatal("dataset omitted lookup targets or stored-value digest")
	}
	// Validate eligibility through the same native reader as the worker. In
	// particular, every protected job must be excluded despite its old content.
	for _, kind := range []gateway.RetentionKind{gateway.RetentionContent, gateway.RetentionConversation} {
		count := 0
		for _, identity := range d.Integrations {
			age := 7 * 24 * time.Hour
			if kind == gateway.RetentionConversation {
				age = 60 * 24 * time.Hour
			}
			scan := gateway.RetentionScan{Kind: kind, Name: identity.Name, Cutoff: d.AsOf.Add(-age), Limit: 500}
			for {
				page, err := root.(gateway.RetentionStore).RetentionCandidates(t.Context(), scan)
				storetest.Must(t, err)
				count += len(page.Candidates)
				if !page.More {
					break
				}
				if scan.After == page.Next {
					t.Fatal("native dataset eligibility cursor did not advance")
				}
				scan.After = page.Next
			}
		}
		want := len(d.SoftIDs)
		if kind == gateway.RetentionConversation {
			want = len(d.HardBindingIDs)
		}
		if count != want {
			t.Fatalf("native %s eligibility=%d, want %d", kind, count, want)
		}
	}
	t.Logf("mysql_index_dataset scale=%s bindings=%d jobs=%d parts=%d cohorts=%v digest=%s", d.Name, d.Bindings, d.Jobs, d.Parts, d.CohortJobs, d.Digest)
}

func TestMySQLIndexDatasetDeterminism(t *testing.T) {
	if os.Getenv("SLACK_AI_GATEWAY_RETENTION_LOAD") != "1" {
		t.Skip("set SLACK_AI_GATEWAY_RETENTION_LOAD=1 for the owned MySQL index dataset check")
	}
	asOf := time.Now().UTC().Truncate(time.Millisecond)
	var digest string
	for trial := range 2 {
		root, db := sharedFixture(t, "mysql")
		data := mysqlIndexSeedAt(t, root.(*store.Store), db, "control", asOf)
		if trial != 0 && data.Digest != digest {
			t.Fatalf("fresh copies of the same fixture differ: first=%s second=%s", digest, data.Digest)
		}
		digest = data.Digest
	}
	t.Logf("mysql_index_dataset_deterministic digest=%s", digest)
}

func TestMySQLIndexHistoryAuxiliary(t *testing.T) {
	if os.Getenv("SLACK_AI_GATEWAY_RETENTION_LOAD") != "1" {
		t.Skip("set SLACK_AI_GATEWAY_RETENTION_LOAD=1 for the owned MySQL index dataset check")
	}
	root, db := sharedFixture(t, "mysql")
	data := mysqlIndexSeed(t, root.(*store.Store), db, "control")
	anchor := mysqlIndexSeedHistory(t, db, data)
	var emptyBindings, populatedJobs, recentJobs int
	storetest.Must(t, db.QueryRowContext(t.Context(), `SELECT COUNT(*)
FROM conversation_binding b JOIN integration i ON i.id=b.integration_id
WHERE i.slack_app_id=? AND i.slack_workspace_id=? AND b.slack_channel_id=?
 AND b.slack_thread_root_message_id=? AND b.id<>?
 AND NOT EXISTS (SELECT 1 FROM gateway_job j WHERE j.conversation_binding_id=b.id)`,
		anchor.Thread.AppID, anchor.Thread.WorkspaceID, anchor.Thread.ChannelID, anchor.Thread.RootTS, anchor.BindingID).Scan(&emptyBindings))
	storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM gateway_job WHERE conversation_binding_id=?", anchor.BindingID+2).Scan(&populatedJobs))
	storetest.Must(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM gateway_job WHERE conversation_binding_id=? AND gateway_execution_finished_at>=?", anchor.BindingID+2, data.AsOf.Add(-7*24*time.Hour)).Scan(&recentJobs))
	if emptyBindings != 1 || populatedJobs != 100 || recentJobs != 100 {
		t.Fatalf("history does not exercise both anti-join outcomes: empty=%d populated_jobs=%d recent_jobs=%d", emptyBindings, populatedJobs, recentJobs)
	}
	t.Logf("mysql_index_history anchor=%d positive_empty_binding=%d populated_binding=%d populated_jobs=%d", anchor.BindingID, anchor.BindingID+1, anchor.BindingID+2, populatedJobs)
}
