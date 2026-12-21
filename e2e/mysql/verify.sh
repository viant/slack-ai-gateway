#!/usr/bin/env bash
# Exercise the DDL in an isolated server; never reset the user's local fixture.
set -euo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
container="slack_ai_gateway_schema_test_$(openssl rand -hex 6)"
export MYSQL_ROOT_PASSWORD
MYSQL_ROOT_PASSWORD=$(openssl rand -hex 24)
export MYSQL_PWD="$MYSQL_ROOT_PASSWORD"
cleanup() { docker rm --force --volumes "$container" >/dev/null 2>&1 || true; }
trap cleanup EXIT INT TERM

docker run --detach --rm --name "$container" \
  --label com.viant.slack-ai-gateway.e2e=schema-test \
  --tmpfs /var/lib/mysql:rw --env MYSQL_ROOT_PASSWORD mysql:8.0 >/dev/null
ready=false
for ((attempt=1; attempt<=90; attempt++)); do
  if docker exec --env MYSQL_PWD "$container" mysql --host=127.0.0.1 --protocol=tcp --user=root --execute='SELECT 1' >/dev/null 2>&1; then
    ready=true
    break
  fi
  sleep 2
done
[ "$ready" = true ] || { echo 'Schema acceptance MySQL did not become ready' >&2; exit 1; }

load_schema() {
  docker exec --interactive --env MYSQL_PWD "$container" \
    mysql --host=127.0.0.1 --protocol=tcp --user=root \
    < "$repo_root/script/mysql/schema_versioned.ddl"
}
sql() {
  docker exec --env MYSQL_PWD "$container" \
    mysql --host=127.0.0.1 --protocol=tcp --user=root --default-character-set=utf8mb4 \
    --batch --skip-column-names slack_ai_gateway --execute="$1"
}
reject() {
  if sql "$1" >/dev/null 2>&1; then
    echo "Expected database constraint rejection: $2" >&2
    exit 1
  fi
}
assert_runtime_indexes() {
  [ "$(sql "SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index) FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='gateway_job' AND index_name='gateway_job_state'")" = gateway_execution_state,integration_id,id ]
  [ "$(sql "SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index) FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='slack_agent_session_publication' AND index_name='slack_agent_session_publication_cooldown'")" = slack_publication_rate_limited_until,initial_integration_id,id ]
  [ "$(sql "SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index) FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='backend_login_attempt' AND index_name='backend_login_attempt_session'")" = backend_user_session_id,session_revision,id ]
  [ "$(sql "SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index) FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='conversation_binding' AND index_name='conversation_binding_retention'")" = integration_id,retention_delete_started_at,last_activity_at,id ]
  [ "$(sql "SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index) FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='conversation_binding' AND index_name='conversation_binding_retention_resume'")" = retention_deleted_at,retention_delete_started_at,id ]
  [ "$(sql "SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index) FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='gateway_job' AND index_name='gateway_job_retention_binding'")" = conversation_binding_id,id ]
  [ "$(sql "SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index) FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='gateway_job' AND index_name='gateway_job_retention_thread'")" = slack_channel_id,slack_thread_root_message_id,integration_id,id ]
  [ "$(sql "SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index) FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='gateway_job' AND index_name='gateway_job_retention_technical'")" = integration_id,conversation_binding_id,gateway_execution_finished_at,id ]
  [ "$(sql "SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index) FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='slack_outgoing_message' AND index_name='slack_outgoing_message_retention'")" = job_id,id ]
}
assert_leaf_cascades() {
  [ "$(sql "SELECT delete_rule FROM information_schema.referential_constraints WHERE constraint_schema=DATABASE() AND table_name='slack_outgoing_message' AND referenced_table_name='gateway_job'")" = CASCADE ]
  [ "$(sql "SELECT delete_rule FROM information_schema.referential_constraints WHERE constraint_schema=DATABASE() AND table_name='slack_delivery_resolution' AND referenced_table_name='slack_outgoing_message'")" = CASCADE ]
  [ "$(sql "SELECT delete_rule FROM information_schema.referential_constraints WHERE constraint_schema=DATABASE() AND table_name='gateway_job_attachment' AND referenced_table_name='gateway_job'")" = CASCADE ]
  [ "$(sql "SELECT delete_rule FROM information_schema.referential_constraints WHERE constraint_schema=DATABASE() AND table_name='gateway_elicitation' AND referenced_table_name='gateway_job'")" = CASCADE ]
}
assert_job_kind() {
  [ "$(sql "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='gateway_job' AND column_name='gateway_job_kind' AND data_type='varchar' AND character_maximum_length=128 AND is_nullable='NO' AND BINARY column_default=BINARY 'prompt'")" = 1 ]
}
assert_session_value() {
  [ "$(sql "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='backend_user_session' AND column_name='session_value' AND data_type='longtext' AND is_nullable='NO'")" = 1 ]
  [ "$(sql "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='backend_user_session' AND column_name='slack_user_display_name' AND data_type='text' AND is_nullable='NO'")" = 1 ]
}
business_checksum() {
  sql 'CHECKSUM TABLE integration,conversation_binding,gateway_job,gateway_job_attachment,gateway_elicitation,slack_outgoing_message,slack_delivery_attempt,slack_delivery_resolution,slack_agent_session_publication,backend_user_session,backend_login_attempt EXTENDED'
}
auto_increment_values() {
  sql "SELECT table_name,auto_increment FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name!='schema_version' ORDER BY table_name"
}

load_schema
[ "$(sql 'SELECT get_schema_version()')" = 7 ]
assert_runtime_indexes
assert_leaf_cascades
assert_session_value
assert_job_kind
[ "$(sql "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE()")" = 12 ]
[ "$(sql "SELECT COUNT(*) FROM information_schema.table_constraints WHERE table_schema=DATABASE() AND constraint_type='CHECK'")" = 0 ]
[ "$(sql "SELECT GROUP_CONCAT(table_name ORDER BY table_name) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name!='schema_version'")" = backend_login_attempt,backend_user_session,conversation_binding,gateway_elicitation,gateway_job,gateway_job_attachment,integration,slack_agent_session_publication,slack_delivery_attempt,slack_delivery_resolution,slack_outgoing_message ]
[ "$(sql "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND data_type='varchar' AND character_maximum_length IN (32,64) AND NOT (table_name='backend_login_attempt' AND column_name IN ('login_ticket_hash','oauth_state_hash','browser_binding_hash')) AND table_name<>'slack_delivery_attempt'")" = 0 ]
[ "$(sql "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='backend_login_attempt' AND column_name IN ('login_ticket_hash','oauth_state_hash','browser_binding_hash') AND data_type='varchar' AND character_maximum_length=64")" = 3 ]
[ "$(sql "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND (column_name IN ('gateway_request_id','slack_thread_root_message_id','slack_prompt_message_id','slack_progress_message_id','slack_message_id')) AND character_maximum_length=255")" = 9 ]
[ "$(sql "SELECT character_maximum_length FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='integration' AND column_name='name'")" = 128 ]
[ "$(sql "SELECT data_type FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='gateway_job' AND column_name='gateway_execution_result_text'")" = longtext ]
[ "$(sql "SELECT COUNT(*) FROM information_schema.key_column_usage WHERE table_schema=DATABASE() AND referenced_table_name IS NOT NULL")" = 14 ]
[ "$(sql "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND (column_name LIKE '%\_at' OR column_name LIKE '%\_until') AND (data_type!='datetime' OR datetime_precision!=3)")" = 0 ]
[ "$(sql "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND ((table_name='gateway_job' AND column_name IN ('prompt_text','gateway_execution_result_text')) OR (table_name='slack_outgoing_message' AND column_name='slack_message_text')) AND is_nullable='YES'")" = 3 ]
[ "$(sql "SELECT COUNT(*) FROM (SELECT constraint_name,table_name FROM information_schema.key_column_usage WHERE table_schema=DATABASE() AND referenced_table_name IS NOT NULL GROUP BY constraint_name,table_name HAVING COUNT(*)>1) composite_fks")" = 0 ]
[ "$(sql "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND column_name='updated_at'")" = 8 ]
[ "$(sql "SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index) FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='gateway_job' AND index_name='gateway_job_thread'")" = integration_id,slack_channel_id,slack_thread_root_message_id,gateway_execution_state,id ]
[ "$(sql "SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index) FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='slack_outgoing_message' AND index_name='slack_outgoing_message_cooldown'")" = slack_delivery_state,slack_delivery_next_attempt_at,job_id ]
[ "$(sql 'SELECT (SELECT COUNT(*) FROM gateway_elicitation)+(SELECT COUNT(*) FROM slack_delivery_attempt)+(SELECT COUNT(*) FROM integration)+(SELECT COUNT(*) FROM conversation_binding)+(SELECT COUNT(*) FROM gateway_job)+(SELECT COUNT(*) FROM gateway_job_attachment)+(SELECT COUNT(*) FROM slack_outgoing_message)+(SELECT COUNT(*) FROM slack_delivery_resolution)+(SELECT COUNT(*) FROM slack_agent_session_publication)+(SELECT COUNT(*) FROM backend_user_session)+(SELECT COUNT(*) FROM backend_login_attempt)')" = 0 ]

# Records are explicit fixture facts; the DDL never inserts application data.
sql "INSERT INTO integration(name,active,slack_app_id,slack_workspace_id,backend_type,backend_endpoint,backend_agent_id,backend_principal_id,created_at,updated_at) VALUES ('first',1,'A','W','agently','https://backend.example.test','agent','principal','1970-01-01 00:00:00.001','1970-01-01 00:00:00.001'),('second',1,'A2','W','agently','https://backend.example.test','agent','principal','1970-01-01 00:00:00.001','1970-01-01 00:00:00.001'),('first',0,'A','W','agently','https://backend.example.test','old-agent','principal','1970-01-01 00:00:00.001','1970-01-01 00:00:00.001'),('first',0,'A','W','agently','https://backend.example.test','older-agent','principal','1970-01-01 00:00:00.001','1970-01-01 00:00:00.001')"
[ "$(sql 'SELECT COUNT(DISTINCT id)=COUNT(*) AND MIN(id)>0 FROM integration')" = 1 ]
[ "$(sql "SELECT COUNT(*) FROM integration WHERE name='first' AND active=0")" = 2 ]
binding="INSERT INTO conversation_binding(integration_id,slack_channel_id,slack_thread_root_message_id,gateway_access_mode,backend_principal_id,gateway_binding_owner_id,gateway_binding_state,created_at,updated_at,last_activity_at) VALUES (1,'C','123.456','shared_channel','principal','principal','reserved','1970-01-01 00:00:00.001','1970-01-01 00:00:00.001','1970-01-01 00:00:00.001')"
sql "$binding"
load_schema
[ "$(sql 'SELECT COUNT(*) FROM conversation_binding')" = 1 ]
reject "$binding" 'duplicate integration thread identity'
sql "INSERT INTO conversation_binding(integration_id,slack_channel_id,slack_thread_root_message_id,gateway_access_mode,backend_principal_id,gateway_binding_owner_id,gateway_binding_state,created_at,updated_at,last_activity_at) VALUES (1,'c','123.456','shared_channel','principal','principal','reserved','1970-01-01 00:00:00.001','1970-01-01 00:00:00.001','1970-01-01 00:00:00.001'),(1,'C','123.456 ','shared_channel','principal','principal','reserved','1970-01-01 00:00:00.001','1970-01-01 00:00:00.001','1970-01-01 00:00:00.001'),(2,'C','123.456','shared_channel','principal','principal','reserved','1970-01-01 00:00:00.001','1970-01-01 00:00:00.001','1970-01-01 00:00:00.001')"
[ "$(sql 'SELECT COUNT(*) FROM conversation_binding')" = 4 ]
[ "$(sql "SELECT backend_protocol_messages='[]' AND backend_protocol_state='{}' FROM conversation_binding WHERE id=1")" = 1 ]
sql "UPDATE conversation_binding SET gateway_binding_state='closed' WHERE id=1"

sql "INSERT INTO gateway_job(integration_id,slack_channel_id,slack_thread_root_message_id,slack_event_id,slack_prompt_author_id,slack_prompt_message_id,prompt_text,prompt_has_attachments,gateway_request_id,gateway_execution_state,created_at,gateway_execution_updated_at,gateway_status_updated_at) VALUES (1,'C','123.456','E1','U','123.456',REPEAT('Unicode 😀 ',10000),0,'request','pending','1970-01-01 00:00:00.001','1970-01-01 00:00:00.001','1970-01-01 00:00:00.001'),(2,'C','123.456','E2','U','123.456','second app',0,'request2','pending','1970-01-01 00:00:00.001','1970-01-01 00:00:00.001','1970-01-01 00:00:00.001')"
[ "$(sql 'SELECT CHAR_LENGTH(prompt_text)>65535 FROM gateway_job WHERE id=1')" = 1 ]
[ "$(sql "SELECT COUNT(*) FROM gateway_job WHERE gateway_job_kind='prompt'")" = 2 ]
reject "UPDATE gateway_job SET slack_event_id='E1' WHERE id=2" 'global event identity across integration assignments'
reject "UPDATE gateway_job SET conversation_binding_id=99999 WHERE id=1" 'binding foreign key'
other_binding=$(sql "SELECT id FROM conversation_binding WHERE integration_id=2")
# Single-column FKs check existence; cross-scope invariants belong to typed workflow.
sql "UPDATE gateway_job SET conversation_binding_id=$other_binding WHERE id=1"
sql "UPDATE gateway_job SET conversation_binding_id=NULL WHERE id=1"
reject "UPDATE gateway_job SET integration_id=99999 WHERE id=1" 'integration foreign key'
sql "UPDATE gateway_job SET gateway_request_id=REPEAT('r',255) WHERE id=1"
[ "$(sql 'SELECT CHAR_LENGTH(gateway_request_id) FROM gateway_job WHERE id=1')" = 255 ]
reject "UPDATE gateway_job SET gateway_request_id=REPEAT('r',256) WHERE id=1" 'request identifier bound'
# No MySQL CHECKs: typed runtime writes own flag semantics.
sql "UPDATE gateway_job SET prompt_has_attachments=2 WHERE id=1"
[ "$(sql 'SELECT prompt_has_attachments FROM gateway_job WHERE id=1')" = 2 ]
sql "UPDATE gateway_job SET prompt_has_attachments=0 WHERE id=1"
sql "INSERT INTO slack_outgoing_message(job_id,slack_message_index,slack_message_text,slack_delivery_state,created_at,updated_at) VALUES(1,0,REPEAT('😀',12000),'pending','1970-01-01 00:00:00.001','1970-01-01 00:00:00.001')"
[ "$(sql 'SELECT OCTET_LENGTH(slack_message_text) FROM slack_outgoing_message WHERE id=1')" = 48000 ]
[ "$(sql 'SELECT slack_message_kind FROM slack_outgoing_message WHERE id=1')" = response ]
sql "INSERT INTO slack_outgoing_message(job_id,slack_message_index,slack_message_text,slack_message_kind,slack_delivery_state,created_at,updated_at) VALUES (1,1,'Configuration changed','integration_notice','pending','1970-01-01 00:00:00.001','1970-01-01 00:00:00.001')"
reject "UPDATE slack_outgoing_message SET job_id=99999 WHERE id=1" 'outbox parent foreign key'
reject "INSERT INTO slack_delivery_resolution(outgoing_message_id,resolution_action,duplicate_delivery_risk_accepted,created_at) VALUES(99999,'retry',1,'1970-01-01 00:00:00.001')" 'delivery foreign key'

sql "INSERT INTO slack_agent_session_publication(initial_integration_id,slack_channel_id,slack_thread_root_message_id,latest_status_job_id,status_source_job_id,slack_initiator_user_id,updated_at,created_at) VALUES (1,'C','123.456',1,1,'U','1970-01-01 00:00:00.001','1970-01-01 00:00:00.001'),(2,'C','123.456',2,2,'U','1970-01-01 00:00:00.001','1970-01-01 00:00:00.001')"
[ "$(sql 'SELECT COUNT(*) FROM slack_agent_session_publication')" = 2 ]
reject "UPDATE slack_agent_session_publication SET status_source_job_id=99999 WHERE initial_integration_id=1" 'session source foreign key'
sql "UPDATE slack_agent_session_publication SET status_source_job_id=2 WHERE initial_integration_id=1"
sql "UPDATE slack_agent_session_publication SET status_source_job_id=1 WHERE initial_integration_id=1"
[ "$(sql 'SELECT COUNT(DISTINCT id)=COUNT(*) AND MIN(id)>0 FROM slack_agent_session_publication')" = 1 ]
reject "INSERT INTO slack_agent_session_publication(initial_integration_id,slack_channel_id,slack_thread_root_message_id,latest_status_job_id,status_source_job_id,slack_initiator_user_id,updated_at,created_at) VALUES (1,'C','123.456',1,1,'U','1970-01-01 00:00:00.001','1970-01-01 00:00:00.001')" 'one publication per original assignment thread'

# Authentication rows and delivery audit records must also survive reapplication.
sql "INSERT INTO backend_user_session(integration_id,slack_user_id,slack_user_display_name,backend_principal_id,session_value,session_state,session_revision,created_at,updated_at) VALUES (1,'U','Fixture User','principal','synthetic-native-session','ready',3,'1970-01-01 00:00:00.001','1970-01-01 00:00:00.001')"
sql "INSERT INTO backend_login_attempt(backend_user_session_id,job_id,session_revision,login_ticket_hash,oauth_state_hash,browser_binding_hash,login_state,expires_at,created_at,updated_at) VALUES (1,1,2,REPEAT('a',64),REPEAT('b',64),REPEAT('c',64),'failed','1970-01-01 00:10:00.001','1970-01-01 00:00:00.001','1970-01-01 00:00:00.001')"
sql "INSERT INTO slack_delivery_resolution(outgoing_message_id,resolution_action,duplicate_delivery_risk_accepted,created_at) VALUES (1,'retry',1,'1970-01-01 00:00:00.001')"

# Canonical version 7 is already complete. Reapplication must preserve its rows,
# explicit IDs, counters and indexes without running historical repair steps.
[ "$(docker inspect --format '{{ index .Config.Labels "com.viant.slack-ai-gateway.e2e" }}' "$container")" = schema-test ]
before_reapply=$(business_checksum)
before_auto_increment=$(auto_increment_values)
load_schema
[ "$(sql 'SELECT get_schema_version()')" = 7 ]
assert_runtime_indexes
assert_leaf_cascades
assert_session_value
assert_job_kind
[ "$(business_checksum)" = "$before_reapply" ]
[ "$(auto_increment_values)" = "$before_auto_increment" ]
[ "$(sql "SELECT id=1 AND prompt_text=REPEAT('Unicode 😀 ',10000) AND gateway_request_id=REPEAT('r',255) FROM gateway_job WHERE slack_event_id='E1'")" = 1 ]
[ "$(sql "SELECT id=1 AND slack_message_text=REPEAT('😀',12000) FROM slack_outgoing_message WHERE job_id=1 AND slack_message_index=0")" = 1 ]
[ "$(sql "SELECT id=1 AND backend_principal_id='principal' AND session_value='synthetic-native-session' AND session_revision=3 AND session_state='ready' AND slack_user_display_name='Fixture User' FROM backend_user_session WHERE slack_user_id='U'")" = 1 ]

# Reconstruct only the additive version-one difference in this owned fixture.
# Upgrading restores retention columns/indexes while preserving application data.
sql 'ALTER TABLE conversation_binding DROP INDEX conversation_binding_retention, DROP INDEX conversation_binding_retention_resume, DROP COLUMN retention_delete_started_at, DROP COLUMN retention_deleted_at; ALTER TABLE gateway_job DROP INDEX gateway_job_retention_thread, DROP INDEX gateway_job_retention_binding, DROP INDEX gateway_job_retention_technical; ALTER TABLE slack_outgoing_message DROP INDEX slack_outgoing_message_retention; CALL set_schema_version(1)'
load_schema
[ "$(sql 'SELECT get_schema_version()')" = 7 ]
assert_runtime_indexes
[ "$(business_checksum)" = "$before_reapply" ]
[ "$(auto_increment_values)" = "$before_auto_increment" ]
[ "$(sql "SELECT COUNT(*) FROM conversation_binding WHERE retention_delete_started_at IS NOT NULL OR retention_deleted_at IS NOT NULL")" = 0 ]

# A compatible unversioned layout is adopted through the native baseline path;
# its business rows are retained, including credentials and delivery audit.
sql 'DELETE FROM schema_version'
[ "$(sql 'SELECT get_schema_version()')" = 0 ]
load_schema
[ "$(sql 'SELECT get_schema_version()')" = 7 ]
assert_runtime_indexes
assert_leaf_cascades
assert_session_value
assert_job_kind
[ "$(business_checksum)" = "$before_reapply" ]
[ "$(auto_increment_values)" = "$before_auto_increment" ]

# This script cannot downgrade a future schema or alter its business rows.
sql 'CALL set_schema_version(8)'
load_schema
[ "$(sql 'SELECT get_schema_version()')" = 8 ]
assert_runtime_indexes
assert_leaf_cascades
[ "$(business_checksum)" = "$before_reapply" ]
[ "$(auto_increment_values)" = "$before_auto_increment" ]
sql 'CALL set_schema_version(7)'

# A malformed unversioned table is rejected before creating business tables or
# recording version 1. Existing data and the empty version table are retained.
sql "CREATE DATABASE slack_ai_gateway_incompatible; CREATE TABLE slack_ai_gateway_incompatible.schema_version(version_number INT UNSIGNED PRIMARY KEY); CREATE TABLE slack_ai_gateway_incompatible.gateway_job(id BIGINT PRIMARY KEY,gateway_job_kind VARCHAR(64) NOT NULL DEFAULT 'prompt'); INSERT INTO slack_ai_gateway_incompatible.gateway_job VALUES(101,'sentinel')"
if sed 's/`slack_ai_gateway`/`slack_ai_gateway_incompatible`/g' "$repo_root/script/mysql/schema_versioned.ddl" | docker exec --interactive --env MYSQL_PWD "$container" mysql --host=127.0.0.1 --protocol=tcp --user=root >/dev/null 2>&1; then
  echo 'Expected incompatible unversioned schema rejection' >&2
  exit 1
fi
[ "$(sql 'SELECT COUNT(*) FROM slack_ai_gateway_incompatible.schema_version')" = 0 ]
[ "$(sql "SELECT COUNT(*) FROM slack_ai_gateway_incompatible.gateway_job WHERE id=101 AND gateway_job_kind='sentinel'")" = 1 ]
[ "$(sql "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='slack_ai_gateway_incompatible'")" = 2 ]
echo 'MySQL schema acceptance passed; local fixture was not modified.'
