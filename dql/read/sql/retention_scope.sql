AND (j.conversation_binding_id IS NULL OR NOT EXISTS (
 SELECT 1 FROM conversation_binding retired JOIN integration retired_owner ON retired_owner.id=retired.integration_id
 JOIN integration source_owner ON source_owner.id=j.integration_id
 WHERE retired_owner.slack_app_id=source_owner.slack_app_id AND retired_owner.slack_workspace_id=source_owner.slack_workspace_id
 AND retired.slack_channel_id=j.slack_channel_id AND retired.slack_thread_root_message_id=j.slack_thread_root_message_id
 AND retired.retention_delete_started_at IS NOT NULL))
