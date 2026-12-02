AND (candidate.conversation_binding_id IS NULL OR NOT EXISTS (
 SELECT 1 FROM conversation_binding retired JOIN integration retired_owner ON retired_owner.id=retired.integration_id
 JOIN integration source_owner ON source_owner.id=candidate.integration_id
 WHERE retired_owner.slack_app_id=source_owner.slack_app_id AND retired_owner.slack_workspace_id=source_owner.slack_workspace_id
 AND retired.slack_channel_id=candidate.slack_channel_id AND retired.slack_thread_root_message_id=candidate.slack_thread_root_message_id
 AND retired.retention_delete_started_at IS NOT NULL))
AND candidate.gateway_job_kind='prompt'
AND candidate.gateway_execution_state IN ('pending','querying')
AND (
   (candidate.conversation_binding_id IS NULL AND candidate.gateway_execution_state='pending'
    AND EXISTS (SELECT 1 FROM conversation_binding retired JOIN integration retired_owner ON retired_owner.id=retired.integration_id
     JOIN integration source_owner ON source_owner.id=candidate.integration_id
     WHERE retired_owner.slack_app_id=source_owner.slack_app_id AND retired_owner.slack_workspace_id=source_owner.slack_workspace_id
     AND retired.slack_channel_id=candidate.slack_channel_id AND retired.slack_thread_root_message_id=candidate.slack_thread_root_message_id
     AND retired.retention_delete_started_at IS NOT NULL))
   OR (candidate.gateway_execution_state='querying' AND candidate.backend_poll_ready=1)
   OR (candidate.gateway_execution_state='pending'
    AND NOT EXISTS (SELECT 1 FROM gateway_job active_job WHERE active_job.integration_id=candidate.integration_id
     AND active_job.slack_channel_id=candidate.slack_channel_id AND active_job.slack_thread_root_message_id=candidate.slack_thread_root_message_id
     AND active_job.id<>candidate.id AND active_job.gateway_job_kind='prompt'
     AND active_job.gateway_execution_state IN ('processing','querying','needs_review'))
    AND NOT EXISTS (SELECT 1 FROM gateway_job earlier WHERE earlier.integration_id=candidate.integration_id
     AND earlier.slack_channel_id=candidate.slack_channel_id AND earlier.slack_thread_root_message_id=candidate.slack_thread_root_message_id
     AND earlier.id<candidate.id AND earlier.gateway_job_kind='prompt'
     AND earlier.gateway_execution_state NOT IN ('completed','rejected'))
   ))
