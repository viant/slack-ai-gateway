SELECT * FROM (SELECT 1 AS snapshot_id,a.id,a.outgoing_message_id,m.job_id,j.integration_id,integration.name AS integration_name,
 integration.slack_workspace_id,j.slack_channel_id,j.slack_thread_root_message_id,
 a.attempt_number,a.started_at,a.finished_at,a.outcome,a.error_code,a.error_category,a.http_status,a.duration_ms,a.details,a.slack_message_id
FROM slack_delivery_attempt a JOIN slack_outgoing_message m ON m.id=a.outgoing_message_id
JOIN gateway_job j ON j.id=m.job_id JOIN integration integration ON integration.id=j.integration_id
WHERE 1=1
#if($IntegrationID != 0)
AND integration.id=$IntegrationID
#end
#if($IntegrationName != "")
AND integration.name=$IntegrationName
#end
ORDER BY a.id DESC
) delivery_attempts