EXISTS(SELECT 1 FROM slack_outgoing_message pending_part
 JOIN slack_outgoing_message earlier ON (
 CASE WHEN earlier.slack_message_kind IN ('response','response_truncated') THEN (SELECT MIN(response_order.id) FROM slack_outgoing_message response_order WHERE response_order.job_id=earlier.job_id AND response_order.slack_message_kind IN ('response','response_truncated')) ELSE earlier.id END,
 CASE WHEN earlier.slack_message_kind IN ('response','response_truncated') THEN earlier.slack_message_index ELSE 0 END, earlier.id
 ) < (
 CASE WHEN pending_part.slack_message_kind IN ('response','response_truncated') THEN (SELECT MIN(response_order.id) FROM slack_outgoing_message response_order WHERE response_order.job_id=pending_part.job_id AND response_order.slack_message_kind IN ('response','response_truncated')) ELSE pending_part.id END,
 CASE WHEN pending_part.slack_message_kind IN ('response','response_truncated') THEN pending_part.slack_message_index ELSE 0 END, pending_part.id)
 JOIN gateway_job earlier_job ON earlier_job.id=earlier.job_id
 WHERE pending_part.job_id=j.id AND pending_part.slack_message_kind IN ('response','response_truncated') AND pending_part.slack_delivery_state='pending'
 AND earlier_job.integration_id=j.integration_id AND earlier_job.slack_channel_id=j.slack_channel_id
 AND earlier_job.slack_thread_root_message_id=j.slack_thread_root_message_id
 AND earlier.slack_delivery_state IN ('failed','delivery_unknown') AND earlier.slack_message_kind IN ('response','response_truncated')
 AND j.gateway_execution_reason<>'conversation_closed' AND SUBSTR(j.gateway_execution_reason,1,20)<>'conversation_closed:')
