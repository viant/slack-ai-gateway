EXISTS(SELECT 1 FROM slack_outgoing_message pending_part
 JOIN slack_outgoing_message earlier ON earlier.id<pending_part.id
 JOIN gateway_job earlier_job ON earlier_job.id=earlier.job_id
 WHERE pending_part.job_id=j.id AND pending_part.slack_message_kind IN ('response','response_truncated') AND pending_part.slack_delivery_state='pending'
 AND earlier_job.integration_id=j.integration_id AND earlier_job.slack_channel_id=j.slack_channel_id
 AND earlier_job.slack_thread_root_message_id=j.slack_thread_root_message_id
 AND earlier.slack_delivery_state IN ('failed','delivery_unknown') AND earlier.slack_message_kind IN ('response','response_truncated')
 AND j.gateway_execution_reason<>'conversation_closed' AND SUBSTR(j.gateway_execution_reason,1,20)<>'conversation_closed:')
