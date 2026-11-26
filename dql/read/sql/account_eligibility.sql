AND candidate.gateway_job_kind IN ('account_login','account_logout','account_status','account_invalid')
AND candidate.gateway_execution_state='pending'
AND (candidate.gateway_job_kind NOT IN ('account_login','account_logout')
 OR NOT EXISTS (SELECT 1 FROM gateway_job earlier_control
  WHERE earlier_control.integration_id=candidate.integration_id
   AND earlier_control.slack_prompt_author_id=candidate.slack_prompt_author_id
   AND earlier_control.gateway_job_kind IN ('account_login','account_logout')
   AND earlier_control.id<candidate.id
   AND earlier_control.gateway_execution_state IN ('pending','processing')))
