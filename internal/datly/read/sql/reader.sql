SELECT * FROM  (SELECT j.*,
 EXISTS(SELECT 1 FROM conversation_binding retired
 JOIN integration historical ON historical.id=retired.integration_id
 JOIN integration current_bot ON current_bot.id=j.integration_id
 WHERE historical.slack_app_id=current_bot.slack_app_id AND historical.slack_workspace_id=current_bot.slack_workspace_id
 AND retired.slack_channel_id=j.slack_channel_id AND retired.slack_thread_root_message_id=j.slack_thread_root_message_id
 AND retired.gateway_binding_state='closed') AS retention_context_closed,
 (SELECT integration.slack_app_id FROM integration integration WHERE integration.id=j.integration_id) AS slack_app_id,
 (SELECT integration.slack_workspace_id FROM integration integration WHERE integration.id=j.integration_id) AS slack_workspace_id,
 (SELECT integration.name FROM integration integration WHERE integration.id=j.integration_id) AS integration_name,
 (SELECT integration.active FROM integration integration WHERE integration.id=j.integration_id) AS integration_active,
 (SELECT integration.backend_principal_id FROM integration integration WHERE integration.id=j.integration_id) AS integration_principal_id,
 (SELECT integration.backend_identity_mode FROM integration integration WHERE integration.id=j.integration_id) AS integration_identity_mode,
 EXISTS(SELECT 1 FROM gateway_job earlier WHERE earlier.integration_id=j.integration_id AND earlier.slack_channel_id=j.slack_channel_id
 AND earlier.slack_thread_root_message_id=j.slack_thread_root_message_id AND earlier.id<>j.id
 AND j.gateway_job_kind='prompt' AND earlier.gateway_job_kind='prompt'
 AND earlier.gateway_execution_state NOT IN ('completed','rejected')
 AND ((earlier.id<j.id AND earlier.gateway_execution_state NOT IN ('completed','rejected'))
 OR earlier.gateway_execution_state IN ('processing','querying','needs_review'))) AS earlier,
 EXISTS(SELECT 1 FROM gateway_job blocked WHERE blocked.integration_id=j.integration_id AND blocked.slack_channel_id=j.slack_channel_id
 AND blocked.slack_thread_root_message_id=j.slack_thread_root_message_id AND blocked.id<>j.id
 AND j.gateway_job_kind='prompt' AND blocked.gateway_job_kind='prompt' AND blocked.gateway_execution_state='needs_review') AS blocked,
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
 AS delivery_blocked
FROM gateway_job j
#if($Mode == "claim_elicitation")
WHERE j.id=(SELECT e.job_id FROM gateway_elicitation e JOIN gateway_job owner_job ON owner_job.id=e.job_id
 WHERE owner_job.integration_id=$IntegrationID AND owner_job.gateway_execution_state IN ('processing','querying')
 AND EXISTS(SELECT 1 FROM integration active_i WHERE active_i.id=owner_job.integration_id AND active_i.active=1)
 AND EXISTS(SELECT 1 FROM conversation_binding binding WHERE binding.id=owner_job.conversation_binding_id
  AND binding.gateway_binding_state='ready' AND binding.retention_delete_started_at IS NULL)
 AND owner_job.backend_submission_started_at IS NOT NULL AND e.elicitation_state IN ('staged','pending')
 AND (e.next_attempt_at IS NULL OR e.next_attempt_at<=$Now)
 #if($PhysicalThread)
 AND owner_job.slack_channel_id=$ChannelID AND owner_job.slack_thread_root_message_id=$SlackThreadRootMessageID
 AND EXISTS(SELECT 1 FROM integration owner_i WHERE owner_i.id=owner_job.integration_id AND owner_i.slack_app_id=$AppID AND owner_i.slack_workspace_id=$WorkspaceID)
 #end
 ORDER BY e.id LIMIT 1)
#if($PhysicalThread)
 AND j.slack_channel_id=$ChannelID AND j.slack_thread_root_message_id=$SlackThreadRootMessageID
 AND EXISTS (SELECT 1 FROM integration thread_integration WHERE thread_integration.id=j.integration_id
  AND thread_integration.slack_app_id=$AppID AND thread_integration.slack_workspace_id=$WorkspaceID)
#end

AND (j.conversation_binding_id IS NULL OR NOT EXISTS (
 SELECT 1 FROM conversation_binding retired JOIN integration retired_owner ON retired_owner.id=retired.integration_id
 JOIN integration source_owner ON source_owner.id=j.integration_id
 WHERE retired_owner.slack_app_id=source_owner.slack_app_id AND retired_owner.slack_workspace_id=source_owner.slack_workspace_id
 AND retired.slack_channel_id=j.slack_channel_id AND retired.slack_thread_root_message_id=j.slack_thread_root_message_id
 AND retired.retention_delete_started_at IS NOT NULL))

ORDER BY j.id LIMIT 1
#elseif(($Mode == "claim") || ($Mode == "claim_account"))
WHERE j.id = (
 SELECT eligible.id FROM (
  SELECT candidate.id FROM gateway_job candidate
  WHERE candidate.integration_id=$IntegrationID
   AND EXISTS (SELECT 1 FROM integration integration WHERE integration.id=candidate.integration_id AND integration.active=1)
   #if($PhysicalThread)
   AND candidate.slack_channel_id=$ChannelID AND candidate.slack_thread_root_message_id=$SlackThreadRootMessageID
   AND EXISTS (SELECT 1 FROM integration thread_integration WHERE thread_integration.id=candidate.integration_id
    AND thread_integration.slack_app_id=$AppID AND thread_integration.slack_workspace_id=$WorkspaceID)
   #end
#if($Mode == "claim_account")
   AND candidate.gateway_job_kind IN ('account_login','account_logout','account_status','account_invalid')
AND candidate.gateway_execution_state='pending'
AND (candidate.gateway_job_kind NOT IN ('account_login','account_logout')
 OR NOT EXISTS (SELECT 1 FROM gateway_job earlier_control
  WHERE earlier_control.integration_id=candidate.integration_id
   AND earlier_control.slack_prompt_author_id=candidate.slack_prompt_author_id
   AND earlier_control.gateway_job_kind IN ('account_login','account_logout')
   AND earlier_control.id<candidate.id
   AND earlier_control.gateway_execution_state IN ('pending','processing')))

#else
   AND (candidate.backend_next_poll_at IS NULL OR candidate.backend_next_poll_at <= $Now) AND (candidate.conversation_binding_id IS NULL OR NOT EXISTS (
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

#end
  ORDER BY candidate.id LIMIT 1
 ) eligible
)
#if($PhysicalThread)
 AND j.slack_channel_id=$ChannelID AND j.slack_thread_root_message_id=$SlackThreadRootMessageID
 AND EXISTS (SELECT 1 FROM integration thread_integration WHERE thread_integration.id=j.integration_id
  AND thread_integration.slack_app_id=$AppID AND thread_integration.slack_workspace_id=$WorkspaceID)
#end

#if(($Mode != "key") && ($Mode != "publication"))
AND (j.conversation_binding_id IS NULL OR NOT EXISTS (
 SELECT 1 FROM conversation_binding retired JOIN integration retired_owner ON retired_owner.id=retired.integration_id
 JOIN integration source_owner ON source_owner.id=j.integration_id
 WHERE retired_owner.slack_app_id=source_owner.slack_app_id AND retired_owner.slack_workspace_id=source_owner.slack_workspace_id
 AND retired.slack_channel_id=j.slack_channel_id AND retired.slack_thread_root_message_id=j.slack_thread_root_message_id
 AND retired.retention_delete_started_at IS NOT NULL))

#end
ORDER BY j.id LIMIT 1
#elseif(($Mode == "status") || ($Mode == "backend_status"))
WHERE 1=1
AND (j.conversation_binding_id IS NULL OR NOT EXISTS (
 SELECT 1 FROM conversation_binding retired JOIN integration retired_owner ON retired_owner.id=retired.integration_id
 JOIN integration source_owner ON source_owner.id=j.integration_id
 WHERE retired_owner.slack_app_id=source_owner.slack_app_id AND retired_owner.slack_workspace_id=source_owner.slack_workspace_id
 AND retired.slack_channel_id=j.slack_channel_id AND retired.slack_thread_root_message_id=j.slack_thread_root_message_id
 AND retired.retention_delete_started_at IS NOT NULL))
AND j.gateway_job_kind='prompt'
#if($IntegrationID != 0)
AND (j.integration_id=$IntegrationID OR (
 (j.gateway_execution_reason IN ('integration_changed','integration_removed') OR j.slack_progress_phase IN ('integration_changed','integration_removed'))
 AND EXISTS (SELECT 1 FROM integration historical JOIN integration current_integration
 ON current_integration.slack_app_id=historical.slack_app_id AND current_integration.slack_workspace_id=historical.slack_workspace_id
 WHERE historical.id=j.integration_id AND historical.active=0 AND current_integration.id=$IntegrationID AND current_integration.active=1)))
#end
 AND (j.slack_progress_mode IN ('message','hybrid') OR (j.slack_progress_mode='agent_session' AND j.slack_progress_message_id<>'')
 #if($Mode == "backend_status")
 OR (j.slack_progress_mode='agent_session' AND j.backend_submission_started_at IS NOT NULL AND j.gateway_execution_state IN ('processing','querying'))
 #end
 )
 AND (j.slack_progress_state='ready' OR (j.slack_progress_state='settled' AND j.slack_progress_phase='delivery_uncertain'
 AND NOT EXISTS (SELECT 1 FROM slack_outgoing_message o WHERE o.job_id=j.id AND o.slack_message_kind NOT IN ('delivery_failure_notice','elicitation_notice') AND o.slack_delivery_state IN ('failed','delivery_unknown','abandoned'))
 AND NOT (EXISTS(SELECT 1 FROM slack_outgoing_message pending_part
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
)))
 AND (j.slack_progress_next_attempt_at IS NULL OR j.slack_progress_next_attempt_at <= $Now)
 #if($Mode != "backend_status")
 AND (j.slack_progress_message_id='' OR j.slack_progress_revision>j.slack_progress_sent_revision
  OR j.slack_progress_phase IN ('backend_recovering','backend_blocked')
  OR (j.slack_progress_phase<>'waiting_for_user' AND (j.slack_progress_refresh_at IS NULL OR j.slack_progress_refresh_at <= $Now))
  OR (j.slack_progress_phase='delivery_uncertain' AND NOT EXISTS (SELECT 1 FROM slack_outgoing_message settled_part
   WHERE settled_part.job_id=j.id AND settled_part.slack_message_kind NOT IN ('delivery_failure_notice','elicitation_notice') AND settled_part.slack_delivery_state IN ('failed','delivery_unknown','abandoned'))))
 #end
AND NOT EXISTS (SELECT 1 FROM gateway_job sj
 JOIN integration si ON si.id=sj.integration_id JOIN integration oi ON oi.id=j.integration_id
 WHERE si.slack_app_id=oi.slack_app_id AND si.slack_workspace_id=oi.slack_workspace_id AND sj.slack_progress_rate_limited_until>$Now)
AND NOT EXISTS (SELECT 1 FROM slack_agent_session_publication a JOIN integration ai ON ai.id=a.initial_integration_id
 JOIN integration oi ON oi.id=j.integration_id WHERE ai.slack_app_id=oi.slack_app_id AND ai.slack_workspace_id=oi.slack_workspace_id
 AND a.slack_publication_rate_limited_until>$Now)
#if($PhysicalThread)
 AND j.slack_channel_id=$ChannelID AND j.slack_thread_root_message_id=$SlackThreadRootMessageID
 AND EXISTS (SELECT 1 FROM integration thread_integration WHERE thread_integration.id=j.integration_id
  AND thread_integration.slack_app_id=$AppID AND thread_integration.slack_workspace_id=$WorkspaceID)
#end

ORDER BY CASE WHEN j.gateway_execution_reason IN ('conversation_closed','integration_changed','integration_removed')
 OR SUBSTR(j.gateway_execution_reason,1,20)='conversation_closed:'
 OR j.slack_progress_phase IN ('conversation_closed','integration_changed','integration_removed') THEN 0 ELSE 1 END,
 j.slack_progress_last_sent_at,j.id

#elseif($Mode == "recover_status")
WHERE 1=1
#if($IntegrationID != 0)
AND j.integration_id=$IntegrationID
#end
 AND j.gateway_job_kind='prompt'
 AND (j.slack_progress_state='sending' OR (j.gateway_execution_state='completed' AND j.slack_progress_state='settled'
  AND j.slack_progress_phase='delivering' AND j.slack_progress_reason='completed_delivery_status_paused'))
#if($PhysicalThread)
 AND j.slack_channel_id=$ChannelID AND j.slack_thread_root_message_id=$SlackThreadRootMessageID
 AND EXISTS (SELECT 1 FROM integration thread_integration WHERE thread_integration.id=j.integration_id
  AND thread_integration.slack_app_id=$AppID AND thread_integration.slack_workspace_id=$WorkspaceID)
#end

#if(($Mode != "key") && ($Mode != "publication"))
AND (j.conversation_binding_id IS NULL OR NOT EXISTS (
 SELECT 1 FROM conversation_binding retired JOIN integration retired_owner ON retired_owner.id=retired.integration_id
 JOIN integration source_owner ON source_owner.id=j.integration_id
 WHERE retired_owner.slack_app_id=source_owner.slack_app_id AND retired_owner.slack_workspace_id=source_owner.slack_workspace_id
 AND retired.slack_channel_id=j.slack_channel_id AND retired.slack_thread_root_message_id=j.slack_thread_root_message_id
 AND retired.retention_delete_started_at IS NOT NULL))

#end
ORDER BY j.id
#elseif($Mode == "recover")
WHERE 1=1
#if($IntegrationID != 0)
AND j.integration_id=$IntegrationID
#end
 AND EXISTS (SELECT 1 FROM integration integration WHERE integration.id=j.integration_id AND integration.active=1)
 AND (j.gateway_execution_state IN ('processing','querying','needs_review')
 OR (j.gateway_execution_state='pending' AND EXISTS (SELECT 1 FROM conversation_binding b
  WHERE b.id=j.conversation_binding_id AND b.gateway_binding_state='closed')))
#if($PhysicalThread)
 AND j.slack_channel_id=$ChannelID AND j.slack_thread_root_message_id=$SlackThreadRootMessageID
 AND EXISTS (SELECT 1 FROM integration thread_integration WHERE thread_integration.id=j.integration_id
  AND thread_integration.slack_app_id=$AppID AND thread_integration.slack_workspace_id=$WorkspaceID)
#end

#if(($Mode != "key") && ($Mode != "publication"))
AND (j.conversation_binding_id IS NULL OR NOT EXISTS (
 SELECT 1 FROM conversation_binding retired JOIN integration retired_owner ON retired_owner.id=retired.integration_id
 JOIN integration source_owner ON source_owner.id=j.integration_id
 WHERE retired_owner.slack_app_id=source_owner.slack_app_id AND retired_owner.slack_workspace_id=source_owner.slack_workspace_id
 AND retired.slack_channel_id=j.slack_channel_id AND retired.slack_thread_root_message_id=j.slack_thread_root_message_id
 AND retired.retention_delete_started_at IS NOT NULL))

#end
ORDER BY j.id
#elseif($Mode == "unstarted")
WHERE j.integration_id=$IntegrationID AND j.gateway_job_kind='prompt' AND j.gateway_execution_state IN ('pending','processing') AND j.backend_submission_started_at IS NULL
AND EXISTS (SELECT 1 FROM integration integration WHERE integration.id=j.integration_id AND integration.active=1)
AND NOT EXISTS (SELECT 1 FROM conversation_binding b WHERE b.id=j.conversation_binding_id AND b.gateway_binding_state IN ('creating','needs_review'))
#if($PhysicalThread)
 AND j.slack_channel_id=$ChannelID AND j.slack_thread_root_message_id=$SlackThreadRootMessageID
 AND EXISTS (SELECT 1 FROM integration thread_integration WHERE thread_integration.id=j.integration_id
  AND thread_integration.slack_app_id=$AppID AND thread_integration.slack_workspace_id=$WorkspaceID)
#end

#if(($Mode != "key") && ($Mode != "publication"))
AND (j.conversation_binding_id IS NULL OR NOT EXISTS (
 SELECT 1 FROM conversation_binding retired JOIN integration retired_owner ON retired_owner.id=retired.integration_id
 JOIN integration source_owner ON source_owner.id=j.integration_id
 WHERE retired_owner.slack_app_id=source_owner.slack_app_id AND retired_owner.slack_workspace_id=source_owner.slack_workspace_id
 AND retired.slack_channel_id=j.slack_channel_id AND retired.slack_thread_root_message_id=j.slack_thread_root_message_id
 AND retired.retention_delete_started_at IS NOT NULL))

#end
ORDER BY j.id
#elseif($Mode == "publication")
WHERE j.id=$ID
 AND EXISTS (SELECT 1 FROM integration integration WHERE integration.id=j.integration_id
  AND integration.slack_app_id=$AppID AND integration.slack_workspace_id=$WorkspaceID)
#if($PhysicalThread)
 AND j.slack_channel_id=$ChannelID AND j.slack_thread_root_message_id=$SlackThreadRootMessageID
 AND EXISTS (SELECT 1 FROM integration thread_integration WHERE thread_integration.id=j.integration_id
  AND thread_integration.slack_app_id=$AppID AND thread_integration.slack_workspace_id=$WorkspaceID)
#end

#if(($Mode != "key") && ($Mode != "publication"))
AND (j.conversation_binding_id IS NULL OR NOT EXISTS (
 SELECT 1 FROM conversation_binding retired JOIN integration retired_owner ON retired_owner.id=retired.integration_id
 JOIN integration source_owner ON source_owner.id=j.integration_id
 WHERE retired_owner.slack_app_id=source_owner.slack_app_id AND retired_owner.slack_workspace_id=source_owner.slack_workspace_id
 AND retired.slack_channel_id=j.slack_channel_id AND retired.slack_thread_root_message_id=j.slack_thread_root_message_id
 AND retired.retention_delete_started_at IS NOT NULL))

#end
ORDER BY j.id
#elseif($Mode == "inactive_bot")
WHERE EXISTS (SELECT 1 FROM integration integration WHERE integration.id=j.integration_id
 AND integration.slack_app_id=$AppID AND integration.slack_workspace_id=$WorkspaceID AND integration.active=0)
#if($PhysicalThread)
 AND j.slack_channel_id=$ChannelID AND j.slack_thread_root_message_id=$SlackThreadRootMessageID
 AND EXISTS (SELECT 1 FROM integration thread_integration WHERE thread_integration.id=j.integration_id
  AND thread_integration.slack_app_id=$AppID AND thread_integration.slack_workspace_id=$WorkspaceID)
#end

#if(($Mode != "key") && ($Mode != "publication"))
AND (j.conversation_binding_id IS NULL OR NOT EXISTS (
 SELECT 1 FROM conversation_binding retired JOIN integration retired_owner ON retired_owner.id=retired.integration_id
 JOIN integration source_owner ON source_owner.id=j.integration_id
 WHERE retired_owner.slack_app_id=source_owner.slack_app_id AND retired_owner.slack_workspace_id=source_owner.slack_workspace_id
 AND retired.slack_channel_id=j.slack_channel_id AND retired.slack_thread_root_message_id=j.slack_thread_root_message_id
 AND retired.retention_delete_started_at IS NOT NULL))

#end
ORDER BY j.id
#elseif($Mode == "progress_dependencies")
WHERE j.slack_channel_id=$ChannelID AND j.slack_thread_root_message_id=$SlackThreadRootMessageID
AND EXISTS (SELECT 1 FROM integration thread_integration WHERE thread_integration.id=j.integration_id
 AND thread_integration.slack_app_id=$AppID AND thread_integration.slack_workspace_id=$WorkspaceID)
AND j.gateway_job_kind='prompt'
AND (j.slack_progress_mode IN ('message','hybrid') OR j.slack_progress_message_id<>'')
AND ((j.slack_progress_state IN ('ready','sending','settled')
 AND (j.gateway_execution_state NOT IN ('completed','rejected') OR j.slack_progress_state IN ('ready','sending')
  OR j.slack_progress_phase='delivery_uncertain' OR (j.gateway_execution_state='completed' AND j.slack_progress_phase='delivering')))
 OR (j.slack_progress_state='failed' AND SUBSTR(j.slack_progress_reason,1,22)='delivery_status_final:'))
#if(($Mode != "key") && ($Mode != "publication"))
AND (j.conversation_binding_id IS NULL OR NOT EXISTS (
 SELECT 1 FROM conversation_binding retired JOIN integration retired_owner ON retired_owner.id=retired.integration_id
 JOIN integration source_owner ON source_owner.id=j.integration_id
 WHERE retired_owner.slack_app_id=source_owner.slack_app_id AND retired_owner.slack_workspace_id=source_owner.slack_workspace_id
 AND retired.slack_channel_id=j.slack_channel_id AND retired.slack_thread_root_message_id=j.slack_thread_root_message_id
 AND retired.retention_delete_started_at IS NOT NULL))

#end
ORDER BY j.id
#elseif($Mode == "thread_unfinished")
WHERE j.slack_channel_id=$ChannelID AND j.slack_thread_root_message_id=$SlackThreadRootMessageID
AND j.gateway_execution_state NOT IN ('completed','rejected')
AND j.gateway_job_kind='prompt'
AND EXISTS (SELECT 1 FROM integration integration WHERE integration.id=j.integration_id
 AND integration.slack_app_id=$AppID AND integration.slack_workspace_id=$WorkspaceID)
#if($PhysicalThread)
 AND j.slack_channel_id=$ChannelID AND j.slack_thread_root_message_id=$SlackThreadRootMessageID
 AND EXISTS (SELECT 1 FROM integration thread_integration WHERE thread_integration.id=j.integration_id
  AND thread_integration.slack_app_id=$AppID AND thread_integration.slack_workspace_id=$WorkspaceID)
#end

#if(($Mode != "key") && ($Mode != "publication"))
AND (j.conversation_binding_id IS NULL OR NOT EXISTS (
 SELECT 1 FROM conversation_binding retired JOIN integration retired_owner ON retired_owner.id=retired.integration_id
 JOIN integration source_owner ON source_owner.id=j.integration_id
 WHERE retired_owner.slack_app_id=source_owner.slack_app_id AND retired_owner.slack_workspace_id=source_owner.slack_workspace_id
 AND retired.slack_channel_id=j.slack_channel_id AND retired.slack_thread_root_message_id=j.slack_thread_root_message_id
 AND retired.retention_delete_started_at IS NOT NULL))

#end
ORDER BY j.id
#elseif($Mode == "physical_thread")
WHERE j.slack_channel_id=$ChannelID AND j.slack_thread_root_message_id=$SlackThreadRootMessageID
AND EXISTS (SELECT 1 FROM integration integration WHERE integration.id=j.integration_id
 AND integration.slack_app_id=$AppID AND integration.slack_workspace_id=$WorkspaceID)
#if($PhysicalThread)
 AND j.slack_channel_id=$ChannelID AND j.slack_thread_root_message_id=$SlackThreadRootMessageID
 AND EXISTS (SELECT 1 FROM integration thread_integration WHERE thread_integration.id=j.integration_id
  AND thread_integration.slack_app_id=$AppID AND thread_integration.slack_workspace_id=$WorkspaceID)
#end

#if(($Mode != "key") && ($Mode != "publication"))
AND (j.conversation_binding_id IS NULL OR NOT EXISTS (
 SELECT 1 FROM conversation_binding retired JOIN integration retired_owner ON retired_owner.id=retired.integration_id
 JOIN integration source_owner ON source_owner.id=j.integration_id
 WHERE retired_owner.slack_app_id=source_owner.slack_app_id AND retired_owner.slack_workspace_id=source_owner.slack_workspace_id
 AND retired.slack_channel_id=j.slack_channel_id AND retired.slack_thread_root_message_id=j.slack_thread_root_message_id
 AND retired.retention_delete_started_at IS NOT NULL))

#end
ORDER BY j.id
#elseif(($Mode == "all") || ($Mode == "termination"))
WHERE 1=1
#if($IntegrationID != 0)
AND j.integration_id=$IntegrationID
#end
#if($IntegrationName != "")
AND EXISTS (SELECT 1 FROM integration integration WHERE integration.id=j.integration_id AND integration.name=$IntegrationName)
#end
#if($PhysicalThread)
 AND j.slack_channel_id=$ChannelID AND j.slack_thread_root_message_id=$SlackThreadRootMessageID
 AND EXISTS (SELECT 1 FROM integration thread_integration WHERE thread_integration.id=j.integration_id
  AND thread_integration.slack_app_id=$AppID AND thread_integration.slack_workspace_id=$WorkspaceID)
#end

#if(($Mode != "key") && ($Mode != "publication"))
AND (j.conversation_binding_id IS NULL OR NOT EXISTS (
 SELECT 1 FROM conversation_binding retired JOIN integration retired_owner ON retired_owner.id=retired.integration_id
 JOIN integration source_owner ON source_owner.id=j.integration_id
 WHERE retired_owner.slack_app_id=source_owner.slack_app_id AND retired_owner.slack_workspace_id=source_owner.slack_workspace_id
 AND retired.slack_channel_id=j.slack_channel_id AND retired.slack_thread_root_message_id=j.slack_thread_root_message_id
 AND retired.retention_delete_started_at IS NOT NULL))

#end
ORDER BY j.id
#elseif($Mode == "key")
WHERE 1=1
#if($IntegrationID != 0)
AND j.integration_id=$IntegrationID
#end
 AND ($ID <> 0 OR $AppID <> '' OR $WorkspaceID <> '' OR $GatewayRequestID <> '')
AND EXISTS (SELECT 1 FROM integration integration WHERE integration.id=j.integration_id
 ${predicate.Builder().CombineAnd($predicate.FilterGroup(1,"AND")).Build("AND")})
${predicate.Builder().CombineAnd($predicate.FilterGroup(0,"AND")).Build("AND")}
#if($PhysicalThread)
 AND j.slack_channel_id=$ChannelID AND j.slack_thread_root_message_id=$SlackThreadRootMessageID
 AND EXISTS (SELECT 1 FROM integration thread_integration WHERE thread_integration.id=j.integration_id
  AND thread_integration.slack_app_id=$AppID AND thread_integration.slack_workspace_id=$WorkspaceID)
#end

#if(($Mode != "key") && ($Mode != "publication"))
AND (j.conversation_binding_id IS NULL OR NOT EXISTS (
 SELECT 1 FROM conversation_binding retired JOIN integration retired_owner ON retired_owner.id=retired.integration_id
 JOIN integration source_owner ON source_owner.id=j.integration_id
 WHERE retired_owner.slack_app_id=source_owner.slack_app_id AND retired_owner.slack_workspace_id=source_owner.slack_workspace_id
 AND retired.slack_channel_id=j.slack_channel_id AND retired.slack_thread_root_message_id=j.slack_thread_root_message_id
 AND retired.retention_delete_started_at IS NOT NULL))

#end
ORDER BY j.id
#else
WHERE 1=0
#end
)  gateway_jobs