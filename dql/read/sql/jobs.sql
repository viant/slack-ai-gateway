SELECT j.*,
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
 ${embed:delivery_blocked.sql} AS delivery_blocked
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
${embed:thread_scope.sql}
${embed:retention_scope.sql}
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
   ${embed:account_eligibility.sql}
#else
   AND (candidate.backend_next_poll_at IS NULL OR candidate.backend_next_poll_at <= $Now) ${embed:query_eligibility.sql}
#end
  ORDER BY candidate.id LIMIT 1
 ) eligible
)
${embed:thread_scope.sql}
#if(($Mode != "key") && ($Mode != "publication"))
${embed:retention_scope.sql}
#end
ORDER BY j.id LIMIT 1
#elseif(($Mode == "status") || ($Mode == "backend_status"))
${embed:status.sql}
#elseif($Mode == "recover_status")
WHERE 1=1
#if($IntegrationID != 0)
AND j.integration_id=$IntegrationID
#end
 AND j.gateway_job_kind='prompt'
 AND (j.slack_progress_state='sending' OR (j.gateway_execution_state='completed' AND j.slack_progress_state='settled'
  AND j.slack_progress_phase='delivering' AND j.slack_progress_reason='completed_delivery_status_paused'))
${embed:thread_scope.sql}
#if(($Mode != "key") && ($Mode != "publication"))
${embed:retention_scope.sql}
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
${embed:thread_scope.sql}
#if(($Mode != "key") && ($Mode != "publication"))
${embed:retention_scope.sql}
#end
ORDER BY j.id
#elseif($Mode == "unstarted")
WHERE j.integration_id=$IntegrationID AND j.gateway_job_kind='prompt' AND j.gateway_execution_state IN ('pending','processing') AND j.backend_submission_started_at IS NULL
AND EXISTS (SELECT 1 FROM integration integration WHERE integration.id=j.integration_id AND integration.active=1)
AND NOT EXISTS (SELECT 1 FROM conversation_binding b WHERE b.id=j.conversation_binding_id AND b.gateway_binding_state IN ('creating','needs_review'))
${embed:thread_scope.sql}
#if(($Mode != "key") && ($Mode != "publication"))
${embed:retention_scope.sql}
#end
ORDER BY j.id
#elseif($Mode == "publication")
WHERE j.id=$ID
 AND EXISTS (SELECT 1 FROM integration integration WHERE integration.id=j.integration_id
  AND integration.slack_app_id=$AppID AND integration.slack_workspace_id=$WorkspaceID)
${embed:thread_scope.sql}
#if(($Mode != "key") && ($Mode != "publication"))
${embed:retention_scope.sql}
#end
ORDER BY j.id
#elseif($Mode == "inactive_bot")
WHERE EXISTS (SELECT 1 FROM integration integration WHERE integration.id=j.integration_id
 AND integration.slack_app_id=$AppID AND integration.slack_workspace_id=$WorkspaceID AND integration.active=0)
${embed:thread_scope.sql}
#if(($Mode != "key") && ($Mode != "publication"))
${embed:retention_scope.sql}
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
${embed:retention_scope.sql}
#end
ORDER BY j.id
#elseif($Mode == "thread_unfinished")
WHERE j.slack_channel_id=$ChannelID AND j.slack_thread_root_message_id=$SlackThreadRootMessageID
AND j.gateway_execution_state NOT IN ('completed','rejected')
AND j.gateway_job_kind='prompt'
AND EXISTS (SELECT 1 FROM integration integration WHERE integration.id=j.integration_id
 AND integration.slack_app_id=$AppID AND integration.slack_workspace_id=$WorkspaceID)
${embed:thread_scope.sql}
#if(($Mode != "key") && ($Mode != "publication"))
${embed:retention_scope.sql}
#end
ORDER BY j.id
#elseif($Mode == "physical_thread")
WHERE j.slack_channel_id=$ChannelID AND j.slack_thread_root_message_id=$SlackThreadRootMessageID
AND EXISTS (SELECT 1 FROM integration integration WHERE integration.id=j.integration_id
 AND integration.slack_app_id=$AppID AND integration.slack_workspace_id=$WorkspaceID)
${embed:thread_scope.sql}
#if(($Mode != "key") && ($Mode != "publication"))
${embed:retention_scope.sql}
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
${embed:thread_scope.sql}
#if(($Mode != "key") && ($Mode != "publication"))
${embed:retention_scope.sql}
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
${embed:thread_scope.sql}
#if(($Mode != "key") && ($Mode != "publication"))
${embed:retention_scope.sql}
#end
ORDER BY j.id
#else
WHERE 1=0
#end
