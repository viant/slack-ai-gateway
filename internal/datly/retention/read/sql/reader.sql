SELECT records.* FROM  (
#if($Mode == "bindings")
SELECT b.id,b.integration_id,i.name AS integration_name,i.slack_app_id,i.slack_workspace_id,b.slack_channel_id,b.slack_thread_root_message_id,b.last_activity_at AS recorded_at,b.retention_delete_started_at AS started_at,b.retention_deleted_at AS deleted_at,(b.id+0) AS binding_id,0 AS job_id,b.gateway_binding_state AS state
FROM conversation_binding b JOIN integration i ON i.id=b.integration_id
WHERE b.id>$AfterID AND i.slack_app_id=$AppID AND i.slack_workspace_id=$WorkspaceID AND b.slack_channel_id=$ChannelID AND b.slack_thread_root_message_id=$RootID
ORDER BY b.id
LIMIT $Limit
#elseif($Mode == "blocked")
SELECT b.id,b.integration_id,i.name AS integration_name,i.slack_app_id,i.slack_workspace_id,b.slack_channel_id,b.slack_thread_root_message_id,b.last_activity_at AS recorded_at,b.retention_delete_started_at AS started_at,b.retention_deleted_at AS deleted_at,(b.id+0) AS binding_id,0 AS job_id,b.gateway_binding_state AS state
FROM conversation_binding b JOIN integration i ON i.id=b.integration_id
WHERE i.slack_app_id=$AppID AND i.slack_workspace_id=$WorkspaceID AND b.slack_channel_id=$ChannelID AND b.slack_thread_root_message_id=$RootID AND b.retention_delete_started_at IS NOT NULL
ORDER BY b.id
LIMIT $Limit
#elseif($Mode == "anchor")
SELECT b.id,b.integration_id,i.name AS integration_name,i.slack_app_id,i.slack_workspace_id,b.slack_channel_id,b.slack_thread_root_message_id,b.last_activity_at AS recorded_at,b.retention_delete_started_at AS started_at,b.retention_deleted_at AS deleted_at,(b.id+0) AS binding_id,0 AS job_id,b.gateway_binding_state AS state
FROM conversation_binding b JOIN integration i ON i.id=b.integration_id
WHERE b.id=$ID
ORDER BY b.id
LIMIT $Limit
#elseif($Mode == "conversation")
SELECT b.id,b.integration_id,i.name AS integration_name,i.slack_app_id,i.slack_workspace_id,b.slack_channel_id,b.slack_thread_root_message_id,b.last_activity_at AS recorded_at,b.retention_delete_started_at AS started_at,b.retention_deleted_at AS deleted_at,(b.id+0) AS binding_id,0 AS job_id,b.gateway_binding_state AS state
FROM conversation_binding b JOIN integration i ON i.id=b.integration_id
WHERE i.name=$Name AND b.retention_delete_started_at IS NULL AND b.last_activity_at<$Cutoff AND (b.last_activity_at>$AfterAt OR (b.last_activity_at=$AfterAt AND b.id>$AfterID))
ORDER BY b.last_activity_at,b.id
LIMIT $Limit
#elseif($Mode == "resume")
SELECT b.id,b.integration_id,i.name AS integration_name,i.slack_app_id,i.slack_workspace_id,b.slack_channel_id,b.slack_thread_root_message_id,b.retention_delete_started_at AS recorded_at,b.retention_delete_started_at AS started_at,b.retention_deleted_at AS deleted_at,(b.id+0) AS binding_id,0 AS job_id,b.gateway_binding_state AS state
FROM conversation_binding b JOIN integration i ON i.id=b.integration_id
WHERE b.retention_deleted_at IS NULL AND b.retention_delete_started_at IS NOT NULL AND (b.retention_delete_started_at>$AfterAt OR (b.retention_delete_started_at=$AfterAt AND b.id>$AfterID))
ORDER BY b.retention_delete_started_at,b.id
LIMIT $Limit
#elseif($Mode == "content")
SELECT j.id,j.integration_id,i.name AS integration_name,i.slack_app_id,i.slack_workspace_id,j.slack_channel_id,j.slack_thread_root_message_id,j.gateway_execution_finished_at AS recorded_at,b.retention_delete_started_at AS started_at,b.retention_deleted_at AS deleted_at,COALESCE(j.conversation_binding_id,0) AS binding_id,(j.id+0) AS job_id,j.gateway_execution_state AS state
FROM gateway_job j JOIN integration i ON i.id=j.integration_id LEFT JOIN conversation_binding b ON b.id=j.conversation_binding_id
WHERE ($JobID=0 OR j.id=$JobID) AND i.name=$Name AND j.content_purged_at IS NULL AND j.gateway_execution_state IN ('completed','rejected') AND j.gateway_execution_finished_at<$Cutoff AND (j.gateway_execution_finished_at>$AfterAt OR (j.gateway_execution_finished_at=$AfterAt AND j.id>$AfterID)) AND j.slack_progress_state NOT IN ('ready','sending','delivery_unknown') AND NOT EXISTS (SELECT 1 FROM slack_outgoing_message o WHERE o.job_id=j.id AND (o.slack_delivery_state NOT IN ('delivered','abandoned','skipped') OR o.updated_at>=$Cutoff)) AND (b.id IS NULL OR b.gateway_binding_state<>'needs_review') AND NOT EXISTS (
 SELECT 1 FROM slack_agent_session_publication p
 WHERE p.latest_status_job_id=j.id
 AND (p.slack_publication_state IN ('ready','sending')
      OR (p.slack_publication_state='settled'
          AND p.slack_publication_revision>p.slack_publication_sent_revision))
) AND NOT EXISTS (
 SELECT 1 FROM slack_agent_session_publication p
 WHERE p.status_source_job_id=j.id
 AND (p.slack_publication_state IN ('ready','sending')
      OR (p.slack_publication_state='settled'
          AND p.slack_publication_revision>p.slack_publication_sent_revision))
)
ORDER BY j.gateway_execution_finished_at,j.id
LIMIT $Limit
#elseif($Mode == "technical")
SELECT j.id,j.integration_id,i.name AS integration_name,i.slack_app_id,i.slack_workspace_id,j.slack_channel_id,j.slack_thread_root_message_id,j.gateway_execution_finished_at AS recorded_at,b.retention_delete_started_at AS started_at,b.retention_deleted_at AS deleted_at,COALESCE(j.conversation_binding_id,0) AS binding_id,(j.id+0) AS job_id,j.gateway_execution_state AS state
FROM gateway_job j JOIN integration i ON i.id=j.integration_id LEFT JOIN conversation_binding b ON b.id=j.conversation_binding_id
WHERE i.name=$Name AND j.conversation_binding_id IS NULL AND j.gateway_execution_state IN ('completed','rejected') AND j.gateway_execution_finished_at<$Cutoff AND (j.gateway_execution_finished_at>$AfterAt OR (j.gateway_execution_finished_at=$AfterAt AND j.id>$AfterID)) AND j.slack_progress_state<>'sending' AND NOT EXISTS (SELECT 1 FROM slack_outgoing_message o WHERE o.job_id=j.id AND o.slack_delivery_state='sending') AND NOT EXISTS (SELECT 1 FROM backend_login_attempt a WHERE a.job_id=j.id AND a.expires_at>$Now) AND NOT EXISTS (SELECT 1 FROM slack_agent_session_publication p WHERE j.id IN (p.latest_status_job_id,p.status_source_job_id) AND (p.slack_publication_state='sending' OR EXISTS (SELECT 1 FROM integration owner WHERE owner.id=p.initial_integration_id AND owner.name<>$Name) OR EXISTS (SELECT 1 FROM gateway_job owned JOIN integration owner ON owner.id=owned.integration_id WHERE owned.id IN (p.latest_status_job_id,p.status_source_job_id) AND owner.name<>$Name) OR EXISTS (SELECT 1 FROM gateway_job k WHERE k.id IN (p.latest_status_job_id,p.status_source_job_id) AND (k.conversation_binding_id IS NOT NULL OR k.gateway_execution_state NOT IN ('completed','rejected') OR k.gateway_execution_finished_at IS NULL OR k.gateway_execution_finished_at>$Cutoff))))
ORDER BY j.gateway_execution_finished_at,j.id
LIMIT $Limit
#elseif($Mode == "technical_job")
SELECT j.id,j.integration_id,i.name AS integration_name,i.slack_app_id,i.slack_workspace_id,j.slack_channel_id,j.slack_thread_root_message_id,j.gateway_execution_finished_at AS recorded_at,b.retention_delete_started_at AS started_at,b.retention_deleted_at AS deleted_at,COALESCE(j.conversation_binding_id,0) AS binding_id,(j.id+0) AS job_id,j.gateway_execution_state AS state
FROM gateway_job j JOIN integration i ON i.id=j.integration_id LEFT JOIN conversation_binding b ON b.id=j.conversation_binding_id
WHERE j.id=$JobID AND j.conversation_binding_id IS NULL AND j.gateway_execution_state IN ('completed','rejected') AND j.slack_progress_state<>'sending' AND NOT EXISTS (SELECT 1 FROM slack_outgoing_message o WHERE o.job_id=j.id AND o.slack_delivery_state='sending') AND NOT EXISTS (SELECT 1 FROM backend_login_attempt a WHERE a.job_id=j.id AND a.expires_at>$Now) AND NOT EXISTS (SELECT 1 FROM slack_agent_session_publication p WHERE j.id IN (p.latest_status_job_id,p.status_source_job_id) AND (p.slack_publication_state='sending' OR EXISTS (SELECT 1 FROM integration owner WHERE owner.id=p.initial_integration_id AND owner.name<>$Name) OR EXISTS (SELECT 1 FROM gateway_job owned JOIN integration owner ON owner.id=owned.integration_id WHERE owned.id IN (p.latest_status_job_id,p.status_source_job_id) AND owner.name<>$Name) OR EXISTS (SELECT 1 FROM gateway_job k WHERE k.id IN (p.latest_status_job_id,p.status_source_job_id) AND (k.conversation_binding_id IS NOT NULL OR k.gateway_execution_state NOT IN ('completed','rejected') OR k.gateway_execution_finished_at IS NULL OR k.gateway_execution_finished_at>$Cutoff))))
ORDER BY j.id
LIMIT $Limit
#elseif($Mode == "job")
SELECT j.id,j.integration_id,i.name AS integration_name,i.slack_app_id,i.slack_workspace_id,j.slack_channel_id,j.slack_thread_root_message_id,j.gateway_execution_finished_at AS recorded_at,b.retention_delete_started_at AS started_at,b.retention_deleted_at AS deleted_at,COALESCE(j.conversation_binding_id,0) AS binding_id,(j.id+0) AS job_id,j.gateway_execution_state AS state
FROM gateway_job j JOIN integration i ON i.id=j.integration_id LEFT JOIN conversation_binding b ON b.id=j.conversation_binding_id
WHERE j.id=$JobID
ORDER BY j.id
LIMIT $Limit
#elseif($Mode == "resolutions")
SELECT r.id,j.integration_id,i.name AS integration_name,i.slack_app_id,i.slack_workspace_id,j.slack_channel_id,j.slack_thread_root_message_id,j.gateway_execution_finished_at AS recorded_at,b.retention_delete_started_at AS started_at,b.retention_deleted_at AS deleted_at,COALESCE(j.conversation_binding_id,0) AS binding_id,(j.id+0) AS job_id,j.gateway_execution_state AS state
FROM gateway_job j JOIN integration i ON i.id=j.integration_id LEFT JOIN conversation_binding b ON b.id=j.conversation_binding_id JOIN slack_outgoing_message o ON o.job_id=j.id JOIN slack_delivery_resolution r ON r.outgoing_message_id=o.id
WHERE i.slack_app_id=$AppID AND i.slack_workspace_id=$WorkspaceID AND j.slack_channel_id=$ChannelID AND j.slack_thread_root_message_id=$RootID AND (($JobID<>0 AND j.id=$JobID) OR ($JobID=0 AND j.conversation_binding_id IS NOT NULL))
ORDER BY r.id
LIMIT $Limit
#elseif($Mode == "delivery_attempts")
SELECT a.id,j.integration_id,i.name AS integration_name,i.slack_app_id,i.slack_workspace_id,j.slack_channel_id,j.slack_thread_root_message_id,j.gateway_execution_finished_at AS recorded_at,b.retention_delete_started_at AS started_at,b.retention_deleted_at AS deleted_at,COALESCE(j.conversation_binding_id,0) AS binding_id,(j.id+0) AS job_id,j.gateway_execution_state AS state
FROM gateway_job j JOIN integration i ON i.id=j.integration_id LEFT JOIN conversation_binding b ON b.id=j.conversation_binding_id JOIN slack_outgoing_message o ON o.job_id=j.id JOIN slack_delivery_attempt a ON a.outgoing_message_id=o.id
WHERE i.slack_app_id=$AppID AND i.slack_workspace_id=$WorkspaceID AND j.slack_channel_id=$ChannelID AND j.slack_thread_root_message_id=$RootID AND (($JobID<>0 AND j.id=$JobID) OR ($JobID=0 AND j.conversation_binding_id IS NOT NULL))
ORDER BY a.id
LIMIT $Limit
#elseif($Mode == "outgoing")
SELECT o.id,j.integration_id,i.name AS integration_name,i.slack_app_id,i.slack_workspace_id,j.slack_channel_id,j.slack_thread_root_message_id,j.gateway_execution_finished_at AS recorded_at,b.retention_delete_started_at AS started_at,b.retention_deleted_at AS deleted_at,COALESCE(j.conversation_binding_id,0) AS binding_id,(j.id+0) AS job_id,j.gateway_execution_state AS state
FROM gateway_job j JOIN integration i ON i.id=j.integration_id LEFT JOIN conversation_binding b ON b.id=j.conversation_binding_id JOIN slack_outgoing_message o ON o.job_id=j.id
WHERE i.slack_app_id=$AppID AND i.slack_workspace_id=$WorkspaceID AND j.slack_channel_id=$ChannelID AND j.slack_thread_root_message_id=$RootID AND (($JobID<>0 AND j.id=$JobID) OR ($JobID=0 AND j.conversation_binding_id IS NOT NULL)) AND NOT EXISTS (SELECT 1 FROM slack_delivery_resolution r WHERE r.outgoing_message_id=o.id) AND NOT EXISTS (SELECT 1 FROM slack_delivery_attempt a WHERE a.outgoing_message_id=o.id)
ORDER BY o.id
LIMIT $Limit
#elseif($Mode == "attempts")
SELECT a.id,j.integration_id,i.name AS integration_name,i.slack_app_id,i.slack_workspace_id,j.slack_channel_id,j.slack_thread_root_message_id,j.gateway_execution_finished_at AS recorded_at,b.retention_delete_started_at AS started_at,b.retention_deleted_at AS deleted_at,COALESCE(j.conversation_binding_id,0) AS binding_id,(j.id+0) AS job_id,j.gateway_execution_state AS state
FROM gateway_job j JOIN integration i ON i.id=j.integration_id LEFT JOIN conversation_binding b ON b.id=j.conversation_binding_id JOIN backend_login_attempt a ON a.job_id=j.id
WHERE i.slack_app_id=$AppID AND i.slack_workspace_id=$WorkspaceID AND j.slack_channel_id=$ChannelID AND j.slack_thread_root_message_id=$RootID AND (($JobID<>0 AND j.id=$JobID) OR ($JobID=0 AND j.conversation_binding_id IS NOT NULL))
ORDER BY a.id
LIMIT $Limit
#elseif($Mode == "elicitations")
SELECT a.id,j.integration_id,i.name AS integration_name,i.slack_app_id,i.slack_workspace_id,j.slack_channel_id,j.slack_thread_root_message_id,j.gateway_execution_finished_at AS recorded_at,b.retention_delete_started_at AS started_at,b.retention_deleted_at AS deleted_at,COALESCE(j.conversation_binding_id,0) AS binding_id,(j.id+0) AS job_id,j.gateway_execution_state AS state
FROM gateway_job j JOIN integration i ON i.id=j.integration_id LEFT JOIN conversation_binding b ON b.id=j.conversation_binding_id JOIN gateway_elicitation a ON a.job_id=j.id
WHERE i.slack_app_id=$AppID AND i.slack_workspace_id=$WorkspaceID AND j.slack_channel_id=$ChannelID AND j.slack_thread_root_message_id=$RootID AND (($JobID<>0 AND j.id=$JobID) OR ($JobID=0 AND j.conversation_binding_id IS NOT NULL))
ORDER BY a.id
LIMIT $Limit
#elseif($Mode == "attachments")
SELECT a.id,j.integration_id,i.name AS integration_name,i.slack_app_id,i.slack_workspace_id,j.slack_channel_id,j.slack_thread_root_message_id,j.gateway_execution_finished_at AS recorded_at,b.retention_delete_started_at AS started_at,b.retention_deleted_at AS deleted_at,COALESCE(j.conversation_binding_id,0) AS binding_id,(j.id+0) AS job_id,j.gateway_execution_state AS state
FROM gateway_job j JOIN integration i ON i.id=j.integration_id LEFT JOIN conversation_binding b ON b.id=j.conversation_binding_id JOIN gateway_job_attachment a ON a.job_id=j.id
WHERE i.slack_app_id=$AppID AND i.slack_workspace_id=$WorkspaceID AND j.slack_channel_id=$ChannelID AND j.slack_thread_root_message_id=$RootID AND (($JobID<>0 AND j.id=$JobID) OR ($JobID=0 AND j.conversation_binding_id IS NOT NULL))
ORDER BY a.id
LIMIT $Limit
#elseif($Mode == "jobs")
SELECT j.id,j.integration_id,i.name AS integration_name,i.slack_app_id,i.slack_workspace_id,j.slack_channel_id,j.slack_thread_root_message_id,j.gateway_execution_finished_at AS recorded_at,b.retention_delete_started_at AS started_at,b.retention_deleted_at AS deleted_at,COALESCE(j.conversation_binding_id,0) AS binding_id,(j.id+0) AS job_id,j.gateway_execution_state AS state
FROM gateway_job j JOIN integration i ON i.id=j.integration_id LEFT JOIN conversation_binding b ON b.id=j.conversation_binding_id
WHERE i.slack_app_id=$AppID AND i.slack_workspace_id=$WorkspaceID AND j.slack_channel_id=$ChannelID AND j.slack_thread_root_message_id=$RootID AND (($JobID<>0 AND j.id=$JobID) OR ($JobID=0 AND j.conversation_binding_id IS NOT NULL)) AND NOT EXISTS (SELECT 1 FROM gateway_elicitation e WHERE e.job_id=j.id) AND NOT EXISTS (SELECT 1 FROM gateway_job_attachment a WHERE a.job_id=j.id) AND NOT EXISTS (SELECT 1 FROM slack_outgoing_message o WHERE o.job_id=j.id) AND NOT EXISTS (SELECT 1 FROM backend_login_attempt a WHERE a.job_id=j.id) AND NOT EXISTS (SELECT 1 FROM slack_agent_session_publication p WHERE p.latest_status_job_id=j.id OR p.status_source_job_id=j.id)
ORDER BY j.id
LIMIT $Limit
#elseif($Mode == "publications")
SELECT p.id,j.integration_id,i.name AS integration_name,i.slack_app_id,i.slack_workspace_id,j.slack_channel_id,j.slack_thread_root_message_id,j.gateway_execution_finished_at AS recorded_at,b.retention_delete_started_at AS started_at,b.retention_deleted_at AS deleted_at,COALESCE(j.conversation_binding_id,0) AS binding_id,(j.id+0) AS job_id,j.gateway_execution_state AS state
FROM gateway_job j JOIN integration i ON i.id=j.integration_id LEFT JOIN conversation_binding b ON b.id=j.conversation_binding_id JOIN slack_agent_session_publication p ON p.status_source_job_id=j.id
WHERE i.slack_app_id=$AppID AND i.slack_workspace_id=$WorkspaceID AND j.slack_channel_id=$ChannelID AND j.slack_thread_root_message_id=$RootID
ORDER BY p.id
LIMIT $Limit
#elseif($Mode == "technical_publications")
SELECT p.id,j.integration_id,i.name AS integration_name,i.slack_app_id,i.slack_workspace_id,j.slack_channel_id,j.slack_thread_root_message_id,j.gateway_execution_finished_at AS recorded_at,b.retention_delete_started_at AS started_at,b.retention_deleted_at AS deleted_at,COALESCE(j.conversation_binding_id,0) AS binding_id,(j.id+0) AS job_id,j.gateway_execution_state AS state
FROM gateway_job j JOIN integration i ON i.id=j.integration_id LEFT JOIN conversation_binding b ON b.id=j.conversation_binding_id JOIN slack_agent_session_publication p ON (p.status_source_job_id=j.id OR p.latest_status_job_id=j.id)
WHERE i.slack_app_id=$AppID AND i.slack_workspace_id=$WorkspaceID AND j.slack_channel_id=$ChannelID AND j.slack_thread_root_message_id=$RootID AND j.id=$JobID AND p.slack_publication_state<>'sending' AND NOT (EXISTS (SELECT 1 FROM integration owner WHERE owner.id=p.initial_integration_id AND owner.name<>$Name) OR EXISTS (SELECT 1 FROM gateway_job owned JOIN integration owner ON owner.id=owned.integration_id WHERE owned.id IN (p.latest_status_job_id,p.status_source_job_id) AND owner.name<>$Name)) AND NOT EXISTS (SELECT 1 FROM gateway_job k WHERE k.id IN (p.latest_status_job_id,p.status_source_job_id) AND (k.conversation_binding_id IS NOT NULL OR k.gateway_execution_state NOT IN ('completed','rejected') OR k.gateway_execution_finished_at IS NULL OR k.gateway_execution_finished_at>$Cutoff))
ORDER BY p.id
LIMIT $Limit
#elseif($Mode == "content_elicitations")
SELECT a.id,j.integration_id,i.name AS integration_name,i.slack_app_id,i.slack_workspace_id,j.slack_channel_id,j.slack_thread_root_message_id,j.gateway_execution_finished_at AS recorded_at,b.retention_delete_started_at AS started_at,b.retention_deleted_at AS deleted_at,COALESCE(j.conversation_binding_id,0) AS binding_id,(j.id+0) AS job_id,j.gateway_execution_state AS state
FROM gateway_job j JOIN integration i ON i.id=j.integration_id LEFT JOIN conversation_binding b ON b.id=j.conversation_binding_id JOIN gateway_elicitation a ON a.job_id=j.id
WHERE j.id=$JobID
ORDER BY a.id
LIMIT $Limit
#elseif($Mode == "content_attachments")
SELECT a.id,j.integration_id,i.name AS integration_name,i.slack_app_id,i.slack_workspace_id,j.slack_channel_id,j.slack_thread_root_message_id,j.gateway_execution_finished_at AS recorded_at,b.retention_delete_started_at AS started_at,b.retention_deleted_at AS deleted_at,COALESCE(j.conversation_binding_id,0) AS binding_id,(j.id+0) AS job_id,j.gateway_execution_state AS state
FROM gateway_job j JOIN integration i ON i.id=j.integration_id LEFT JOIN conversation_binding b ON b.id=j.conversation_binding_id JOIN gateway_job_attachment a ON a.job_id=j.id
WHERE j.id=$JobID
ORDER BY a.id
LIMIT $Limit
#elseif($Mode == "content_attempts")
SELECT a.id,j.integration_id,i.name AS integration_name,i.slack_app_id,i.slack_workspace_id,j.slack_channel_id,j.slack_thread_root_message_id,j.gateway_execution_finished_at AS recorded_at,b.retention_delete_started_at AS started_at,b.retention_deleted_at AS deleted_at,COALESCE(j.conversation_binding_id,0) AS binding_id,(j.id+0) AS job_id,j.gateway_execution_state AS state
FROM gateway_job j JOIN integration i ON i.id=j.integration_id LEFT JOIN conversation_binding b ON b.id=j.conversation_binding_id JOIN slack_outgoing_message o ON o.job_id=j.id JOIN slack_delivery_attempt a ON a.outgoing_message_id=o.id
WHERE j.id=$JobID AND a.details IS NOT NULL
ORDER BY a.id
LIMIT $Limit
#elseif($Mode == "content_parts")
SELECT o.id,j.integration_id,i.name AS integration_name,i.slack_app_id,i.slack_workspace_id,j.slack_channel_id,j.slack_thread_root_message_id,j.gateway_execution_finished_at AS recorded_at,b.retention_delete_started_at AS started_at,b.retention_deleted_at AS deleted_at,COALESCE(j.conversation_binding_id,0) AS binding_id,(j.id+0) AS job_id,j.gateway_execution_state AS state
FROM gateway_job j JOIN integration i ON i.id=j.integration_id LEFT JOIN conversation_binding b ON b.id=j.conversation_binding_id JOIN slack_outgoing_message o ON o.job_id=j.id
WHERE j.id=$JobID AND (o.slack_message_text IS NOT NULL OR o.slack_message_blocks IS NOT NULL)
ORDER BY o.id
LIMIT $Limit
#elseif($Mode == "other_bindings")
SELECT b.id,b.integration_id,i.name AS integration_name,i.slack_app_id,i.slack_workspace_id,b.slack_channel_id,b.slack_thread_root_message_id,b.last_activity_at AS recorded_at,b.retention_delete_started_at AS started_at,b.retention_deleted_at AS deleted_at,(b.id+0) AS binding_id,0 AS job_id,b.gateway_binding_state AS state
FROM conversation_binding b JOIN integration i ON i.id=b.integration_id
WHERE i.slack_app_id=$AppID AND i.slack_workspace_id=$WorkspaceID AND b.slack_channel_id=$ChannelID AND b.slack_thread_root_message_id=$RootID AND b.id<>$ID AND NOT EXISTS (SELECT 1 FROM gateway_job j WHERE j.conversation_binding_id=b.id)
ORDER BY b.id
LIMIT $Limit
#elseif($Mode == "owners")
SELECT i.id,(i.id+0) AS integration_id,i.name AS integration_name,i.slack_app_id,i.slack_workspace_id,$ChannelID AS slack_channel_id,$RootID AS slack_thread_root_message_id,i.created_at AS recorded_at,NULL AS started_at,NULL AS deleted_at,0 AS binding_id,0 AS job_id,'' AS state
FROM integration i
WHERE i.slack_app_id=$AppID AND i.slack_workspace_id=$WorkspaceID AND i.id>$AfterID
AND (EXISTS (SELECT 1 FROM conversation_binding b WHERE b.integration_id=i.id AND b.slack_channel_id=$ChannelID AND b.slack_thread_root_message_id=$RootID)
 OR EXISTS (SELECT 1 FROM slack_agent_session_publication p JOIN integration origin ON origin.id=p.initial_integration_id
 WHERE origin.slack_app_id=$AppID AND origin.slack_workspace_id=$WorkspaceID AND p.slack_channel_id=$ChannelID AND p.slack_thread_root_message_id=$RootID
 AND (p.initial_integration_id=i.id OR EXISTS (SELECT 1 FROM gateway_job j WHERE j.id IN (p.latest_status_job_id,p.status_source_job_id) AND j.integration_id=i.id))))
ORDER BY i.id
LIMIT $Limit
#else
SELECT b.id,b.integration_id,i.name AS integration_name,i.slack_app_id,i.slack_workspace_id,b.slack_channel_id,b.slack_thread_root_message_id,b.last_activity_at AS recorded_at,b.retention_delete_started_at AS started_at,b.retention_deleted_at AS deleted_at,(b.id+0) AS binding_id,0 AS job_id,b.gateway_binding_state AS state
FROM conversation_binding b JOIN integration i ON i.id=b.integration_id WHERE 1=0
#end

)  records