SELECT conversation_bindings.* FROM  (
 SELECT b.*,
 (SELECT integration.slack_workspace_id FROM integration integration WHERE integration.id=b.integration_id) AS slack_workspace_id,
 (SELECT integration.slack_app_id FROM integration integration WHERE integration.id=b.integration_id) AS slack_app_id,
 (SELECT integration.name FROM integration integration WHERE integration.id=b.integration_id) AS integration_name,
 (SELECT integration.active FROM integration integration WHERE integration.id=b.integration_id) AS integration_active
 FROM conversation_binding b
 WHERE 1=1
#if(($Mode == "all") || ($State != ""))
AND NOT EXISTS (SELECT 1 FROM integration integration_source JOIN conversation_binding retired ON 1=1 JOIN integration retired_owner ON retired_owner.id=retired.integration_id
 WHERE integration_source.id=b.integration_id AND retired_owner.slack_app_id=integration_source.slack_app_id AND retired_owner.slack_workspace_id=integration_source.slack_workspace_id
 AND retired.slack_channel_id=b.slack_channel_id AND retired.slack_thread_root_message_id=b.slack_thread_root_message_id
 AND retired.retention_delete_started_at IS NOT NULL)
#end
 #if(($IntegrationID != 0) && ($Mode != "physical_thread"))
 AND b.integration_id=$IntegrationID
 #end
 #if($Mode != "all")
 AND ($ID != 0 OR $WorkspaceID != '' OR $State != '')
 #end
 AND EXISTS (SELECT 1 FROM integration integration WHERE integration.id=b.integration_id
  ${predicate.Builder().CombineAnd($predicate.FilterGroup(1,"AND")).Build("AND")})
 ${predicate.Builder().CombineAnd($predicate.FilterGroup(0,"AND")).Build("AND")}
)  conversation_bindings