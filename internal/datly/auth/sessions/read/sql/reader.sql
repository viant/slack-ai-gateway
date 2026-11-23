SELECT records.* FROM  (
 SELECT r.* FROM backend_user_session r
 WHERE r.integration_id=$IntegrationID
 AND 1=1 ${predicate.Builder().CombineAnd($predicate.FilterGroup(0,"AND")).Build("AND")}
)  records