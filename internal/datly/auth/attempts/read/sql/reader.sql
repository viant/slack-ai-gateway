SELECT records.* FROM  (
 SELECT r.* FROM backend_login_attempt r
 JOIN backend_user_session s ON s.id=r.backend_user_session_id
 WHERE s.integration_id=$IntegrationID
 AND 1=1 ${predicate.Builder().CombineAnd($predicate.FilterGroup(0,"AND")).Build("AND")}
 AND ($Mode <> 'live_session' OR r.login_state IN ('pending','starting','redirected','exchanging'))
 ORDER BY r.id DESC
)  records