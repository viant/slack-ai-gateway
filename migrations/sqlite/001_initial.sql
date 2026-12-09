-- Complete version 1 SQLite baseline for a fresh developer database.
-- Integration assignments and operation scope match MySQL; SQLite retains its native CHECK constraints.
-- Moments use UTC DATETIME normalized to milliseconds; absent/not-yet values use NULL.

CREATE TABLE schema_migrations (
    version INTEGER PRIMARY KEY,
    checksum TEXT NOT NULL,
    applied_at DATETIME NOT NULL
);

CREATE TABLE integration (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL,
    active INTEGER NOT NULL DEFAULT 0 CHECK (active IN (0,1)),
    slack_app_id TEXT NOT NULL,
    slack_workspace_id TEXT NOT NULL,
    backend_type TEXT NOT NULL,
    backend_endpoint TEXT NOT NULL,
    backend_agent_id TEXT NOT NULL DEFAULT '',
    backend_principal_id TEXT NOT NULL,
    backend_identity_mode TEXT NOT NULL DEFAULT 'shared',
    created_at DATETIME NOT NULL,
    updated_at DATETIME NOT NULL
);

CREATE TABLE conversation_binding (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    integration_id INTEGER NOT NULL,
    slack_channel_id TEXT NOT NULL,
    slack_thread_root_message_id TEXT NOT NULL,
    backend_conversation_id TEXT,
    gateway_access_mode TEXT NOT NULL,
    backend_principal_id TEXT NOT NULL,
    gateway_binding_owner_id TEXT NOT NULL,
    gateway_binding_state TEXT NOT NULL CHECK (gateway_binding_state IN ('reserved', 'creating', 'ready', 'needs_review', 'closed')),
    backend_protocol_messages TEXT NOT NULL DEFAULT '[]',
    backend_protocol_state TEXT NOT NULL DEFAULT '{}',
    created_at DATETIME NOT NULL,
    updated_at DATETIME NOT NULL,
    last_activity_at DATETIME NOT NULL,
    closed_at DATETIME NULL,
    retention_delete_started_at DATETIME NULL,
    retention_deleted_at DATETIME NULL,
    UNIQUE (integration_id, slack_channel_id, slack_thread_root_message_id),
    FOREIGN KEY (integration_id) REFERENCES integration(id)
);

CREATE TABLE gateway_job (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    gateway_request_id TEXT NOT NULL UNIQUE,
    gateway_job_kind TEXT NOT NULL DEFAULT 'prompt',
    integration_id INTEGER NOT NULL,
    conversation_binding_id INTEGER,
    slack_event_id TEXT NOT NULL,
    slack_channel_id TEXT NOT NULL,
    slack_conversation_type TEXT NOT NULL DEFAULT 'channel' CHECK (slack_conversation_type IN ('channel', 'direct_message')),
    slack_thread_root_message_id TEXT NOT NULL,
    slack_prompt_message_id TEXT NOT NULL,
    slack_prompt_author_id TEXT NOT NULL,
    prompt_text TEXT NULL,
    prompt_has_attachments INTEGER NOT NULL CHECK (prompt_has_attachments IN (0, 1)),
    gateway_execution_state TEXT NOT NULL CHECK (gateway_execution_state IN ('pending', 'processing', 'querying', 'completed', 'rejected', 'needs_review')),
    gateway_execution_reason TEXT NOT NULL DEFAULT '',
    gateway_execution_outcome TEXT NOT NULL DEFAULT '' CHECK (gateway_execution_outcome IN ('','completed','failed','canceled','not_submitted')),
    gateway_execution_result_text TEXT NULL,
    gateway_execution_claim_count INTEGER NOT NULL DEFAULT 0,
    backend_submission_started_at DATETIME NULL,
    backend_next_poll_at DATETIME NULL,
    backend_poll_attempts INTEGER NOT NULL DEFAULT 0,
    backend_poll_ready INTEGER NOT NULL DEFAULT 0 CHECK (backend_poll_ready IN (0,1)),
    backend_observed_state TEXT NOT NULL DEFAULT '',
    backend_observed_at DATETIME NULL,
    backend_observation_uncertain_since DATETIME NULL,
    slack_progress_mode TEXT NOT NULL DEFAULT 'message' CHECK (slack_progress_mode IN ('message','agent_session','hybrid')),
    slack_progress_message_id TEXT NOT NULL DEFAULT '',
    slack_progress_state TEXT NOT NULL DEFAULT 'ready' CHECK (slack_progress_state IN ('ready','sending','settled','skipped','failed','delivery_unknown')),
    slack_progress_phase TEXT NOT NULL DEFAULT '',
    slack_progress_reason TEXT NOT NULL DEFAULT '',
    slack_progress_revision INTEGER NOT NULL DEFAULT 0,
    slack_progress_sent_revision INTEGER NOT NULL DEFAULT 0,
    slack_progress_attempts INTEGER NOT NULL DEFAULT 0,
    slack_progress_next_attempt_at DATETIME NULL,
    slack_progress_refresh_at DATETIME NULL,
    slack_progress_rate_limited_until DATETIME NULL,
    slack_progress_first_sent_at DATETIME NULL,
    slack_progress_last_sent_at DATETIME NULL,
    created_at DATETIME NOT NULL,
    gateway_execution_updated_at DATETIME NOT NULL,
    gateway_status_updated_at DATETIME NOT NULL,
    gateway_execution_finished_at DATETIME NULL,
    content_purged_at DATETIME NULL,
    UNIQUE (slack_event_id),
    FOREIGN KEY (integration_id) REFERENCES integration(id),
    FOREIGN KEY (conversation_binding_id) REFERENCES conversation_binding(id)
);

CREATE TABLE gateway_job_attachment (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id INTEGER NOT NULL,
    attachment_index INTEGER NOT NULL CHECK (attachment_index >= 0),
    slack_file_id TEXT NOT NULL,
    file_name TEXT NOT NULL,
    mime_type TEXT NOT NULL DEFAULT '',
    size_bytes INTEGER NULL CHECK (size_bytes IS NULL OR size_bytes >= 0),
    upload_state TEXT NOT NULL DEFAULT 'pending' CHECK (upload_state IN ('pending', 'uploading', 'uploaded', 'failed', 'uncertain')),
    upload_reason TEXT NOT NULL DEFAULT '',
    backend_file_id TEXT NULL,
    backend_file_uri TEXT NULL,
    created_at DATETIME NOT NULL,
    updated_at DATETIME NOT NULL,
    FOREIGN KEY (job_id) REFERENCES gateway_job(id) ON DELETE CASCADE
);

CREATE UNIQUE INDEX gateway_job_attachment_job_position ON gateway_job_attachment(job_id, attachment_index);
CREATE UNIQUE INDEX gateway_job_attachment_job_file ON gateway_job_attachment(job_id, slack_file_id);

CREATE TABLE backend_user_session (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    integration_id INTEGER NOT NULL,
    slack_user_id TEXT NOT NULL,
    slack_user_display_name TEXT NOT NULL DEFAULT '',
    backend_principal_id TEXT NOT NULL DEFAULT '',
    session_value TEXT NOT NULL DEFAULT '',
    session_state TEXT NOT NULL DEFAULT 'required',
    session_revision INTEGER NOT NULL DEFAULT 0,
    created_at DATETIME NOT NULL,
    updated_at DATETIME NOT NULL,
    UNIQUE (integration_id, slack_user_id),
    FOREIGN KEY (integration_id) REFERENCES integration(id)
);

CREATE TABLE backend_login_attempt (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    backend_user_session_id INTEGER NOT NULL,
    job_id INTEGER NOT NULL,
    session_revision INTEGER NOT NULL,
    login_ticket_hash TEXT NOT NULL,
    oauth_state_hash TEXT NULL,
    browser_binding_hash TEXT NOT NULL DEFAULT '',
    login_state TEXT NOT NULL,
    expires_at DATETIME NOT NULL,
    created_at DATETIME NOT NULL,
    updated_at DATETIME NOT NULL,
    UNIQUE (login_ticket_hash),
    UNIQUE (oauth_state_hash),
    FOREIGN KEY (backend_user_session_id) REFERENCES backend_user_session(id),
    FOREIGN KEY (job_id) REFERENCES gateway_job(id)
);

CREATE INDEX backend_login_attempt_expiry ON backend_login_attempt(expires_at, id);
CREATE INDEX backend_login_attempt_job ON backend_login_attempt(job_id, id);
CREATE INDEX backend_login_attempt_session ON backend_login_attempt(backend_user_session_id, session_revision, id);

CREATE TABLE slack_outgoing_message (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id INTEGER NOT NULL,
    slack_message_index INTEGER NOT NULL,
    slack_message_text TEXT NULL,
    slack_message_kind TEXT NOT NULL DEFAULT 'response' CHECK (slack_message_kind IN ('response','integration_notice','authentication_notice')),
    slack_delivery_state TEXT NOT NULL CHECK (slack_delivery_state IN ('pending', 'sending', 'delivered', 'delivery_unknown', 'failed')),
    slack_delivery_attempts INTEGER NOT NULL DEFAULT 0,
    slack_delivery_next_attempt_at DATETIME NULL,
    slack_message_id TEXT NOT NULL DEFAULT '',
    created_at DATETIME NOT NULL,
    updated_at DATETIME NOT NULL,
    slack_message_format TEXT NOT NULL DEFAULT 'plain' CHECK (slack_message_format IN ('plain', 'markdown')),
    UNIQUE (job_id, slack_message_index),
    FOREIGN KEY (job_id) REFERENCES gateway_job(id) ON DELETE CASCADE
);

CREATE TABLE slack_delivery_resolution (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    outgoing_message_id INTEGER NOT NULL,
    resolution_action TEXT NOT NULL CHECK (resolution_action IN ('delivered','retry')),
    slack_message_id TEXT NOT NULL DEFAULT '',
    duplicate_delivery_risk_accepted INTEGER NOT NULL CHECK (duplicate_delivery_risk_accepted IN (0,1)),
    created_at DATETIME NOT NULL,
    FOREIGN KEY (outgoing_message_id) REFERENCES slack_outgoing_message(id) ON DELETE CASCADE
);

CREATE TABLE slack_agent_session_publication (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    initial_integration_id INTEGER NOT NULL,
    slack_channel_id TEXT NOT NULL,
    slack_thread_root_message_id TEXT NOT NULL,
    latest_status_job_id INTEGER NOT NULL,
    status_source_job_id INTEGER NOT NULL,
    slack_initiator_user_id TEXT NOT NULL,
    slack_agent_desired_status TEXT NOT NULL DEFAULT 'processing' CHECK (slack_agent_desired_status IN ('processing','active','suspended')),
    slack_agent_observed_status TEXT NOT NULL DEFAULT '',
    slack_session_observed_status TEXT NOT NULL DEFAULT '',
    slack_publication_revision INTEGER NOT NULL DEFAULT 1,
    slack_publication_sent_revision INTEGER NOT NULL DEFAULT 0,
    slack_publication_claimed_revision INTEGER NOT NULL DEFAULT 0,
    slack_publication_state TEXT NOT NULL DEFAULT 'ready' CHECK (slack_publication_state IN ('ready','sending','settled','skipped','failed')),
    slack_publication_attempts INTEGER NOT NULL DEFAULT 0,
    slack_publication_next_attempt_at DATETIME NULL,
    slack_publication_refresh_at DATETIME NULL,
    slack_publication_rate_limited_until DATETIME NULL,
    slack_publication_first_sent_at DATETIME NULL,
    slack_publication_last_sent_at DATETIME NULL,
    slack_publication_reason TEXT NOT NULL DEFAULT '',
    slack_publication_warning TEXT NOT NULL DEFAULT '',
    created_at DATETIME NOT NULL,
    updated_at DATETIME NOT NULL,
    UNIQUE (initial_integration_id, slack_channel_id, slack_thread_root_message_id),
    FOREIGN KEY (initial_integration_id) REFERENCES integration(id),
    FOREIGN KEY (latest_status_job_id) REFERENCES gateway_job(id),
    FOREIGN KEY (status_source_job_id) REFERENCES gateway_job(id)
);

CREATE INDEX integration_name_active ON integration(name, active, id);
CREATE INDEX integration_slack ON integration(slack_app_id, slack_workspace_id, active, id);
CREATE INDEX gateway_job_pending ON gateway_job(integration_id, gateway_execution_state, backend_next_poll_at, id);
CREATE INDEX gateway_job_thread ON gateway_job(integration_id, slack_channel_id, slack_thread_root_message_id, gateway_execution_state, id);
CREATE INDEX slack_outgoing_message_pending ON slack_outgoing_message(slack_delivery_state, slack_delivery_next_attempt_at, id);
CREATE INDEX slack_outgoing_message_job_state ON slack_outgoing_message(job_id, slack_delivery_state, id);
CREATE INDEX slack_outgoing_message_cooldown ON slack_outgoing_message(slack_delivery_state, slack_delivery_next_attempt_at, job_id);
CREATE INDEX gateway_job_progress_due ON gateway_job(slack_progress_state, slack_progress_next_attempt_at, id);
CREATE INDEX gateway_job_progress_cooldown ON gateway_job(slack_progress_rate_limited_until, id);
CREATE INDEX slack_agent_session_publication_due ON slack_agent_session_publication(initial_integration_id, slack_publication_state, slack_publication_next_attempt_at, slack_publication_last_sent_at);

CREATE INDEX gateway_job_retention_content ON gateway_job(content_purged_at, gateway_execution_finished_at, id);
CREATE INDEX gateway_job_binding_finished ON gateway_job(conversation_binding_id, gateway_execution_finished_at, id);
CREATE INDEX conversation_binding_last_activity ON conversation_binding(last_activity_at, id);
CREATE INDEX slack_delivery_resolution_outgoing ON slack_delivery_resolution(outgoing_message_id);
CREATE INDEX slack_agent_session_publication_latest_status_job ON slack_agent_session_publication(latest_status_job_id);
CREATE INDEX slack_agent_session_publication_status_source_job ON slack_agent_session_publication(status_source_job_id);

CREATE INDEX gateway_job_state ON gateway_job(gateway_execution_state, integration_id, id);
CREATE INDEX slack_agent_session_publication_cooldown ON slack_agent_session_publication(slack_publication_rate_limited_until, initial_integration_id, id);
CREATE INDEX conversation_binding_retention ON conversation_binding(integration_id, retention_delete_started_at, last_activity_at, id);
CREATE INDEX conversation_binding_retention_resume ON conversation_binding(retention_deleted_at, retention_delete_started_at, id);
CREATE INDEX gateway_job_retention_thread ON gateway_job(slack_channel_id, slack_thread_root_message_id, integration_id, id);
CREATE INDEX gateway_job_retention_binding ON gateway_job(conversation_binding_id, id);
CREATE INDEX gateway_job_retention_technical ON gateway_job(integration_id, conversation_binding_id, gateway_execution_finished_at, id);
CREATE INDEX slack_outgoing_message_retention ON slack_outgoing_message(job_id, id);
