-- The migration runner supplies the transaction with foreign keys enabled.
-- Move both delivery-history leaves before dropping their original parent.
CREATE TEMP TABLE gateway_delivery_sequence_005 AS
SELECT name,seq FROM sqlite_sequence WHERE name IN ('slack_outgoing_message','slack_delivery_resolution','slack_delivery_attempt');

CREATE TABLE slack_outgoing_message_005 (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id INTEGER NOT NULL,
    slack_message_index INTEGER NOT NULL,
    slack_message_text TEXT NULL,
    slack_message_kind TEXT NOT NULL DEFAULT 'response' CHECK (slack_message_kind IN ('response','response_truncated','integration_notice','authentication_notice','delivery_failure_notice','elicitation_notice')),
    slack_delivery_state TEXT NOT NULL CHECK (slack_delivery_state IN ('pending', 'sending', 'delivered', 'delivery_unknown', 'failed', 'abandoned', 'skipped')),
    slack_delivery_attempts INTEGER NOT NULL DEFAULT 0,
    slack_delivery_next_attempt_at DATETIME NULL,
    slack_message_id TEXT NOT NULL DEFAULT '',
    created_at DATETIME NOT NULL,
    updated_at DATETIME NOT NULL,
    slack_message_format TEXT NOT NULL DEFAULT 'plain' CHECK (slack_message_format IN ('plain', 'markdown')),
    parent_outgoing_message_id INTEGER NULL,
    markdown_split_depth INTEGER NOT NULL DEFAULT 0,
    slack_message_blocks TEXT NULL,
    UNIQUE (job_id, slack_message_index),
    FOREIGN KEY (job_id) REFERENCES gateway_job(id) ON DELETE CASCADE
);

CREATE TABLE slack_delivery_resolution_005 (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    outgoing_message_id INTEGER NOT NULL,
    resolution_action TEXT NOT NULL CHECK (resolution_action IN ('delivered','retry')),
    slack_message_id TEXT NOT NULL DEFAULT '',
    duplicate_delivery_risk_accepted INTEGER NOT NULL CHECK (duplicate_delivery_risk_accepted IN (0,1)),
    created_at DATETIME NOT NULL,
    FOREIGN KEY (outgoing_message_id) REFERENCES slack_outgoing_message_005(id) ON DELETE CASCADE
);

CREATE TABLE slack_delivery_attempt_005 (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    outgoing_message_id INTEGER NOT NULL,
    attempt_number INTEGER NOT NULL,
    started_at DATETIME NOT NULL,
    finished_at DATETIME NULL,
    outcome TEXT NOT NULL DEFAULT 'started',
    error_code TEXT NOT NULL DEFAULT '',
    error_category TEXT NOT NULL DEFAULT '',
    http_status INTEGER NULL,
    duration_ms INTEGER NULL,
    details TEXT NULL,
    slack_message_id TEXT NOT NULL DEFAULT '',
    operation TEXT NULL,
    stage TEXT NULL,
    error_origin TEXT NULL,
    decision TEXT NULL,
    max_attempts INTEGER NULL,
    retry_after_ms INTEGER NULL,
    next_attempt_at DATETIME NULL,
    payload_kind TEXT NULL,
    payload_format TEXT NULL,
    payload_characters INTEGER NULL,
    payload_bytes INTEGER NULL,
    payload_sha256 TEXT NULL,
    slack_request_id TEXT NULL,
    application_version TEXT NULL,
    FOREIGN KEY (outgoing_message_id) REFERENCES slack_outgoing_message_005(id) ON DELETE CASCADE
);

INSERT INTO slack_outgoing_message_005 (id, job_id, slack_message_index, slack_message_text, slack_message_kind, slack_delivery_state, slack_delivery_attempts, slack_delivery_next_attempt_at, slack_message_id, created_at, updated_at, slack_message_format, parent_outgoing_message_id, markdown_split_depth)
    SELECT id, job_id, slack_message_index, slack_message_text, slack_message_kind, slack_delivery_state, slack_delivery_attempts, slack_delivery_next_attempt_at, slack_message_id, created_at, updated_at, slack_message_format, parent_outgoing_message_id, markdown_split_depth FROM slack_outgoing_message;

INSERT INTO slack_delivery_resolution_005 (id, outgoing_message_id, resolution_action, slack_message_id, duplicate_delivery_risk_accepted, created_at)
    SELECT id, outgoing_message_id, resolution_action, slack_message_id, duplicate_delivery_risk_accepted, created_at FROM slack_delivery_resolution;

INSERT INTO slack_delivery_attempt_005 (id, outgoing_message_id, attempt_number, started_at, finished_at, outcome, error_code, error_category, http_status, duration_ms, details, slack_message_id, operation, stage, error_origin, decision, max_attempts, retry_after_ms, next_attempt_at, payload_kind, payload_format, payload_characters, payload_bytes, payload_sha256, slack_request_id, application_version)
    SELECT id, outgoing_message_id, attempt_number, started_at, finished_at, outcome, error_code, error_category, http_status, duration_ms, details, slack_message_id, operation, stage, error_origin, decision, max_attempts, retry_after_ms, next_attempt_at, payload_kind, payload_format, payload_characters, payload_bytes, payload_sha256, slack_request_id, application_version FROM slack_delivery_attempt;

DROP TABLE slack_delivery_attempt;
DROP TABLE slack_delivery_resolution;
DROP TABLE slack_outgoing_message;
ALTER TABLE slack_outgoing_message_005 RENAME TO slack_outgoing_message;
ALTER TABLE slack_delivery_resolution_005 RENAME TO slack_delivery_resolution;
ALTER TABLE slack_delivery_attempt_005 RENAME TO slack_delivery_attempt;

UPDATE sqlite_sequence SET seq=MAX(seq,COALESCE((
 SELECT previous.seq FROM gateway_delivery_sequence_005 previous WHERE previous.name=sqlite_sequence.name
),seq)) WHERE name IN ('slack_outgoing_message','slack_delivery_resolution','slack_delivery_attempt');
INSERT INTO sqlite_sequence(name,seq)
SELECT previous.name,previous.seq FROM gateway_delivery_sequence_005 previous
WHERE NOT EXISTS (SELECT 1 FROM sqlite_sequence current WHERE current.name=previous.name);
DROP TABLE gateway_delivery_sequence_005;

CREATE INDEX slack_outgoing_message_pending ON slack_outgoing_message(slack_delivery_state, slack_delivery_next_attempt_at, id);
CREATE INDEX slack_outgoing_message_job_state ON slack_outgoing_message(job_id, slack_delivery_state, id);
CREATE INDEX slack_outgoing_message_cooldown ON slack_outgoing_message(slack_delivery_state, slack_delivery_next_attempt_at, job_id);
CREATE INDEX slack_delivery_resolution_outgoing ON slack_delivery_resolution(outgoing_message_id);
CREATE INDEX slack_outgoing_message_retention ON slack_outgoing_message(job_id, id);

CREATE INDEX slack_outgoing_message_parent ON slack_outgoing_message(parent_outgoing_message_id);
CREATE UNIQUE INDEX slack_delivery_attempt_outgoing_attempt ON slack_delivery_attempt(outgoing_message_id, attempt_number);
CREATE INDEX slack_delivery_attempt_error_finished ON slack_delivery_attempt(error_code, finished_at, id);
CREATE INDEX slack_delivery_attempt_request ON slack_delivery_attempt(slack_request_id);

CREATE TABLE gateway_elicitation (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id INTEGER NOT NULL,
    backend_elicitation_id TEXT NOT NULL,
    request_json TEXT NOT NULL,
    schema_hash TEXT NOT NULL,
    elicitation_state TEXT NOT NULL DEFAULT 'waiting' CHECK (elicitation_state IN ('waiting','staged','pending','sending','accepted','resolved','failed','uncertain')),
    response_json TEXT NULL,
    slack_view_id TEXT NOT NULL DEFAULT '',
    slack_view_hash TEXT NOT NULL DEFAULT '',
    claim_count INTEGER NOT NULL DEFAULT 0,
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt_at DATETIME NULL,
    last_error TEXT NOT NULL DEFAULT '',
    invitation_index INTEGER NOT NULL,
    created_at DATETIME NOT NULL,
    updated_at DATETIME NOT NULL,
    FOREIGN KEY (job_id) REFERENCES gateway_job(id) ON DELETE CASCADE
);
CREATE UNIQUE INDEX gateway_elicitation_job_native ON gateway_elicitation(job_id,backend_elicitation_id);
CREATE INDEX gateway_elicitation_pending ON gateway_elicitation(elicitation_state,next_attempt_at,job_id,id);
