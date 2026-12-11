-- Version 2 extends delivery states and records bounded publication attempts.
-- Rebuild both existing leaves together with foreign_keys enabled throughout.
-- The migration owner supplies the transaction. Copying the resolution child
-- before dropping the old parent preserves its ON DELETE CASCADE history.
CREATE TEMP TABLE gateway_delivery_sequence_040 AS
SELECT name,seq FROM sqlite_sequence WHERE name IN ('slack_outgoing_message','slack_delivery_resolution');

CREATE TABLE slack_outgoing_message_040 (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id INTEGER NOT NULL,
    slack_message_index INTEGER NOT NULL,
    slack_message_text TEXT NULL,
    slack_message_kind TEXT NOT NULL DEFAULT 'response' CHECK (slack_message_kind IN ('response','response_truncated','integration_notice','authentication_notice','delivery_failure_notice')),
    slack_delivery_state TEXT NOT NULL CHECK (slack_delivery_state IN ('pending', 'sending', 'delivered', 'delivery_unknown', 'failed', 'abandoned', 'skipped')),
    slack_delivery_attempts INTEGER NOT NULL DEFAULT 0,
    slack_delivery_next_attempt_at DATETIME NULL,
    slack_message_id TEXT NOT NULL DEFAULT '',
    created_at DATETIME NOT NULL,
    updated_at DATETIME NOT NULL,
    slack_message_format TEXT NOT NULL DEFAULT 'plain' CHECK (slack_message_format IN ('plain', 'markdown')),
    UNIQUE (job_id, slack_message_index),
    FOREIGN KEY (job_id) REFERENCES gateway_job(id) ON DELETE CASCADE
);

INSERT INTO slack_outgoing_message_040(id,job_id,slack_message_index,slack_message_text,slack_message_kind,slack_delivery_state,slack_delivery_attempts,slack_delivery_next_attempt_at,slack_message_id,created_at,updated_at,slack_message_format) SELECT id,job_id,slack_message_index,slack_message_text,slack_message_kind,slack_delivery_state,slack_delivery_attempts,slack_delivery_next_attempt_at,slack_message_id,created_at,updated_at,slack_message_format FROM slack_outgoing_message;

CREATE TABLE slack_delivery_resolution_040 (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    outgoing_message_id INTEGER NOT NULL,
    resolution_action TEXT NOT NULL CHECK (resolution_action IN ('delivered','retry')),
    slack_message_id TEXT NOT NULL DEFAULT '',
    duplicate_delivery_risk_accepted INTEGER NOT NULL CHECK (duplicate_delivery_risk_accepted IN (0,1)),
    created_at DATETIME NOT NULL,
    FOREIGN KEY (outgoing_message_id) REFERENCES slack_outgoing_message_040(id) ON DELETE CASCADE
);

INSERT INTO slack_delivery_resolution_040(id,outgoing_message_id,resolution_action,slack_message_id,duplicate_delivery_risk_accepted,created_at) SELECT id,outgoing_message_id,resolution_action,slack_message_id,duplicate_delivery_risk_accepted,created_at FROM slack_delivery_resolution;

DROP TABLE slack_delivery_resolution;
DROP TABLE slack_outgoing_message;
ALTER TABLE slack_outgoing_message_040 RENAME TO slack_outgoing_message;
ALTER TABLE slack_delivery_resolution_040 RENAME TO slack_delivery_resolution;

UPDATE sqlite_sequence SET seq=MAX(seq,COALESCE((
 SELECT previous.seq FROM gateway_delivery_sequence_040 previous WHERE previous.name=sqlite_sequence.name
),seq)) WHERE name IN ('slack_outgoing_message','slack_delivery_resolution');
INSERT INTO sqlite_sequence(name,seq)
SELECT previous.name,previous.seq FROM gateway_delivery_sequence_040 previous
WHERE NOT EXISTS (SELECT 1 FROM sqlite_sequence current WHERE current.name=previous.name);
DROP TABLE gateway_delivery_sequence_040;

CREATE INDEX slack_outgoing_message_pending ON slack_outgoing_message(slack_delivery_state, slack_delivery_next_attempt_at, id);
CREATE INDEX slack_outgoing_message_job_state ON slack_outgoing_message(job_id, slack_delivery_state, id);
CREATE INDEX slack_outgoing_message_cooldown ON slack_outgoing_message(slack_delivery_state, slack_delivery_next_attempt_at, job_id);
CREATE INDEX slack_delivery_resolution_outgoing ON slack_delivery_resolution(outgoing_message_id);
CREATE INDEX slack_outgoing_message_retention ON slack_outgoing_message(job_id, id);

-- Version 2 adds delivery publication attempt history without changing existing rows.
CREATE TABLE slack_delivery_attempt (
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
    FOREIGN KEY (outgoing_message_id) REFERENCES slack_outgoing_message(id) ON DELETE CASCADE
);

CREATE UNIQUE INDEX slack_delivery_attempt_outgoing_attempt ON slack_delivery_attempt(outgoing_message_id, attempt_number);
