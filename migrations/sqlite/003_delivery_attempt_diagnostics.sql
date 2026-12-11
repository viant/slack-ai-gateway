-- Extend existing attempt history without rebuilding its rows or sequence.
-- NULL distinguishes historical or unobserved facts from new observations.
ALTER TABLE slack_delivery_attempt ADD COLUMN operation TEXT NULL;
ALTER TABLE slack_delivery_attempt ADD COLUMN stage TEXT NULL;
ALTER TABLE slack_delivery_attempt ADD COLUMN error_origin TEXT NULL;
ALTER TABLE slack_delivery_attempt ADD COLUMN decision TEXT NULL;
ALTER TABLE slack_delivery_attempt ADD COLUMN max_attempts INTEGER NULL;
ALTER TABLE slack_delivery_attempt ADD COLUMN retry_after_ms INTEGER NULL;
ALTER TABLE slack_delivery_attempt ADD COLUMN next_attempt_at DATETIME NULL;
ALTER TABLE slack_delivery_attempt ADD COLUMN payload_kind TEXT NULL;
ALTER TABLE slack_delivery_attempt ADD COLUMN payload_format TEXT NULL;
ALTER TABLE slack_delivery_attempt ADD COLUMN payload_characters INTEGER NULL;
ALTER TABLE slack_delivery_attempt ADD COLUMN payload_bytes INTEGER NULL;
ALTER TABLE slack_delivery_attempt ADD COLUMN payload_sha256 TEXT NULL;
ALTER TABLE slack_delivery_attempt ADD COLUMN slack_request_id TEXT NULL;
ALTER TABLE slack_delivery_attempt ADD COLUMN application_version TEXT NULL;

CREATE INDEX slack_delivery_attempt_error_finished ON slack_delivery_attempt(error_code, finished_at, id);
CREATE INDEX slack_delivery_attempt_request ON slack_delivery_attempt(slack_request_id);
