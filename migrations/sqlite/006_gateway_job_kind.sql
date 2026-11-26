-- Existing messages remain prompts; only newly classified jobs are controls.
ALTER TABLE gateway_job ADD COLUMN gateway_job_kind TEXT NOT NULL DEFAULT 'prompt';

-- Session/revision lookup also serves newest-first reads through this key.
CREATE INDEX backend_login_attempt_session
    ON backend_login_attempt(backend_user_session_id,session_revision,id);
