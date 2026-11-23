-- Store the native backend session ID under its neutral physical name.
ALTER TABLE backend_user_session RENAME COLUMN session_ciphertext TO session_value;
