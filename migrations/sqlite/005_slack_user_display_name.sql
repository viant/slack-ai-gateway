-- Display-only Slack metadata never replaces the immutable Slack user ID.
ALTER TABLE backend_user_session ADD COLUMN slack_user_display_name TEXT NOT NULL DEFAULT '';
