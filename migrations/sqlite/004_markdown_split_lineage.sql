-- Preserve publication rows and their native identities while adding durable
-- ancestry. Roots and historical rows have no parent and split depth zero.
ALTER TABLE slack_outgoing_message ADD COLUMN parent_outgoing_message_id INTEGER NULL;
ALTER TABLE slack_outgoing_message ADD COLUMN markdown_split_depth INTEGER NOT NULL DEFAULT 0;
CREATE INDEX slack_outgoing_message_parent ON slack_outgoing_message(parent_outgoing_message_id);
