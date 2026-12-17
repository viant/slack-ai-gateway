-- Read-only, MySQL 8 / SQLite. Replace 12345 with the gateway_job.id in BOTH
-- queries. Rows and history must still be within full-retention lifetime.

-- One summary per original part which entered automatic Markdown recovery.
WITH RECURSIVE recovery_tree AS (
    SELECT m.id AS root_id, m.job_id, m.id, m.parent_outgoing_message_id,
           m.markdown_split_depth, m.slack_message_format, m.slack_delivery_state
    FROM slack_outgoing_message m
    WHERE m.job_id = 12345 AND m.parent_outgoing_message_id IS NULL
      AND EXISTS (SELECT 1 FROM slack_delivery_attempt a
                  WHERE a.outgoing_message_id = m.id
                    AND a.decision IN ('markdown_split', 'plain_fallback'))
    UNION ALL
    SELECT p.root_id, m.job_id, m.id, m.parent_outgoing_message_id,
           m.markdown_split_depth, m.slack_message_format, m.slack_delivery_state
    FROM recovery_tree p
    JOIN slack_outgoing_message m
      ON m.parent_outgoing_message_id = p.id AND m.job_id = p.job_id
), classified AS (
    SELECT t.*,
           CASE WHEN EXISTS (SELECT 1 FROM slack_outgoing_message c
                             WHERE c.parent_outgoing_message_id = t.id AND c.job_id = t.job_id)
                THEN 0 ELSE 1 END AS leaf,
           (SELECT COUNT(*) FROM slack_delivery_attempt a
            WHERE a.outgoing_message_id = t.id AND a.decision = 'markdown_split') AS split_events
    FROM recovery_tree t
)
SELECT root_id, MAX(markdown_split_depth) AS maximum_branch_depth,
       SUM(split_events) AS markdown_split_events,
       SUM(leaf) AS leaf_parts,
       SUM(CASE WHEN leaf = 1 AND slack_delivery_state = 'delivered' THEN 1 ELSE 0 END) AS delivered_leaves,
       SUM(CASE WHEN leaf = 1 AND slack_message_format = 'plain' THEN 1 ELSE 0 END) AS plain_leaves,
       CASE WHEN SUM(CASE WHEN id = root_id AND leaf = 1 AND slack_delivery_state = 'skipped' THEN 1 ELSE 0 END) > 0
                 THEN 'lineage_unavailable'
            WHEN SUM(CASE WHEN leaf = 1 AND slack_delivery_state <> 'delivered' THEN 1 ELSE 0 END) > 0
                 THEN 'incomplete'
            WHEN SUM(CASE WHEN leaf = 1 AND slack_message_format = 'plain' THEN 1 ELSE 0 END) > 0
                 THEN 'recovered_with_plain_text'
            ELSE 'recovered_in_markdown' END AS recovery_result
FROM classified
GROUP BY root_id
ORDER BY root_id;

-- Exact ancestry and real attempts. Source rows remain skipped after expansion.
-- A source can have multiple HTTP attempts, so this intentionally returns more
-- than one row per node. Do not count those rows as independent tree nodes.
WITH RECURSIVE recovery_tree AS (
    SELECT m.id AS root_id, m.*
    FROM slack_outgoing_message m
    WHERE m.job_id = 12345 AND m.parent_outgoing_message_id IS NULL
      AND EXISTS (SELECT 1 FROM slack_delivery_attempt a
                  WHERE a.outgoing_message_id = m.id
                    AND a.decision IN ('markdown_split', 'plain_fallback'))
    UNION ALL
    SELECT p.root_id, m.*
    FROM recovery_tree p
    JOIN slack_outgoing_message m
      ON m.parent_outgoing_message_id = p.id AND m.job_id = p.job_id
)
SELECT t.root_id, t.id AS outgoing_message_id, t.parent_outgoing_message_id,
       t.markdown_split_depth, t.slack_message_index, t.slack_message_format,
       t.slack_delivery_state, a.attempt_number, a.outcome,
       a.error_code, a.error_category, a.decision, a.slack_request_id, a.details
FROM recovery_tree t
LEFT JOIN slack_delivery_attempt a ON a.outgoing_message_id = t.id
ORDER BY t.root_id, t.slack_message_index, t.id, a.attempt_number;
