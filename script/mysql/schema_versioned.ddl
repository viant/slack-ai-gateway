-- MySQL 8.0.16+ schema for slack-ai-gateway.
-- Version 1 contains the complete initial schema.
-- Apply explicitly: the gateway never runs this file on startup.
-- Version 0 (empty metadata) bootstraps the baseline; version 1 skips business DDL.
-- Compatible partially created tables are retained by CREATE TABLE IF NOT EXISTS.
-- Future changes append one exact-version transition and set its version last.
-- Binary NO PAD collation preserves case and trailing spaces in external IDs.
-- Persisted moments use UTC DATETIME(3); NULL represents absent/not-yet values.
CREATE DATABASE IF NOT EXISTS `slack_ai_gateway`
    CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;
USE `slack_ai_gateway`;

DELIMITER $$
CREATE TABLE IF NOT EXISTS schema_version (
    version_number INT UNSIGNED NOT NULL PRIMARY KEY
) ENGINE=InnoDB $$

DROP FUNCTION IF EXISTS get_schema_version $$
CREATE FUNCTION get_schema_version() RETURNS INT READS SQL DATA
BEGIN
    DECLARE installed INT DEFAULT 0;
    SELECT COALESCE(MAX(version_number), 0) INTO installed FROM schema_version;
    RETURN installed;
END $$

DROP PROCEDURE IF EXISTS set_schema_version $$
CREATE PROCEDURE set_schema_version(IN requested_version INT)
BEGIN
    DELETE FROM schema_version;
    INSERT INTO schema_version(version_number) VALUES (requested_version);
END $$

DROP PROCEDURE IF EXISTS schema_upgrade_1 $$
CREATE PROCEDURE schema_upgrade_1()
BEGIN
    IF get_schema_version() = 0 THEN
        IF EXISTS (SELECT 1 FROM information_schema.statistics
                   WHERE table_schema=DATABASE() AND table_name='backend_login_attempt'
                     AND index_name='backend_login_attempt_session') AND (
           COALESCE((SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index)
            FROM information_schema.statistics
            WHERE table_schema=DATABASE() AND table_name='backend_login_attempt'
              AND index_name='backend_login_attempt_session'),'') <> 'backend_user_session_id,session_revision,id'
           OR (SELECT COUNT(*) FROM information_schema.statistics
               WHERE table_schema=DATABASE() AND table_name='backend_login_attempt'
                 AND index_name='backend_login_attempt_session' AND non_unique=1
                 AND sub_part IS NULL AND index_type='BTREE' AND collation='A'
                 AND is_visible='YES') <> 3) THEN
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Incompatible gateway login attempt session index';
        END IF;
        IF EXISTS (SELECT 1 FROM information_schema.columns
                   WHERE table_schema=DATABASE() AND table_name='gateway_job'
                     AND column_name='gateway_job_kind') AND
           (SELECT COUNT(*) FROM information_schema.columns
            WHERE table_schema=DATABASE() AND table_name='gateway_job'
              AND column_name='gateway_job_kind' AND data_type='varchar'
              AND character_maximum_length=128 AND is_nullable='NO'
              AND BINARY column_default=BINARY 'prompt') <> 1 THEN
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Incompatible gateway job kind column';
        END IF;
        IF EXISTS (SELECT 1 FROM information_schema.columns
                   WHERE table_schema=DATABASE() AND table_name='backend_user_session'
                     AND column_name='slack_user_display_name') AND
           (SELECT COUNT(*) FROM information_schema.columns
            WHERE table_schema=DATABASE() AND table_name='backend_user_session'
              AND column_name='slack_user_display_name' AND data_type='text' AND is_nullable='NO'
              AND BINARY REPLACE(column_default,CHAR(92),'') IN
                  (BINARY QUOTE(''), BINARY CONCAT('_utf8mb4',QUOTE('')),
                   BINARY CONCAT('_latin1',QUOTE('')))) <> 1 THEN
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Incompatible gateway Slack user display name column';
        END IF;

        CREATE TABLE IF NOT EXISTS integration (
            id BIGINT NOT NULL PRIMARY KEY AUTO_INCREMENT,
            name VARCHAR(128) NOT NULL,
            active TINYINT NOT NULL DEFAULT 0,
            slack_app_id VARCHAR(255) NOT NULL,
            slack_workspace_id VARCHAR(255) NOT NULL,
            backend_type VARCHAR(128) NOT NULL,
            backend_endpoint TEXT NOT NULL,
            backend_agent_id TEXT NOT NULL DEFAULT (''),
            backend_principal_id VARCHAR(255) NOT NULL,
            backend_identity_mode VARCHAR(128) NOT NULL DEFAULT 'shared',
            created_at DATETIME(3) NOT NULL,
            updated_at DATETIME(3) NOT NULL,
            INDEX integration_name_active (name, active, id),
            INDEX integration_slack (slack_app_id, slack_workspace_id, active, id)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

        CREATE TABLE IF NOT EXISTS conversation_binding (
            id BIGINT NOT NULL PRIMARY KEY AUTO_INCREMENT,
            integration_id BIGINT NOT NULL,
            slack_channel_id VARCHAR(255) NOT NULL,
            slack_thread_root_message_id VARCHAR(255) NOT NULL,
            backend_conversation_id TEXT,
            gateway_access_mode VARCHAR(128) NOT NULL,
            backend_principal_id VARCHAR(255) NOT NULL,
            gateway_binding_owner_id VARCHAR(255) NOT NULL,
            gateway_binding_state VARCHAR(128) NOT NULL,
            backend_protocol_messages LONGTEXT NOT NULL DEFAULT ('[]'),
            backend_protocol_state LONGTEXT NOT NULL DEFAULT ('{}'),
            created_at DATETIME(3) NOT NULL,
            updated_at DATETIME(3) NOT NULL,
            last_activity_at DATETIME(3) NOT NULL,
            closed_at DATETIME(3) NULL,
            UNIQUE (integration_id, slack_channel_id, slack_thread_root_message_id),
            FOREIGN KEY (integration_id) REFERENCES integration(id),
            INDEX conversation_binding_last_activity (last_activity_at, id)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

        CREATE TABLE IF NOT EXISTS gateway_job (
            id BIGINT NOT NULL PRIMARY KEY AUTO_INCREMENT,
            gateway_request_id VARCHAR(255) NOT NULL UNIQUE,
            gateway_job_kind VARCHAR(128) NOT NULL DEFAULT 'prompt',
            integration_id BIGINT NOT NULL,
            conversation_binding_id BIGINT,
            slack_event_id VARCHAR(255) NOT NULL,
            slack_channel_id VARCHAR(255) NOT NULL,
            slack_conversation_type VARCHAR(128) NOT NULL DEFAULT 'channel',
            slack_thread_root_message_id VARCHAR(255) NOT NULL,
            slack_prompt_message_id VARCHAR(255) NOT NULL,
            slack_prompt_author_id VARCHAR(255) NOT NULL,
            prompt_text MEDIUMTEXT NULL,
            prompt_has_attachments TINYINT NOT NULL,
            gateway_execution_state VARCHAR(128) NOT NULL,
            gateway_execution_reason VARCHAR(255) NOT NULL DEFAULT '',
            gateway_execution_outcome VARCHAR(128) NOT NULL DEFAULT '',
            gateway_execution_result_text LONGTEXT NULL,
            gateway_execution_claim_count INT NOT NULL DEFAULT 0,
            backend_submission_started_at DATETIME(3) NULL,
            backend_next_poll_at DATETIME(3) NULL,
            backend_poll_attempts INT NOT NULL DEFAULT 0,
            backend_poll_ready TINYINT NOT NULL DEFAULT 0,
            backend_observed_state TEXT NOT NULL DEFAULT (''),
            backend_observed_at DATETIME(3) NULL,
            slack_progress_mode VARCHAR(128) NOT NULL DEFAULT 'message',
            slack_progress_message_id VARCHAR(255) NOT NULL DEFAULT '',
            slack_progress_state VARCHAR(128) NOT NULL DEFAULT 'ready',
            slack_progress_phase TEXT NOT NULL DEFAULT (''),
            slack_progress_reason VARCHAR(255) NOT NULL DEFAULT '',
            slack_progress_revision BIGINT NOT NULL DEFAULT 0,
            slack_progress_sent_revision BIGINT NOT NULL DEFAULT 0,
            slack_progress_attempts INT NOT NULL DEFAULT 0,
            slack_progress_next_attempt_at DATETIME(3) NULL,
            slack_progress_refresh_at DATETIME(3) NULL,
            slack_progress_rate_limited_until DATETIME(3) NULL,
            slack_progress_first_sent_at DATETIME(3) NULL,
            slack_progress_last_sent_at DATETIME(3) NULL,
            created_at DATETIME(3) NOT NULL,
            gateway_execution_updated_at DATETIME(3) NOT NULL,
            gateway_status_updated_at DATETIME(3) NOT NULL,
            gateway_execution_finished_at DATETIME(3) NULL,
            content_purged_at DATETIME(3) NULL,
            backend_observation_uncertain_since DATETIME(3) NULL DEFAULT NULL,
            UNIQUE (slack_event_id),
            FOREIGN KEY (integration_id) REFERENCES integration(id),
            FOREIGN KEY (conversation_binding_id) REFERENCES conversation_binding(id),
            INDEX gateway_job_pending (integration_id, gateway_execution_state, backend_next_poll_at, id),
            INDEX gateway_job_state (gateway_execution_state, integration_id, id),
            INDEX gateway_job_thread (integration_id, slack_channel_id, slack_thread_root_message_id, gateway_execution_state, id),
            INDEX gateway_job_progress_due (slack_progress_state, slack_progress_next_attempt_at, id),
            INDEX gateway_job_progress_cooldown (slack_progress_rate_limited_until, id),
            INDEX gateway_job_retention_content (content_purged_at, gateway_execution_finished_at, id),
            INDEX gateway_job_binding_finished (conversation_binding_id, gateway_execution_finished_at, id)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

        CREATE TABLE IF NOT EXISTS slack_outgoing_message (
            id BIGINT NOT NULL PRIMARY KEY AUTO_INCREMENT,
            job_id BIGINT NOT NULL,
            slack_message_index INT NOT NULL,
            slack_message_text TEXT NULL,
            slack_message_kind VARCHAR(128) NOT NULL DEFAULT 'response',
            slack_delivery_state VARCHAR(128) NOT NULL,
            slack_delivery_attempts INT NOT NULL DEFAULT 0,
            slack_delivery_next_attempt_at DATETIME(3) NULL,
            slack_message_id VARCHAR(255) NOT NULL DEFAULT '',
            created_at DATETIME(3) NOT NULL,
            updated_at DATETIME(3) NOT NULL,
            slack_message_format VARCHAR(128) NOT NULL DEFAULT 'plain',
            UNIQUE (job_id, slack_message_index),
            FOREIGN KEY (job_id) REFERENCES gateway_job(id) ON DELETE CASCADE,
            INDEX slack_outgoing_message_pending (slack_delivery_state, slack_delivery_next_attempt_at, id),
            INDEX slack_outgoing_message_job_state (job_id, slack_delivery_state, id),
            INDEX slack_outgoing_message_cooldown (slack_delivery_state, slack_delivery_next_attempt_at, job_id)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

        CREATE TABLE IF NOT EXISTS slack_delivery_resolution (
            id BIGINT NOT NULL PRIMARY KEY AUTO_INCREMENT,
            outgoing_message_id BIGINT NOT NULL,
            resolution_action VARCHAR(128) NOT NULL,
            slack_message_id VARCHAR(255) NOT NULL DEFAULT '',
            duplicate_delivery_risk_accepted TINYINT NOT NULL,
            created_at DATETIME(3) NOT NULL,
            FOREIGN KEY (outgoing_message_id) REFERENCES slack_outgoing_message(id) ON DELETE CASCADE,
            INDEX slack_delivery_resolution_outgoing (outgoing_message_id)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT='Append-only delivery resolution audit';

        CREATE TABLE IF NOT EXISTS slack_agent_session_publication (
            id BIGINT NOT NULL PRIMARY KEY AUTO_INCREMENT,
            initial_integration_id BIGINT NOT NULL,
            slack_channel_id VARCHAR(255) NOT NULL,
            slack_thread_root_message_id VARCHAR(255) NOT NULL,
            latest_status_job_id BIGINT NOT NULL,
            status_source_job_id BIGINT NOT NULL,
            slack_initiator_user_id VARCHAR(255) NOT NULL,
            slack_agent_desired_status VARCHAR(128) NOT NULL DEFAULT 'processing',
            slack_agent_observed_status VARCHAR(128) NOT NULL DEFAULT '',
            slack_session_observed_status VARCHAR(128) NOT NULL DEFAULT '',
            slack_publication_revision BIGINT NOT NULL DEFAULT 1,
            slack_publication_sent_revision BIGINT NOT NULL DEFAULT 0,
            slack_publication_claimed_revision BIGINT NOT NULL DEFAULT 0,
            slack_publication_state VARCHAR(128) NOT NULL DEFAULT 'ready',
            slack_publication_attempts INT NOT NULL DEFAULT 0,
            slack_publication_next_attempt_at DATETIME(3) NULL,
            slack_publication_refresh_at DATETIME(3) NULL,
            slack_publication_rate_limited_until DATETIME(3) NULL,
            slack_publication_first_sent_at DATETIME(3) NULL,
            slack_publication_last_sent_at DATETIME(3) NULL,
            slack_publication_reason VARCHAR(255) NOT NULL DEFAULT '',
            slack_publication_warning TEXT NOT NULL DEFAULT (''),
            created_at DATETIME(3) NOT NULL,
            updated_at DATETIME(3) NOT NULL,
            UNIQUE (initial_integration_id, slack_channel_id, slack_thread_root_message_id),
            FOREIGN KEY (initial_integration_id) REFERENCES integration(id),
            FOREIGN KEY (latest_status_job_id) REFERENCES gateway_job(id),
            FOREIGN KEY (status_source_job_id) REFERENCES gateway_job(id),
            INDEX slack_agent_session_publication_due (initial_integration_id, slack_publication_state, slack_publication_next_attempt_at, slack_publication_last_sent_at),
            INDEX slack_agent_session_publication_cooldown (slack_publication_rate_limited_until, initial_integration_id, id),
            INDEX slack_agent_session_publication_latest_status_job (latest_status_job_id),
            INDEX slack_agent_session_publication_status_source_job (status_source_job_id)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

        CREATE TABLE IF NOT EXISTS backend_user_session (
            id BIGINT NOT NULL PRIMARY KEY AUTO_INCREMENT,
            integration_id BIGINT NOT NULL,
            slack_user_id VARCHAR(255) NOT NULL,
            slack_user_display_name TEXT NOT NULL DEFAULT (''),
            backend_principal_id VARCHAR(255) NOT NULL DEFAULT '',
            session_value LONGTEXT NOT NULL DEFAULT (''),
            session_state VARCHAR(128) NOT NULL DEFAULT 'required',
            session_revision BIGINT NOT NULL DEFAULT 0,
            created_at DATETIME(3) NOT NULL,
            updated_at DATETIME(3) NOT NULL,
            UNIQUE (integration_id, slack_user_id),
            FOREIGN KEY (integration_id) REFERENCES integration(id)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

        CREATE TABLE IF NOT EXISTS backend_login_attempt (
            id BIGINT NOT NULL PRIMARY KEY AUTO_INCREMENT,
            backend_user_session_id BIGINT NOT NULL,
            job_id BIGINT NOT NULL,
            session_revision BIGINT NOT NULL,
            login_ticket_hash VARCHAR(64) NOT NULL,
            oauth_state_hash VARCHAR(64) NULL,
            browser_binding_hash VARCHAR(64) NOT NULL DEFAULT '',
            login_state VARCHAR(128) NOT NULL,
            expires_at DATETIME(3) NOT NULL,
            created_at DATETIME(3) NOT NULL,
            updated_at DATETIME(3) NOT NULL,
            UNIQUE (login_ticket_hash),
            UNIQUE (oauth_state_hash),
            FOREIGN KEY (backend_user_session_id) REFERENCES backend_user_session(id),
            FOREIGN KEY (job_id) REFERENCES gateway_job(id),
            INDEX backend_login_attempt_expiry (expires_at, id),
            INDEX backend_login_attempt_session (backend_user_session_id, session_revision, id)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

        IF (
            (SELECT COUNT(*) FROM information_schema.columns
             WHERE table_schema=DATABASE() AND table_name='integration'
               AND column_name IN ('name','active','slack_app_id','slack_workspace_id','backend_endpoint','backend_identity_mode')) <> 6
            OR (SELECT COUNT(*) FROM information_schema.columns
                WHERE table_schema=DATABASE() AND table_name='gateway_job'
                  AND column_name IN ('gateway_request_id','backend_submission_started_at','slack_prompt_message_id','slack_progress_mode','gateway_status_updated_at','gateway_execution_finished_at','content_purged_at','backend_observation_uncertain_since')) <> 8
            OR (SELECT COUNT(*) FROM information_schema.columns
                WHERE table_schema=DATABASE() AND table_name='gateway_job'
                  AND column_name='backend_observation_uncertain_since' AND data_type='datetime' AND datetime_precision=3 AND is_nullable='YES') <> 1
            OR (SELECT COUNT(*) FROM information_schema.columns
                WHERE table_schema=DATABASE() AND table_name='conversation_binding'
                  AND column_name IN ('last_activity_at','closed_at')) <> 2
            OR (SELECT COUNT(*) FROM information_schema.columns
                WHERE table_schema=DATABASE() AND table_name='integration' AND column_name='created_at'
                  AND data_type='datetime' AND datetime_precision=3) <> 1
            OR (SELECT COUNT(*) FROM information_schema.columns
                WHERE table_schema=DATABASE() AND table_name IN ('integration','conversation_binding','gateway_job','slack_outgoing_message','slack_delivery_resolution','slack_agent_session_publication')
                  AND ((column_name='gateway_request_id' AND character_maximum_length=255)
                    OR (column_name IN ('slack_thread_root_message_id','slack_prompt_message_id','slack_progress_message_id','slack_message_id') AND character_maximum_length=255)
                    OR (column_name IN ('backend_type','gateway_access_mode','gateway_binding_state','slack_conversation_type','gateway_execution_state','gateway_execution_outcome','slack_progress_mode','slack_progress_state','slack_message_kind','slack_delivery_state','slack_message_format','resolution_action','slack_agent_desired_status','slack_agent_observed_status','slack_session_observed_status','slack_publication_state') AND character_maximum_length=128))) <> 24
        ) THEN
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Incompatible gateway schema; update its definition explicitly';
        END IF;
        IF (SELECT COUNT(*) FROM information_schema.columns
            WHERE table_schema=DATABASE() AND table_name='backend_user_session'
              AND column_name IN ('session_value','slack_user_display_name')) <> 2
           OR (SELECT COUNT(*) FROM information_schema.statistics
               WHERE table_schema=DATABASE() AND (
                 (table_name='gateway_job' AND index_name='gateway_job_state')
                 OR (table_name='slack_agent_session_publication' AND index_name='slack_agent_session_publication_cooldown')
                 OR (table_name='backend_login_attempt' AND index_name='backend_login_attempt_session'))) <> 9 THEN
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Incompatible gateway schema; incomplete version-one baseline';
        END IF;
        CALL set_schema_version(1);
    END IF;
END $$
CALL schema_upgrade_1() $$
DROP PROCEDURE schema_upgrade_1 $$

DROP PROCEDURE IF EXISTS schema_upgrade_2 $$
CREATE PROCEDURE schema_upgrade_2()
BEGIN
    IF get_schema_version() = 1 THEN
        IF NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='conversation_binding' AND column_name='retention_delete_started_at') THEN
            ALTER TABLE conversation_binding ADD COLUMN retention_delete_started_at DATETIME(3) NULL;
        END IF;
        IF NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='conversation_binding' AND column_name='retention_deleted_at') THEN
            ALTER TABLE conversation_binding ADD COLUMN retention_deleted_at DATETIME(3) NULL;
        END IF;
        IF NOT EXISTS (SELECT 1 FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='conversation_binding' AND index_name='conversation_binding_retention') THEN
            CREATE INDEX conversation_binding_retention ON conversation_binding(integration_id,retention_delete_started_at,last_activity_at,id);
        END IF;
        IF NOT EXISTS (SELECT 1 FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='conversation_binding' AND index_name='conversation_binding_retention_resume') THEN
            CREATE INDEX conversation_binding_retention_resume ON conversation_binding(retention_deleted_at,retention_delete_started_at,id);
        END IF;
        IF NOT EXISTS (SELECT 1 FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='gateway_job' AND index_name='gateway_job_retention_thread') THEN
            CREATE INDEX gateway_job_retention_thread ON gateway_job(slack_channel_id,slack_thread_root_message_id,integration_id,id);
        END IF;
        IF NOT EXISTS (SELECT 1 FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='gateway_job' AND index_name='gateway_job_retention_binding') THEN
            CREATE INDEX gateway_job_retention_binding ON gateway_job(conversation_binding_id,id);
        END IF;
        IF NOT EXISTS (SELECT 1 FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='gateway_job' AND index_name='gateway_job_retention_technical') THEN
            CREATE INDEX gateway_job_retention_technical ON gateway_job(integration_id,conversation_binding_id,gateway_execution_finished_at,id);
        END IF;
        IF NOT EXISTS (SELECT 1 FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='slack_outgoing_message' AND index_name='slack_outgoing_message_retention') THEN
            CREATE INDEX slack_outgoing_message_retention ON slack_outgoing_message(job_id,id);
        END IF;
        IF (SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='conversation_binding' AND column_name IN ('retention_delete_started_at','retention_deleted_at') AND data_type='datetime' AND datetime_precision=3 AND is_nullable='YES') <> 2 THEN
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Incompatible retention timestamps';
        END IF;
        CALL set_schema_version(2);
    END IF;
END $$
CALL schema_upgrade_2() $$
DROP PROCEDURE schema_upgrade_2 $$

DROP PROCEDURE IF EXISTS schema_upgrade_3 $$
CREATE PROCEDURE schema_upgrade_3()
BEGIN
    IF get_schema_version() = 2 THEN
        CREATE TABLE IF NOT EXISTS gateway_job_attachment (
            id BIGINT NOT NULL PRIMARY KEY AUTO_INCREMENT,
            job_id BIGINT NOT NULL,
            attachment_index INT NOT NULL,
            slack_file_id VARCHAR(255) NOT NULL,
            file_name TEXT NOT NULL,
            mime_type VARCHAR(255) NOT NULL DEFAULT '',
            size_bytes BIGINT NULL,
            upload_state VARCHAR(128) NOT NULL DEFAULT 'pending',
            upload_reason VARCHAR(255) NOT NULL DEFAULT '',
            backend_file_id VARCHAR(255) NULL,
            backend_file_uri TEXT NULL,
            created_at DATETIME(3) NOT NULL,
            updated_at DATETIME(3) NOT NULL,
            UNIQUE KEY gateway_job_attachment_job_position (job_id, attachment_index),
            UNIQUE KEY gateway_job_attachment_job_file (job_id, slack_file_id),
            FOREIGN KEY (job_id) REFERENCES gateway_job(id) ON DELETE CASCADE
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

        IF (SELECT COUNT(*) FROM information_schema.tables
            WHERE table_schema=DATABASE() AND table_name='gateway_job_attachment'
              AND engine='InnoDB' AND table_collation='utf8mb4_0900_bin') <> 1
           OR (SELECT COUNT(*) FROM information_schema.columns
               WHERE table_schema=DATABASE() AND table_name='gateway_job_attachment') <> 13
           OR (SELECT COUNT(*) FROM information_schema.columns
               WHERE table_schema=DATABASE() AND table_name='gateway_job_attachment' AND (
                 (column_name='id' AND data_type='bigint' AND column_type NOT LIKE '%unsigned%'
                  AND is_nullable='NO' AND extra='auto_increment' AND column_default IS NULL)
                 OR (column_name='job_id' AND data_type='bigint' AND column_type NOT LIKE '%unsigned%'
                     AND is_nullable='NO' AND column_default IS NULL)
                 OR (column_name='attachment_index' AND data_type='int' AND column_type NOT LIKE '%unsigned%'
                     AND is_nullable='NO' AND column_default IS NULL)
                 OR (column_name='slack_file_id' AND data_type='varchar' AND character_maximum_length=255
                     AND is_nullable='NO' AND column_default IS NULL)
                 OR (column_name='file_name' AND data_type='text' AND is_nullable='NO' AND column_default IS NULL)
                 OR (column_name IN ('mime_type','upload_reason') AND data_type='varchar'
                     AND character_maximum_length=255 AND is_nullable='NO' AND BINARY column_default=BINARY '')
                 OR (column_name='size_bytes' AND data_type='bigint' AND column_type NOT LIKE '%unsigned%'
                     AND is_nullable='YES' AND column_default IS NULL)
                 OR (column_name='upload_state' AND data_type='varchar' AND character_maximum_length=128
                     AND is_nullable='NO' AND BINARY column_default=BINARY 'pending')
                 OR (column_name='backend_file_id' AND data_type='varchar' AND character_maximum_length=255
                     AND is_nullable='YES' AND column_default IS NULL)
                 OR (column_name='backend_file_uri' AND data_type='text' AND is_nullable='YES' AND column_default IS NULL)
                 OR (column_name IN ('created_at','updated_at') AND data_type='datetime' AND datetime_precision=3
                     AND is_nullable='NO' AND column_default IS NULL))) <> 13
           OR (SELECT COUNT(*) FROM information_schema.columns
               WHERE table_schema=DATABASE() AND table_name='gateway_job_attachment'
                 AND column_name<>'id' AND extra='') <> 12
           OR (SELECT COUNT(*) FROM information_schema.columns
               WHERE table_schema=DATABASE() AND table_name='gateway_job_attachment'
                 AND character_set_name='utf8mb4' AND collation_name='utf8mb4_0900_bin') <> 7 THEN
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Incompatible gateway attachment columns';
        END IF;
        IF COALESCE((SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index)
                     FROM information_schema.statistics WHERE table_schema=DATABASE()
                       AND table_name='gateway_job_attachment' AND index_name='PRIMARY'),'') <> 'id'
           OR COALESCE((SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index)
                        FROM information_schema.statistics WHERE table_schema=DATABASE()
                          AND table_name='gateway_job_attachment' AND index_name='gateway_job_attachment_job_position'),'') <> 'job_id,attachment_index'
           OR COALESCE((SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index)
                        FROM information_schema.statistics WHERE table_schema=DATABASE()
                          AND table_name='gateway_job_attachment' AND index_name='gateway_job_attachment_job_file'),'') <> 'job_id,slack_file_id'
           OR (SELECT COUNT(*) FROM information_schema.statistics
               WHERE table_schema=DATABASE() AND table_name='gateway_job_attachment') <> 5
           OR (SELECT COUNT(*) FROM information_schema.statistics
               WHERE table_schema=DATABASE() AND table_name='gateway_job_attachment'
                 AND non_unique=0 AND sub_part IS NULL AND index_type='BTREE' AND collation='A'
                 AND is_visible='YES') <> 5 THEN
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Incompatible gateway attachment indexes';
        END IF;
        IF (SELECT COUNT(*) FROM information_schema.key_column_usage
            WHERE constraint_schema=DATABASE() AND table_name='gateway_job_attachment'
              AND referenced_table_name IS NOT NULL) <> 1
           OR (SELECT COUNT(*) FROM information_schema.key_column_usage k
               JOIN information_schema.referential_constraints r
                 ON r.constraint_schema=k.constraint_schema AND r.table_name=k.table_name
                AND r.constraint_name=k.constraint_name
               WHERE k.constraint_schema=DATABASE() AND k.table_name='gateway_job_attachment'
                 AND k.column_name='job_id' AND k.referenced_table_schema=DATABASE()
                 AND k.referenced_table_name='gateway_job' AND k.referenced_column_name='id'
                 AND r.delete_rule='CASCADE' AND r.update_rule IN ('RESTRICT','NO ACTION')) <> 1 THEN
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Incompatible gateway attachment foreign key';
        END IF;
        CALL set_schema_version(3);
    END IF;
END $$
CALL schema_upgrade_3() $$
DROP PROCEDURE schema_upgrade_3 $$

-- Both provisioning transitions accept only the complete original or target shape.
-- Runtime MySQL uses native mapped columns and does not require schema metadata.
DROP PROCEDURE IF EXISTS check_delivery_attempt_schema $$
CREATE PROCEDURE check_delivery_attempt_schema(IN expected_columns INT)
BEGIN
    IF expected_columns NOT IN (12,26) THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Incompatible delivery attempt columns';
    END IF;
    IF (SELECT COUNT(*) FROM information_schema.tables
        WHERE table_schema=DATABASE() AND table_name='slack_delivery_attempt'
          AND engine='InnoDB' AND table_collation='utf8mb4_0900_bin') <> 1
       OR (SELECT COUNT(*) FROM information_schema.columns
           WHERE table_schema=DATABASE() AND table_name='slack_delivery_attempt') <> expected_columns
       OR (SELECT COUNT(*) FROM information_schema.columns
           WHERE table_schema=DATABASE() AND table_name='slack_delivery_attempt' AND (
             (column_name='id' AND data_type='bigint' AND column_type NOT LIKE '%unsigned%'
              AND is_nullable='NO' AND extra='auto_increment' AND column_default IS NULL)
             OR (column_name='outgoing_message_id' AND data_type='bigint' AND column_type NOT LIKE '%unsigned%'
                 AND is_nullable='NO' AND column_default IS NULL)
             OR (column_name='attempt_number' AND data_type='int' AND column_type NOT LIKE '%unsigned%'
                 AND is_nullable='NO' AND column_default IS NULL)
             OR (column_name='started_at' AND data_type='datetime' AND datetime_precision=3
                 AND is_nullable='NO' AND column_default IS NULL)
             OR (column_name='finished_at' AND data_type='datetime' AND datetime_precision=3
                 AND is_nullable='YES' AND column_default IS NULL)
             OR (column_name='outcome' AND data_type='varchar' AND character_maximum_length=128
                 AND is_nullable='NO' AND BINARY column_default=BINARY 'started')
             OR (column_name IN ('error_code','slack_message_id') AND data_type='varchar'
                 AND character_maximum_length=255 AND is_nullable='NO' AND BINARY column_default=BINARY '')
             OR (column_name='error_category' AND data_type='varchar' AND character_maximum_length=128
                 AND is_nullable='NO' AND BINARY column_default=BINARY '')
             OR (column_name='http_status' AND data_type='int' AND column_type NOT LIKE '%unsigned%'
                 AND is_nullable='YES' AND column_default IS NULL)
             OR (column_name='duration_ms' AND data_type='bigint' AND column_type NOT LIKE '%unsigned%'
                 AND is_nullable='YES' AND column_default IS NULL)
             OR (column_name='details' AND data_type='text' AND is_nullable='YES' AND column_default IS NULL))) <> 12
       OR (SELECT COUNT(*) FROM information_schema.columns
           WHERE table_schema=DATABASE() AND table_name='slack_delivery_attempt'
             AND column_name<>'id' AND extra='') <> expected_columns-1
       OR (SELECT COUNT(*) FROM information_schema.columns
           WHERE table_schema=DATABASE() AND table_name='slack_delivery_attempt'
             AND character_set_name='utf8mb4' AND collation_name='utf8mb4_0900_bin') <> IF(expected_columns=12,5,14) THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Incompatible delivery attempt columns';
    END IF;
    IF expected_columns=26 AND (SELECT COUNT(*) FROM information_schema.columns
        WHERE table_schema=DATABASE() AND table_name='slack_delivery_attempt'
          AND is_nullable='YES' AND column_default IS NULL AND extra='' AND (
            (column_name IN ('operation','stage','decision') AND data_type='varchar' AND character_maximum_length=64)
            OR (column_name IN ('error_origin','payload_format') AND data_type='varchar' AND character_maximum_length=32)
            OR (column_name='payload_kind' AND data_type='varchar' AND character_maximum_length=128)
            OR (column_name IN ('slack_request_id','application_version') AND data_type='varchar' AND character_maximum_length=255)
            OR (column_name='payload_sha256' AND data_type='char' AND character_maximum_length=64)
            OR (column_name IN ('max_attempts','payload_characters') AND data_type='int' AND column_type NOT LIKE '%unsigned%')
            OR (column_name IN ('retry_after_ms','payload_bytes') AND data_type='bigint' AND column_type NOT LIKE '%unsigned%')
            OR (column_name='next_attempt_at' AND data_type='datetime' AND datetime_precision=3))) <> 14 THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Incompatible delivery attempt columns';
    END IF;
    IF COALESCE((SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index)
                 FROM information_schema.statistics WHERE table_schema=DATABASE()
                   AND table_name='slack_delivery_attempt' AND index_name='PRIMARY'),'') <> 'id'
       OR COALESCE((SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index)
                    FROM information_schema.statistics WHERE table_schema=DATABASE()
                      AND table_name='slack_delivery_attempt' AND index_name='slack_delivery_attempt_outgoing_attempt'),'') <> 'outgoing_message_id,attempt_number'
       OR (SELECT COUNT(*) FROM information_schema.statistics
           WHERE table_schema=DATABASE() AND table_name='slack_delivery_attempt') <> IF(expected_columns=12,3,7)
       OR (SELECT COUNT(*) FROM information_schema.statistics
           WHERE table_schema=DATABASE() AND table_name='slack_delivery_attempt'
             AND non_unique=0 AND sub_part IS NULL AND index_type='BTREE' AND collation='A'
             AND is_visible='YES') <> 3 THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Incompatible delivery attempt indexes';
    END IF;
    IF expected_columns=26 AND (
       COALESCE((SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index)
                 FROM information_schema.statistics WHERE table_schema=DATABASE()
                   AND table_name='slack_delivery_attempt' AND index_name='slack_delivery_attempt_error_finished'),'') <> 'error_code,finished_at,id'
       OR COALESCE((SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index)
                    FROM information_schema.statistics WHERE table_schema=DATABASE()
                      AND table_name='slack_delivery_attempt' AND index_name='slack_delivery_attempt_request'),'') <> 'slack_request_id'
       OR (SELECT COUNT(*) FROM information_schema.statistics
           WHERE table_schema=DATABASE() AND table_name='slack_delivery_attempt'
             AND index_name IN ('slack_delivery_attempt_error_finished','slack_delivery_attempt_request')
             AND non_unique=1 AND sub_part IS NULL AND index_type='BTREE' AND collation='A'
             AND is_visible='YES') <> 4) THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Incompatible delivery attempt indexes';
    END IF;
    IF (SELECT COUNT(*) FROM information_schema.key_column_usage
        WHERE constraint_schema=DATABASE() AND table_name='slack_delivery_attempt'
          AND referenced_table_name IS NOT NULL) <> 1
       OR (SELECT COUNT(*) FROM information_schema.key_column_usage k
           JOIN information_schema.referential_constraints r
             ON r.constraint_schema=k.constraint_schema AND r.table_name=k.table_name
            AND r.constraint_name=k.constraint_name
           WHERE k.constraint_schema=DATABASE() AND k.table_name='slack_delivery_attempt'
             AND k.column_name='outgoing_message_id' AND k.referenced_table_schema=DATABASE()
             AND k.referenced_table_name='slack_outgoing_message' AND k.referenced_column_name='id'
             AND r.delete_rule='CASCADE' AND r.update_rule IN ('RESTRICT','NO ACTION')) <> 1 THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Incompatible delivery attempt foreign key';
    END IF;
END $$

DROP PROCEDURE IF EXISTS schema_upgrade_4 $$
CREATE PROCEDURE schema_upgrade_4()
BEGIN
    DECLARE installed_columns INT;
    IF get_schema_version() = 3 THEN
        CREATE TABLE IF NOT EXISTS slack_delivery_attempt (
            id BIGINT NOT NULL PRIMARY KEY AUTO_INCREMENT,
            outgoing_message_id BIGINT NOT NULL,
            attempt_number INT NOT NULL,
            started_at DATETIME(3) NOT NULL,
            finished_at DATETIME(3) NULL,
            outcome VARCHAR(128) NOT NULL DEFAULT 'started',
            error_code VARCHAR(255) NOT NULL DEFAULT '',
            error_category VARCHAR(128) NOT NULL DEFAULT '',
            http_status INT NULL,
            duration_ms BIGINT NULL,
            details TEXT NULL,
            slack_message_id VARCHAR(255) NOT NULL DEFAULT '',
            UNIQUE KEY slack_delivery_attempt_outgoing_attempt (outgoing_message_id, attempt_number),
            CONSTRAINT slack_delivery_attempt_ibfk_1 FOREIGN KEY (outgoing_message_id) REFERENCES slack_outgoing_message(id) ON DELETE CASCADE
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT='Delivery publication attempt history';

        SELECT COUNT(*) INTO installed_columns FROM information_schema.columns
            WHERE table_schema=DATABASE() AND table_name='slack_delivery_attempt';
        CALL check_delivery_attempt_schema(installed_columns);
        CALL set_schema_version(4);
    END IF;
END $$
CALL schema_upgrade_4() $$
DROP PROCEDURE schema_upgrade_4 $$

-- Preserve all historical observations; nullable additions do not invent facts.
DROP PROCEDURE IF EXISTS schema_upgrade_5 $$
CREATE PROCEDURE schema_upgrade_5()
BEGIN
    DECLARE installed_columns INT;
    IF get_schema_version() = 4 THEN
        SELECT COUNT(*) INTO installed_columns FROM information_schema.columns
            WHERE table_schema=DATABASE() AND table_name='slack_delivery_attempt';
        CALL check_delivery_attempt_schema(installed_columns);
        IF installed_columns=12 THEN
            ALTER TABLE slack_delivery_attempt
                ADD COLUMN operation VARCHAR(64) NULL,
                ADD COLUMN stage VARCHAR(64) NULL,
                ADD COLUMN error_origin VARCHAR(32) NULL,
                ADD COLUMN decision VARCHAR(64) NULL,
                ADD COLUMN max_attempts INT NULL,
                ADD COLUMN retry_after_ms BIGINT NULL,
                ADD COLUMN next_attempt_at DATETIME(3) NULL,
                ADD COLUMN payload_kind VARCHAR(128) NULL,
                ADD COLUMN payload_format VARCHAR(32) NULL,
                ADD COLUMN payload_characters INT NULL,
                ADD COLUMN payload_bytes BIGINT NULL,
                ADD COLUMN payload_sha256 CHAR(64) NULL,
                ADD COLUMN slack_request_id VARCHAR(255) NULL,
                ADD COLUMN application_version VARCHAR(255) NULL,
                ADD KEY slack_delivery_attempt_error_finished (error_code, finished_at, id),
                ADD KEY slack_delivery_attempt_request (slack_request_id);
        END IF;
        CALL check_delivery_attempt_schema(26);
        CALL set_schema_version(5);
    END IF;
END $$
CALL schema_upgrade_5() $$
DROP PROCEDURE schema_upgrade_5 $$
DROP PROCEDURE check_delivery_attempt_schema $$

-- The existing job foreign key owns deletion of the complete lineage. Avoid a
-- self-referencing cascade, whose depth would limit configurable split trees.
DROP PROCEDURE IF EXISTS schema_upgrade_6 $$
CREATE PROCEDURE schema_upgrade_6()
BEGIN
    DECLARE installed_columns INT;
    IF get_schema_version() = 5 THEN
        SELECT COUNT(*) INTO installed_columns FROM information_schema.columns
            WHERE table_schema=DATABASE() AND table_name='slack_outgoing_message'
              AND column_name IN ('parent_outgoing_message_id','markdown_split_depth');
        IF installed_columns = 0 THEN
            ALTER TABLE slack_outgoing_message
                ADD COLUMN parent_outgoing_message_id BIGINT NULL,
                ADD COLUMN markdown_split_depth INT NOT NULL DEFAULT 0,
                ADD KEY slack_outgoing_message_parent (parent_outgoing_message_id);
        ELSEIF installed_columns <> 2 THEN
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Incompatible Markdown split columns';
        END IF;
        IF (SELECT COUNT(*) FROM information_schema.columns
            WHERE table_schema=DATABASE() AND table_name='slack_outgoing_message'
              AND column_name='parent_outgoing_message_id' AND data_type='bigint'
              AND column_type NOT LIKE '%unsigned%' AND is_nullable='YES'
              AND column_default IS NULL AND extra='') <> 1
           OR (SELECT COUNT(*) FROM information_schema.columns
            WHERE table_schema=DATABASE() AND table_name='slack_outgoing_message'
              AND column_name='markdown_split_depth' AND data_type='int'
              AND column_type NOT LIKE '%unsigned%' AND is_nullable='NO'
              AND column_default='0' AND extra='') <> 1 THEN
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Incompatible Markdown split columns';
        END IF;
        IF (SELECT COUNT(*) FROM information_schema.statistics
            WHERE table_schema=DATABASE() AND table_name='slack_outgoing_message'
              AND index_name='slack_outgoing_message_parent' AND seq_in_index=1
              AND column_name='parent_outgoing_message_id' AND non_unique=1
              AND sub_part IS NULL AND index_type='BTREE' AND collation='A'
              AND is_visible='YES') <> 1
           OR (SELECT COUNT(*) FROM information_schema.statistics
            WHERE table_schema=DATABASE() AND table_name='slack_outgoing_message'
              AND index_name='slack_outgoing_message_parent') <> 1 THEN
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Incompatible Markdown split index';
        END IF;
        CALL set_schema_version(6);
    END IF;
END $$
CALL schema_upgrade_6() $$
DROP PROCEDURE schema_upgrade_6 $$

DROP PROCEDURE IF EXISTS schema_upgrade_7 $$
CREATE PROCEDURE schema_upgrade_7()
BEGIN
    IF get_schema_version() = 6 THEN
        IF NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='slack_outgoing_message' AND column_name='slack_message_blocks') THEN
            ALTER TABLE slack_outgoing_message ADD COLUMN slack_message_blocks LONGTEXT NULL;
        END IF;
        IF (SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='slack_outgoing_message'
            AND column_name='slack_message_blocks' AND data_type='longtext' AND is_nullable='YES'
            AND column_default IS NULL AND extra='' AND character_set_name='utf8mb4' AND collation_name='utf8mb4_0900_bin') <> 1 THEN
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Incompatible elicitation outbox blocks';
        END IF;
        CREATE TABLE IF NOT EXISTS gateway_elicitation (
            id BIGINT NOT NULL PRIMARY KEY AUTO_INCREMENT,
            job_id BIGINT NOT NULL,
            backend_elicitation_id VARCHAR(255) NOT NULL,
            request_json LONGTEXT NOT NULL,
            schema_hash VARCHAR(255) NOT NULL,
            elicitation_state VARCHAR(128) NOT NULL DEFAULT 'waiting',
            response_json LONGTEXT NULL,
            slack_view_id VARCHAR(255) NOT NULL DEFAULT '',
            slack_view_hash VARCHAR(255) NOT NULL DEFAULT '',
            claim_count INT NOT NULL DEFAULT 0,
            attempts INT NOT NULL DEFAULT 0,
            next_attempt_at DATETIME(3) NULL,
            last_error VARCHAR(255) NOT NULL DEFAULT '',
            invitation_index INT NOT NULL,
            created_at DATETIME(3) NOT NULL,
            updated_at DATETIME(3) NOT NULL,
            UNIQUE KEY gateway_elicitation_job_native (job_id,backend_elicitation_id),
            KEY gateway_elicitation_pending (elicitation_state,next_attempt_at,job_id,id),
            FOREIGN KEY (job_id) REFERENCES gateway_job(id) ON DELETE CASCADE
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
        IF (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='gateway_elicitation'
            AND engine='InnoDB' AND table_collation='utf8mb4_0900_bin') <> 1
           OR (SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='gateway_elicitation') <> 16
           OR (SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='gateway_elicitation' AND (
               (column_name='id' AND data_type='bigint' AND is_nullable='NO' AND extra='auto_increment')
               OR (column_name='job_id' AND data_type='bigint' AND is_nullable='NO' AND extra='')
               OR (column_name IN ('backend_elicitation_id','schema_hash') AND data_type='varchar' AND character_maximum_length=255 AND is_nullable='NO' AND column_default IS NULL)
               OR (column_name='request_json' AND data_type='longtext' AND is_nullable='NO' AND column_default IS NULL)
               OR (column_name='elicitation_state' AND data_type='varchar' AND character_maximum_length=128 AND is_nullable='NO' AND BINARY column_default=BINARY 'waiting')
               OR (column_name='response_json' AND data_type='longtext' AND is_nullable='YES' AND column_default IS NULL)
               OR (column_name IN ('slack_view_id','slack_view_hash','last_error') AND data_type='varchar' AND character_maximum_length=255 AND is_nullable='NO' AND BINARY column_default=BINARY '')
               OR (column_name IN ('claim_count','attempts') AND data_type='int' AND is_nullable='NO' AND column_default='0')
               OR (column_name='invitation_index' AND data_type='int' AND is_nullable='NO' AND column_default IS NULL)
               OR (column_name='next_attempt_at' AND data_type='datetime' AND datetime_precision=3 AND is_nullable='YES' AND column_default IS NULL)
               OR (column_name IN ('created_at','updated_at') AND data_type='datetime' AND datetime_precision=3 AND is_nullable='NO' AND column_default IS NULL))) <> 16
           OR (SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='gateway_elicitation'
               AND character_set_name='utf8mb4' AND collation_name='utf8mb4_0900_bin') <> 8 THEN
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Incompatible gateway elicitation columns';
        END IF;
        IF COALESCE((SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index) FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='gateway_elicitation' AND index_name='PRIMARY'),'') <> 'id'
           OR COALESCE((SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index) FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='gateway_elicitation' AND index_name='gateway_elicitation_job_native' AND non_unique=0),'') <> 'job_id,backend_elicitation_id'
           OR COALESCE((SELECT GROUP_CONCAT(column_name ORDER BY seq_in_index) FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='gateway_elicitation' AND index_name='gateway_elicitation_pending'),'') <> 'elicitation_state,next_attempt_at,job_id,id'
           OR (SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='gateway_elicitation') <> 7 THEN
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Incompatible gateway elicitation indexes';
        END IF;
        IF (SELECT COUNT(*) FROM information_schema.key_column_usage k JOIN information_schema.referential_constraints r
            ON r.constraint_schema=k.constraint_schema AND r.table_name=k.table_name AND r.constraint_name=k.constraint_name
            WHERE k.constraint_schema=DATABASE() AND k.table_name='gateway_elicitation' AND k.column_name='job_id'
              AND k.referenced_table_schema=DATABASE() AND k.referenced_table_name='gateway_job' AND k.referenced_column_name='id' AND r.delete_rule='CASCADE') <> 1 THEN
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Incompatible gateway elicitation foreign key';
        END IF;
        CALL set_schema_version(7);
    END IF;
END $$
CALL schema_upgrade_7() $$
DROP PROCEDURE schema_upgrade_7 $$
DELIMITER ;
