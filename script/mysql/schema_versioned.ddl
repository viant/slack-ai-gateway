-- MySQL 8.0.16+ schema for slack-ai-gateway.
-- Explicit provisioning only: the gateway never applies this file on startup.
-- Explicit upgrades and reapplication preserve business rows. No SQLite history is imported.
-- Binary NO PAD collation preserves case and trailing spaces in external identifiers.
-- Persisted moments use UTC DATETIME(3); NULL represents absent/not-yet values.
-- Runtime configuration reconciles numbered integration assignments before work.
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
    IF get_schema_version() > 7 THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Installed gateway schema is newer than this DDL';
    END IF;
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
          AND BINARY column_default IN (BINARY QUOTE(''), BINARY CONCAT('_utf8mb4',QUOTE('')),
                                        BINARY CONCAT('_utf8mb4',CHAR(92,39,92,39)))) <> 1 THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Incompatible gateway Slack user display name column';
    END IF;
    IF (get_schema_version() >= 1 OR EXISTS (SELECT 1 FROM information_schema.tables
        WHERE table_schema=DATABASE() AND table_name='gateway_job')) AND (
        (SELECT COUNT(*) FROM information_schema.columns
         WHERE table_schema=DATABASE() AND table_name='integration'
           AND column_name IN ('name','active','slack_app_id','slack_workspace_id','backend_endpoint')) <> 5
        OR (SELECT COUNT(*) FROM information_schema.tables
            WHERE table_schema=DATABASE() AND table_name IN ('slack_installations','backend_connections','agents','inbox_jobs','request_status','outbox_messages','delivery_resolutions','agent_session_publications','integrations','conversation_bindings','requests','slack_outgoing_messages','slack_delivery_resolutions','slack_agent_session_publications')) <> 0
        OR (SELECT COUNT(*) FROM information_schema.columns
            WHERE table_schema=DATABASE() AND table_name='gateway_job'
              AND column_name IN ('gateway_request_id','backend_submission_started_at','slack_prompt_message_id','slack_progress_mode','gateway_status_updated_at','gateway_execution_finished_at','content_purged_at','backend_observation_uncertain_since')) <> 8
        OR (SELECT COUNT(*) FROM information_schema.columns
            WHERE table_schema=DATABASE() AND table_name='gateway_job'
              AND column_name='backend_observation_uncertain_since' AND data_type='datetime' AND datetime_precision=3 AND is_nullable='YES') <> 1
        OR (SELECT COUNT(*) FROM information_schema.columns
            WHERE table_schema=DATABASE() AND table_name='gateway_job' AND column_name='backend_observation_uncertain') <> 0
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
    IF get_schema_version() = 0 THEN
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
    INDEX slack_agent_session_publication_latest_status_job (latest_status_job_id),
    INDEX slack_agent_session_publication_status_source_job (status_source_job_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
        CALL set_schema_version(1);
    END IF;
END $$
-- Add only measured runtime indexes. Existing rows and version-1 definitions
-- are preserved; applying the file again does not rebuild installed indexes.
DROP PROCEDURE IF EXISTS schema_upgrade_2 $$
CREATE PROCEDURE schema_upgrade_2()
BEGIN
    IF get_schema_version() = 1 THEN
        IF NOT EXISTS (SELECT 1 FROM information_schema.statistics
                       WHERE table_schema=DATABASE() AND table_name='gateway_job'
                         AND index_name='gateway_job_state') THEN
            CREATE INDEX gateway_job_state ON gateway_job(gateway_execution_state,integration_id,id);
        END IF;
        IF NOT EXISTS (SELECT 1 FROM information_schema.statistics
                       WHERE table_schema=DATABASE() AND table_name='slack_agent_session_publication'
                         AND index_name='slack_agent_session_publication_cooldown') THEN
            CREATE INDEX slack_agent_session_publication_cooldown
                ON slack_agent_session_publication(slack_publication_rate_limited_until,initial_integration_id,id);
        END IF;
        CALL set_schema_version(2);
    END IF;
END $$
-- Add individual authentication without rewriting existing assignments or jobs.
-- Version 2 may already contain some prerelease additions; complete them safely.
DROP PROCEDURE IF EXISTS schema_upgrade_3 $$
CREATE PROCEDURE schema_upgrade_3()
BEGIN
    IF get_schema_version() IN (2,3,4,5,6,7) THEN
        IF EXISTS (SELECT 1 FROM information_schema.columns
                   WHERE table_schema=DATABASE() AND table_name='integration'
                     AND column_name='backend_identity_mode') AND
           (SELECT COUNT(*) FROM information_schema.columns
            WHERE table_schema=DATABASE() AND table_name='integration'
              AND column_name='backend_identity_mode' AND data_type='varchar'
              AND character_maximum_length=128 AND is_nullable='NO'
              AND BINARY column_default=BINARY 'shared') <> 1 THEN
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Incompatible gateway authentication identity column';
        END IF;
        IF EXISTS (SELECT 1 FROM information_schema.tables
                   WHERE table_schema=DATABASE() AND table_name='backend_user_session') AND (
           (SELECT COUNT(*) FROM information_schema.columns
            WHERE table_schema=DATABASE() AND table_name='backend_user_session'
              AND column_name IN ('session_ciphertext','session_value')) <> 1 OR
           (SELECT COUNT(*) FROM information_schema.columns
            WHERE table_schema=DATABASE() AND table_name='backend_user_session'
              AND is_nullable='NO' AND (
                (column_name='id' AND data_type='bigint' AND column_key='PRI' AND extra LIKE '%auto_increment%')
                OR (column_name IN ('integration_id','session_revision') AND data_type='bigint')
                OR (column_name IN ('slack_user_id','backend_principal_id') AND data_type='varchar' AND character_maximum_length=255)
                OR (column_name IN ('session_ciphertext','session_value') AND data_type='longtext')
                OR (column_name='session_state' AND data_type='varchar' AND character_maximum_length=128)
                OR (column_name IN ('created_at','updated_at') AND data_type='datetime' AND datetime_precision=3))) <> 9) THEN
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Incompatible gateway authentication session table';
        END IF;
        IF EXISTS (SELECT 1 FROM information_schema.tables
                   WHERE table_schema=DATABASE() AND table_name='backend_login_attempt') AND
           (SELECT COUNT(*) FROM information_schema.columns
            WHERE table_schema=DATABASE() AND table_name='backend_login_attempt' AND (
                (column_name='oauth_state_hash' AND data_type='varchar' AND character_maximum_length=64 AND is_nullable='YES')
                OR (is_nullable='NO' AND (
                    (column_name='id' AND data_type='bigint' AND column_key='PRI' AND extra LIKE '%auto_increment%')
                    OR (column_name IN ('backend_user_session_id','job_id','session_revision') AND data_type='bigint')
                    OR (column_name IN ('login_ticket_hash','browser_binding_hash') AND data_type='varchar' AND character_maximum_length=64)
                    OR (column_name='login_state' AND data_type='varchar' AND character_maximum_length=128)
                    OR (column_name IN ('expires_at','created_at','updated_at') AND data_type='datetime' AND datetime_precision=3))))) <> 11 THEN
            SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Incompatible gateway authentication attempt table';
        END IF;
        IF NOT EXISTS (SELECT 1 FROM information_schema.columns
                       WHERE table_schema=DATABASE() AND table_name='integration'
                         AND column_name='backend_identity_mode') THEN
            ALTER TABLE integration ADD COLUMN backend_identity_mode
                VARCHAR(128) NOT NULL DEFAULT 'shared' AFTER backend_principal_id;
        END IF;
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

        IF get_schema_version() = 2 THEN
            CALL set_schema_version(3);
        END IF;
    END IF;
END $$
-- Preserve the explicitly selected two leaf cascades on existing databases.
-- Validate both references before any ALTER; retain update rules and let MySQL
-- assign replacement constraint names within each atomic ALTER.
DROP PROCEDURE IF EXISTS schema_upgrade_4 $$
CREATE PROCEDURE schema_upgrade_4()
BEGIN
    DECLARE leaf_done BOOLEAN DEFAULT FALSE;
    DECLARE leaf_table VARCHAR(64);
    DECLARE leaf_column VARCHAR(64);
    DECLARE leaf_parent VARCHAR(64);
    DECLARE leaf_fk VARCHAR(64);
    DECLARE leaf_schema VARCHAR(64);
    DECLARE leaf_reference VARCHAR(64);
    DECLARE leaf_reference_column VARCHAR(64);
    DECLARE leaf_delete_rule VARCHAR(16);
    DECLARE leaf_update_rule VARCHAR(16);
    DECLARE leaf_matches INT;
    DECLARE leaf_columns INT;
    DECLARE leaf_position INT DEFAULT 0;
    DECLARE leaf_statements JSON;
    DECLARE leaf_cursor CURSOR FOR
        SELECT 'slack_outgoing_message','job_id','gateway_job'
        UNION ALL SELECT 'slack_delivery_resolution','outgoing_message_id','slack_outgoing_message';
    DECLARE CONTINUE HANDLER FOR NOT FOUND SET leaf_done=TRUE;
    IF get_schema_version() IN (3,4,5,6,7) THEN
        SET leaf_statements=JSON_ARRAY();
        OPEN leaf_cursor;
        leaf_validation: LOOP
            FETCH leaf_cursor INTO leaf_table,leaf_column,leaf_parent;
            IF leaf_done THEN LEAVE leaf_validation; END IF;
            SELECT COUNT(*),MAX(constraint_name),MAX(referenced_table_schema),
                   MAX(referenced_table_name),MAX(referenced_column_name)
              INTO leaf_matches,leaf_fk,leaf_schema,leaf_reference,leaf_reference_column
              FROM information_schema.key_column_usage
             WHERE constraint_schema=DATABASE() AND table_name=leaf_table
               AND column_name=leaf_column AND referenced_table_name IS NOT NULL;
            IF leaf_matches <> 1 OR leaf_schema <> DATABASE()
               OR leaf_reference <> leaf_parent OR leaf_reference_column <> 'id' THEN
                SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='Incompatible gateway leaf foreign key';
            END IF;
            SELECT COUNT(*) INTO leaf_columns FROM information_schema.key_column_usage
             WHERE constraint_schema=DATABASE() AND table_name=leaf_table
               AND constraint_name=leaf_fk AND referenced_table_name IS NOT NULL;
            SELECT COUNT(*),MAX(delete_rule),MAX(update_rule)
              INTO leaf_matches,leaf_delete_rule,leaf_update_rule
              FROM information_schema.referential_constraints
             WHERE constraint_schema=DATABASE() AND table_name=leaf_table
               AND constraint_name=leaf_fk;
            IF leaf_columns <> 1 OR leaf_matches <> 1
               OR leaf_update_rule NOT IN ('RESTRICT','NO ACTION','CASCADE','SET NULL') THEN
                SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='Incompatible gateway leaf foreign key';
            END IF;
            IF leaf_delete_rule <> 'CASCADE' THEN
                SET leaf_statements=JSON_ARRAY_APPEND(leaf_statements,'$',CONCAT(
                    'ALTER TABLE `',leaf_table,'` DROP FOREIGN KEY `',REPLACE(leaf_fk,'`','``'),
                    '`, ADD FOREIGN KEY (`',leaf_column,
                    '`) REFERENCES `',leaf_parent,'` (`id`) ON DELETE CASCADE ON UPDATE ',leaf_update_rule));
            END IF;
        END LOOP;
        CLOSE leaf_cursor;
        WHILE leaf_position < JSON_LENGTH(leaf_statements) DO
            SET @gateway_leaf_fk_ddl=JSON_UNQUOTE(JSON_EXTRACT(leaf_statements,CONCAT('$[',leaf_position,']')));
            PREPARE gateway_leaf_fk_statement FROM @gateway_leaf_fk_ddl;
            EXECUTE gateway_leaf_fk_statement;
            DEALLOCATE PREPARE gateway_leaf_fk_statement;
            SET leaf_position=leaf_position+1;
        END WHILE;
        SET @gateway_leaf_fk_ddl=NULL;
        IF get_schema_version() = 3 THEN CALL set_schema_version(4); END IF;
    END IF;
END $$
-- Rename the stored native session ID without rewriting session values or state.
DROP PROCEDURE IF EXISTS schema_upgrade_5 $$
CREATE PROCEDURE schema_upgrade_5()
BEGIN
    IF get_schema_version() IN (4,5,6,7) THEN
        IF EXISTS (SELECT 1 FROM information_schema.columns
                   WHERE table_schema=DATABASE() AND table_name='backend_user_session'
                     AND column_name='session_ciphertext') THEN
            ALTER TABLE backend_user_session RENAME COLUMN session_ciphertext TO session_value;
        END IF;
        IF get_schema_version() = 4 THEN CALL set_schema_version(5); END IF;
    END IF;
END $$
-- Keep Slack's human-readable name beside its immutable account identifier.
DROP PROCEDURE IF EXISTS schema_upgrade_6 $$
CREATE PROCEDURE schema_upgrade_6()
BEGIN
    IF get_schema_version() IN (5,6,7) THEN
        IF NOT EXISTS (SELECT 1 FROM information_schema.columns
                       WHERE table_schema=DATABASE() AND table_name='backend_user_session'
                         AND column_name='slack_user_display_name') THEN
            ALTER TABLE backend_user_session ADD COLUMN slack_user_display_name
                TEXT NOT NULL DEFAULT ('') AFTER slack_user_id;
        END IF;
        IF get_schema_version() = 5 THEN CALL set_schema_version(6); END IF;
    END IF;
END $$
-- Classify local account controls without reinterpreting historical prompts.
DROP PROCEDURE IF EXISTS schema_upgrade_7 $$
CREATE PROCEDURE schema_upgrade_7()
BEGIN
    IF get_schema_version() IN (6,7) THEN
        IF NOT EXISTS (SELECT 1 FROM information_schema.columns
                       WHERE table_schema=DATABASE() AND table_name='gateway_job'
                         AND column_name='gateway_job_kind') THEN
            ALTER TABLE gateway_job ADD COLUMN gateway_job_kind
                VARCHAR(128) NOT NULL DEFAULT 'prompt' AFTER gateway_request_id;
        END IF;
        IF NOT EXISTS (SELECT 1 FROM information_schema.statistics
                       WHERE table_schema=DATABASE() AND table_name='backend_login_attempt'
                         AND index_name='backend_login_attempt_session') THEN
            CREATE INDEX backend_login_attempt_session
                ON backend_login_attempt(backend_user_session_id,session_revision,id);
        END IF;
        IF get_schema_version() = 6 THEN CALL set_schema_version(7); END IF;
    END IF;
END $$
CALL schema_upgrade_1() $$
CALL schema_upgrade_2() $$
CALL schema_upgrade_3() $$
CALL schema_upgrade_4() $$
CALL schema_upgrade_5() $$
CALL schema_upgrade_6() $$
CALL schema_upgrade_7() $$
DROP PROCEDURE schema_upgrade_1 $$
DROP PROCEDURE schema_upgrade_2 $$
DROP PROCEDURE schema_upgrade_3 $$
DROP PROCEDURE schema_upgrade_4 $$
DROP PROCEDURE schema_upgrade_5 $$
DROP PROCEDURE schema_upgrade_6 $$
DROP PROCEDURE schema_upgrade_7 $$
DELIMITER ;
