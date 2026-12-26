USE `bc48`;

-- ============================================================================
-- 0. Kiểm tra giá trị REPORT_FILE_NAME lệch chuẩn
-- ============================================================================
SELECT DISTINCT REPORT_FILE_NAME
FROM `5747_PCRT3`
WHERE REPORT_FILE_NAME IS NOT NULL
  AND UPPER(TRIM(REPORT_FILE_NAME)) NOT REGEXP '^01204001_[0-9]{8}_(CTR|DWT|EFT|PTR)_(GLD|GBS|GLA)_[0-9]+\\.TXT$';

-- ============================================================================
-- 1. Xóa Event cũ, DROP bảng & tạo lại từ đầu
-- ============================================================================
DROP EVENT IF EXISTS `ev_disable_rpt_5747_when_done`;
DROP EVENT IF EXISTS `ev_run_rpt_5747_file_summary`;

DROP TABLE IF EXISTS `rpt_5747_file_summary`;
DROP TABLE IF EXISTS `bc48_5747_run_log`;
DROP TABLE IF EXISTS `bc48_5747_checkpoint`;

CREATE TABLE `bc48_5747_checkpoint` (
    `job_name` VARCHAR(64) NOT NULL PRIMARY KEY,
    `last_id` BIGINT UNSIGNED NOT NULL DEFAULT 0,
    `updated_at` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci;

INSERT INTO `bc48_5747_checkpoint` (`job_name`, `last_id`)
VALUES ('rpt_5747_file_summary', 0);

CREATE TABLE `rpt_5747_file_summary` (
    `ten_file_goc` VARCHAR(255) COLLATE utf8mb4_general_ci NOT NULL,
    `file_bao_cao` VARCHAR(255) COLLATE utf8mb4_general_ci NOT NULL,
    `ngay_bao_cao` CHAR(8) CHARACTER SET ascii COLLATE ascii_bin DEFAULT NULL,
    `loai_bc` VARCHAR(16) COLLATE utf8mb4_general_ci DEFAULT NULL,
    `hinh_thuc_file` VARCHAR(16) COLLATE utf8mb4_general_ci DEFAULT NULL,
    `stt` VARCHAR(16) COLLATE utf8mb4_general_ci DEFAULT NULL,
    `file_key_hash` CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    `so_dong` BIGINT UNSIGNED NOT NULL DEFAULT 0,
    `so_dong_loi_tien` BIGINT UNSIGNED NOT NULL DEFAULT 0,
    `tong_tien_vnd` DECIMAL(28,2) NOT NULL DEFAULT 0.00,
    `tu_thoi_diem` VARCHAR(64) COLLATE utf8mb4_general_ci DEFAULT NULL,
    `den_thoi_diem` VARCHAR(64) COLLATE utf8mb4_general_ci DEFAULT NULL,
    `cap_nhat_luc` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (`file_key_hash`),
    KEY `idx_rpt_5747_ngay_loai` (`ngay_bao_cao`, `loai_bc`, `hinh_thuc_file`),
    KEY `idx_rpt_5747_loai_ht` (`loai_bc`, `hinh_thuc_file`),
    KEY `idx_rpt_5747_so_dong` (`so_dong`),
    KEY `idx_rpt_5747_ten_file` (`ten_file_goc`(120))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci;

CREATE TABLE `bc48_5747_run_log` (
    `log_id` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    `job_name` VARCHAR(64) NOT NULL,
    `batch_no` INT UNSIGNED NOT NULL DEFAULT 0,
    `start_id` BIGINT UNSIGNED NOT NULL DEFAULT 0,
    `end_id` BIGINT UNSIGNED NOT NULL DEFAULT 0,
    `max_id_snapshot` BIGINT UNSIGNED NOT NULL DEFAULT 0,
    `affected_rows_cnt` BIGINT NOT NULL DEFAULT 0,
    `status` ENUM('RUNNING', 'SUCCESS', 'FAILED') NOT NULL DEFAULT 'RUNNING',
    `error_code` VARCHAR(16) DEFAULT NULL,
    `error_message` TEXT DEFAULT NULL,
    `duration_ms` BIGINT UNSIGNED DEFAULT NULL,
    `started_at` DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    `finished_at` DATETIME(3) DEFAULT NULL,
    KEY `idx_job_status_time` (`job_name`, `status`, `started_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci;

-- ============================================================================
-- 2. Stored Procedure tối ưu (tách ngay_bao_cao ở khối 2)
-- ============================================================================
DROP PROCEDURE IF EXISTS `sp_cap_nhat_rpt_5747_file_summary`;
DELIMITER $$

CREATE PROCEDURE `sp_cap_nhat_rpt_5747_file_summary`(
    IN `p_batch_size` BIGINT UNSIGNED,
    IN `p_max_batches` INT UNSIGNED
)
proc_main: BEGIN
    DECLARE v_job_name      VARCHAR(64)     DEFAULT 'rpt_5747_file_summary';
    DECLARE v_lock_name     VARCHAR(64)     DEFAULT 'BC48_RPT_5747_LOCK';
    DECLARE v_lock_ok       INT             DEFAULT 0;
    DECLARE v_last_id       BIGINT UNSIGNED DEFAULT 0;
    DECLARE v_max_id        BIGINT UNSIGNED DEFAULT 0;
    DECLARE v_batch_start   BIGINT UNSIGNED DEFAULT 0;
    DECLARE v_batch_end     BIGINT UNSIGNED DEFAULT 0;
    DECLARE v_batches       INT UNSIGNED    DEFAULT 0;
    DECLARE v_batch_no      INT UNSIGNED    DEFAULT 0;
    DECLARE v_affected      BIGINT          DEFAULT 0;
    DECLARE v_duration_ms   BIGINT UNSIGNED DEFAULT 0;
    DECLARE v_start_ts      DATETIME(3);
    DECLARE v_has_error     TINYINT UNSIGNED DEFAULT 0;
    DECLARE v_err_code      VARCHAR(16)     DEFAULT NULL;
    DECLARE v_err_msg       TEXT            DEFAULT NULL;
    DECLARE v_dummy         INT             DEFAULT 0;

    DECLARE CONTINUE HANDLER FOR SQLEXCEPTION
    BEGIN
        GET DIAGNOSTICS CONDITION 1
            v_err_code = RETURNED_SQLSTATE,
            v_err_msg  = MESSAGE_TEXT;
        SET v_has_error = 1;
    END;

    SELECT GET_LOCK(v_lock_name, 10) INTO v_lock_ok;
    IF v_lock_ok <> 1 THEN
        LEAVE proc_main;
    END IF;

    SET p_batch_size  = IF(COALESCE(p_batch_size, 0) = 0, 250000, p_batch_size);
    SET p_max_batches = IF(COALESCE(p_max_batches, 0) = 0, 20, p_max_batches);

    INSERT IGNORE INTO `bc48_5747_checkpoint` (`job_name`, `last_id`)
    VALUES (v_job_name, 0);

    SELECT COALESCE(MAX(`id`), 0) INTO v_max_id
    FROM `5747_PCRT3`;

    IF v_has_error = 1 OR v_max_id = 0 THEN
        SELECT RELEASE_LOCK(v_lock_name) INTO v_dummy;
        LEAVE proc_main;
    END IF;

    batch_loop: WHILE v_batches < p_max_batches DO
        SET v_has_error = 0;
        SET v_err_code  = NULL;
        SET v_err_msg   = NULL;
        SET v_start_ts  = NOW(3);

        START TRANSACTION;

        SELECT `last_id` INTO v_last_id
        FROM `bc48_5747_checkpoint`
        WHERE `job_name` = v_job_name
        FOR UPDATE;

        IF v_has_error = 1 THEN
            ROLLBACK;
            SELECT COALESCE(MAX(`batch_no`), 0) + 1 INTO v_batch_no
            FROM `bc48_5747_run_log` WHERE `job_name` = v_job_name;
            SET v_duration_ms = TIMESTAMPDIFF(MICROSECOND, v_start_ts, NOW(3)) DIV 1000;
            INSERT INTO `bc48_5747_run_log` (
                `job_name`, `batch_no`, `start_id`, `end_id`, `max_id_snapshot`,
                `affected_rows_cnt`, `status`, `error_code`, `error_message`,
                `duration_ms`, `started_at`, `finished_at`
            ) VALUES (
                v_job_name, v_batch_no, v_last_id, v_last_id, v_max_id,
                0, 'FAILED', v_err_code, v_err_msg,
                v_duration_ms, v_start_ts, NOW(3)
            );
            LEAVE batch_loop;
        END IF;

        IF v_last_id >= v_max_id THEN
            COMMIT;
            LEAVE batch_loop;
        END IF;

        SET v_batch_start = v_last_id;
        SET v_batch_end   = LEAST(v_last_id + p_batch_size, v_max_id);
        SET v_batches     = v_batches + 1;

        INSERT INTO `rpt_5747_file_summary` (
            `ten_file_goc`, `file_bao_cao`, `ngay_bao_cao`, `loai_bc`, `hinh_thuc_file`, `stt`,
            `file_key_hash`, `so_dong`, `so_dong_loi_tien`, `tong_tien_vnd`,
            `tu_thoi_diem`, `den_thoi_diem`
        )
        SELECT
            agg.ten_file_goc,
            agg.file_bao_cao,
            agg.ngay_bao_cao,
            agg.loai_bc,
            agg.hinh_thuc_file,
            agg.stt,
            SHA2(CONCAT_WS('||', agg.ten_file_goc, agg.file_bao_cao), 256) AS file_key_hash,
            agg.so_dong,
            agg.so_dong_loi_tien,
            agg.tong_tien_vnd,
            agg.tu_thoi_diem,
            agg.den_thoi_diem
        FROM (
            SELECT
                src.ten_file_goc,
                src.file_bao_cao,
                MAX(src.ngay_bao_cao)   AS ngay_bao_cao,
                MAX(src.loai_bc)        AS loai_bc,
                MAX(src.hinh_thuc_file) AS hinh_thuc_file,
                MAX(src.stt)            AS stt,
                COUNT(*)                AS so_dong,
                SUM(src.is_err_amt)     AS so_dong_loi_tien,
                SUM(src.amt_num)        AS tong_tien_vnd,
                MIN(src.TNX_DATE_TIME)  AS tu_thoi_diem,
                MAX(src.TNX_DATE_TIME)  AS den_thoi_diem
            FROM (
                SELECT
                    norm.ten_file_goc,
                    norm.file_bao_cao,
                    norm.TNX_DATE_TIME,
                    CASE WHEN norm.is_valid_rpt = 1 THEN SUBSTRING_INDEX(SUBSTRING_INDEX(norm.rpt_upper, '_', 2), '_', -1) END AS ngay_bao_cao,
                    CASE WHEN norm.is_valid_rpt = 1 THEN SUBSTRING_INDEX(SUBSTRING_INDEX(norm.rpt_upper, '_', 3), '_', -1) END AS loai_bc,
                    CASE WHEN norm.is_valid_rpt = 1 THEN SUBSTRING_INDEX(SUBSTRING_INDEX(norm.rpt_upper, '_', 4), '_', -1) END AS hinh_thuc_file,
                    CASE WHEN norm.is_valid_rpt = 1 THEN REPLACE(SUBSTRING_INDEX(norm.rpt_upper, '_', -1), '.TXT', '') END AS stt,
                    CASE
                        WHEN norm.amt_clean <> '' AND norm.amt_clean NOT REGEXP '^-?[0-9]+(\\.[0-9]+)?$'
                        THEN 1 ELSE 0
                    END AS is_err_amt,
                    CASE
                        WHEN norm.amt_clean REGEXP '^-?[0-9]+(\\.[0-9]+)?$'
                        THEN CAST(norm.amt_clean AS DECIMAL(28,2))
                        ELSE CAST(0 AS DECIMAL(28,2))
                    END AS amt_num
                FROM (
                    SELECT
                        t.ten_file_goc,
                        COALESCE(NULLIF(TRIM(t.REPORT_FILE_NAME), ''), '(CHUA_CO)') AS file_bao_cao,
                        UPPER(TRIM(COALESCE(t.REPORT_FILE_NAME, ''))) AS rpt_upper,
                        CASE
                            WHEN UPPER(TRIM(COALESCE(t.REPORT_FILE_NAME, '')))
                                 REGEXP '^01204001_[0-9]{8}_(CTR|DWT|EFT|PTR)_(GLD|GBS|GLA)_[0-9]+\\.TXT$'
                            THEN 1 ELSE 0
                        END AS is_valid_rpt,
                        t.TNX_DATE_TIME,
                        REPLACE(REPLACE(TRIM(COALESCE(t.TNX_VND_AMOUNT, '')), ',', ''), ' ', '') AS amt_clean
                    FROM `5747_PCRT3` AS t
                    WHERE t.`id` > v_batch_start
                      AND t.`id` <= v_batch_end
                ) AS norm
            ) AS src
            GROUP BY src.ten_file_goc, src.file_bao_cao
        ) AS agg
        ON DUPLICATE KEY UPDATE
            `ngay_bao_cao`     = COALESCE(VALUES(`ngay_bao_cao`), `rpt_5747_file_summary`.`ngay_bao_cao`),
            `loai_bc`          = COALESCE(VALUES(`loai_bc`), `rpt_5747_file_summary`.`loai_bc`),
            `hinh_thuc_file`   = COALESCE(VALUES(`hinh_thuc_file`), `rpt_5747_file_summary`.`hinh_thuc_file`),
            `stt`              = COALESCE(VALUES(`stt`), `rpt_5747_file_summary`.`stt`),
            `so_dong`          = `rpt_5747_file_summary`.`so_dong` + VALUES(`so_dong`),
            `so_dong_loi_tien` = `rpt_5747_file_summary`.`so_dong_loi_tien` + VALUES(`so_dong_loi_tien`),
            `tong_tien_vnd`    = `rpt_5747_file_summary`.`tong_tien_vnd` + VALUES(`tong_tien_vnd`),
            `tu_thoi_diem`     = CASE
                WHEN `rpt_5747_file_summary`.`tu_thoi_diem` IS NULL THEN VALUES(`tu_thoi_diem`)
                WHEN VALUES(`tu_thoi_diem`) IS NULL THEN `rpt_5747_file_summary`.`tu_thoi_diem`
                ELSE LEAST(`rpt_5747_file_summary`.`tu_thoi_diem`, VALUES(`tu_thoi_diem`))
            END,
            `den_thoi_diem`    = CASE
                WHEN `rpt_5747_file_summary`.`den_thoi_diem` IS NULL THEN VALUES(`den_thoi_diem`)
                WHEN VALUES(`den_thoi_diem`) IS NULL THEN `rpt_5747_file_summary`.`den_thoi_diem`
                ELSE GREATEST(`rpt_5747_file_summary`.`den_thoi_diem`, VALUES(`den_thoi_diem`))
            END;

        SET v_affected = ROW_COUNT();

        IF v_has_error = 0 THEN
            UPDATE `bc48_5747_checkpoint`
            SET `last_id` = v_batch_end
            WHERE `job_name` = v_job_name;
        END IF;

        IF v_has_error = 1 THEN
            ROLLBACK;
            SELECT COALESCE(MAX(`batch_no`), 0) + 1 INTO v_batch_no
            FROM `bc48_5747_run_log` WHERE `job_name` = v_job_name;
            SET v_duration_ms = TIMESTAMPDIFF(MICROSECOND, v_start_ts, NOW(3)) DIV 1000;
            INSERT INTO `bc48_5747_run_log` (
                `job_name`, `batch_no`, `start_id`, `end_id`, `max_id_snapshot`,
                `affected_rows_cnt`, `status`, `error_code`, `error_message`,
                `duration_ms`, `started_at`, `finished_at`
            ) VALUES (
                v_job_name, v_batch_no, v_batch_start, v_batch_end, v_max_id,
                0, 'FAILED', v_err_code, v_err_msg,
                v_duration_ms, v_start_ts, NOW(3)
            );
            LEAVE batch_loop;
        END IF;

        COMMIT;

        SELECT COALESCE(MAX(`batch_no`), 0) + 1 INTO v_batch_no
        FROM `bc48_5747_run_log` WHERE `job_name` = v_job_name;
        SET v_duration_ms = TIMESTAMPDIFF(MICROSECOND, v_start_ts, NOW(3)) DIV 1000;
        INSERT INTO `bc48_5747_run_log` (
            `job_name`, `batch_no`, `start_id`, `end_id`, `max_id_snapshot`,
            `affected_rows_cnt`, `status`, `duration_ms`, `started_at`, `finished_at`
        ) VALUES (
            v_job_name, v_batch_no, v_batch_start, v_batch_end, v_max_id,
            v_affected, 'SUCCESS', v_duration_ms, v_start_ts, NOW(3)
        );
    END WHILE batch_loop;

    SELECT RELEASE_LOCK(v_lock_name) INTO v_dummy;
END$$

DELIMITER ;

-- ============================================================================
-- 3. Event chính (chạy sau 1 phút, tự DISABLE cả 2 Event khi xong)
-- ============================================================================
USE `bc48`;

DROP EVENT IF EXISTS `ev_disable_rpt_5747_when_done`;
DROP EVENT IF EXISTS `ev_run_rpt_5747_file_summary`;

DELIMITER $$

CREATE EVENT `ev_run_rpt_5747_file_summary`
ON SCHEDULE EVERY 1 MINUTE
STARTS CURRENT_TIMESTAMP + INTERVAL 1 MINUTE
ENDS CURRENT_TIMESTAMP + INTERVAL 30 DAY
ON COMPLETION PRESERVE
ENABLE
DO
BEGIN
    DECLARE v_last_id       BIGINT UNSIGNED DEFAULT 0;
    DECLARE v_max_id        BIGINT UNSIGNED DEFAULT 0;
    DECLARE v_src_rows      BIGINT UNSIGNED DEFAULT 0;
    DECLARE v_tgt_rows      BIGINT UNSIGNED DEFAULT 0;
    DECLARE v_running       BIGINT DEFAULT 0;
    DECLARE v_failed_recent BIGINT DEFAULT 0;
    DECLARE v_last_ok_ts    DATETIME(3);

    UPDATE bc48.bc48_5747_run_log
    SET status = 'FAILED', error_code = 'STALE',
        error_message = 'Timeout / interrupted RUNNING log', finished_at = NOW(3)
    WHERE job_name = 'rpt_5747_file_summary' AND status = 'RUNNING'
      AND started_at < NOW(3) - INTERVAL 30 MINUTE;

    SELECT COUNT(*) INTO v_running FROM bc48.bc48_5747_run_log
    WHERE job_name = 'rpt_5747_file_summary' AND status = 'RUNNING';

    SELECT COALESCE(last_id, 0) INTO v_last_id FROM bc48.bc48_5747_checkpoint
    WHERE job_name = 'rpt_5747_file_summary';

    SELECT COALESCE(MAX(id), 0) INTO v_max_id FROM bc48.`5747_PCRT3`;

    IF v_running = 0 AND v_last_id < v_max_id THEN
        CALL bc48.sp_cap_nhat_rpt_5747_file_summary(250000, 10);
        SELECT COALESCE(last_id, 0) INTO v_last_id FROM bc48.bc48_5747_checkpoint
        WHERE job_name = 'rpt_5747_file_summary';
    END IF;

    SELECT MAX(COALESCE(finished_at, started_at)) INTO v_last_ok_ts
    FROM bc48.bc48_5747_run_log
    WHERE job_name = 'rpt_5747_file_summary' AND status = 'SUCCESS';

    SELECT COUNT(*) INTO v_failed_recent FROM bc48.bc48_5747_run_log f
    WHERE f.job_name = 'rpt_5747_file_summary' AND f.status = 'FAILED'
      AND COALESCE(f.finished_at, f.started_at) > COALESCE(v_last_ok_ts, TIMESTAMP('1970-01-01 00:00:00'));

    SELECT COUNT(*) INTO v_running FROM bc48.bc48_5747_run_log
    WHERE job_name = 'rpt_5747_file_summary' AND status = 'RUNNING';

    IF v_max_id > 0 AND v_last_id >= v_max_id AND v_running = 0 AND v_failed_recent = 0 THEN
        SELECT COUNT(*) INTO v_src_rows FROM bc48.`5747_PCRT3`;
        SELECT COALESCE(SUM(so_dong), 0) INTO v_tgt_rows FROM bc48.rpt_5747_file_summary;

        IF v_src_rows = v_tgt_rows THEN
            ALTER EVENT bc48.`ev_run_rpt_5747_file_summary` DISABLE;
            ALTER EVENT bc48.`ev_disable_rpt_5747_when_done` DISABLE;
        END IF;
    END IF;
END$$

CREATE EVENT `ev_disable_rpt_5747_when_done`
ON SCHEDULE EVERY 2 MINUTE
STARTS CURRENT_TIMESTAMP + INTERVAL 1 MINUTE
ENDS CURRENT_TIMESTAMP + INTERVAL 30 DAY
ON COMPLETION PRESERVE
ENABLE
DO
BEGIN
    DECLARE v_last_id       BIGINT UNSIGNED DEFAULT 0;
    DECLARE v_max_id        BIGINT UNSIGNED DEFAULT 0;
    DECLARE v_src_rows      BIGINT UNSIGNED DEFAULT 0;
    DECLARE v_tgt_rows      BIGINT UNSIGNED DEFAULT 0;
    DECLARE v_running       BIGINT DEFAULT 0;
    DECLARE v_failed_recent BIGINT DEFAULT 0;
    DECLARE v_last_ok_ts    DATETIME(3);

    UPDATE bc48.bc48_5747_run_log
    SET status = 'FAILED', error_code = 'STALE',
        error_message = 'Timeout / interrupted RUNNING log', finished_at = NOW(3)
    WHERE job_name = 'rpt_5747_file_summary' AND status = 'RUNNING'
      AND started_at < NOW(3) - INTERVAL 30 MINUTE;

    SELECT COALESCE(last_id, 0) INTO v_last_id FROM bc48.bc48_5747_checkpoint
    WHERE job_name = 'rpt_5747_file_summary';

    SELECT COALESCE(MAX(id), 0) INTO v_max_id FROM bc48.`5747_PCRT3`;

    SELECT COUNT(*) INTO v_running FROM bc48.bc48_5747_run_log
    WHERE job_name = 'rpt_5747_file_summary' AND status = 'RUNNING';

    SELECT MAX(COALESCE(finished_at, started_at)) INTO v_last_ok_ts
    FROM bc48.bc48_5747_run_log
    WHERE job_name = 'rpt_5747_file_summary' AND status = 'SUCCESS';

    SELECT COUNT(*) INTO v_failed_recent FROM bc48.bc48_5747_run_log f
    WHERE f.job_name = 'rpt_5747_file_summary' AND f.status = 'FAILED'
      AND COALESCE(f.finished_at, f.started_at) > COALESCE(v_last_ok_ts, TIMESTAMP('1970-01-01 00:00:00'));

    IF v_max_id > 0 AND v_last_id >= v_max_id AND v_running = 0 AND v_failed_recent = 0 THEN
        SELECT COUNT(*) INTO v_src_rows FROM bc48.`5747_PCRT3`;
        SELECT COALESCE(SUM(so_dong), 0) INTO v_tgt_rows FROM bc48.rpt_5747_file_summary;

        IF v_src_rows = v_tgt_rows THEN
            ALTER EVENT bc48.`ev_run_rpt_5747_file_summary` DISABLE;
            ALTER EVENT bc48.`ev_disable_rpt_5747_when_done` DISABLE;
        END IF;
    END IF;
END$$

DELIMITER ;

-- ============================================================================
-- 4. Chốt lịch bắt đầu sau 1 phút & kiểm tra trạng thái Event Scheduler
-- ============================================================================
ALTER EVENT `ev_run_rpt_5747_file_summary`
    STARTS CURRENT_TIMESTAMP + INTERVAL 1 MINUTE
    ENDS CURRENT_TIMESTAMP + INTERVAL 30 DAY
    ENABLE;

ALTER EVENT `ev_disable_rpt_5747_when_done`
    STARTS CURRENT_TIMESTAMP + INTERVAL 1 MINUTE
    ENDS CURRENT_TIMESTAMP + INTERVAL 30 DAY
    ENABLE;

SHOW VARIABLES LIKE 'event_scheduler';

SELECT EVENT_NAME, STATUS, LAST_EXECUTED
FROM information_schema.EVENTS
WHERE EVENT_SCHEMA = 'bc48'
  AND EVENT_NAME IN ('ev_run_rpt_5747_file_summary', 'ev_disable_rpt_5747_when_done');