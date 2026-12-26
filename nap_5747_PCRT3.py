# chạy độc lập (ví dụ lưu là nap_5747_PCRT3.py, đặt cùng thư mục với .env),
# giữ nguyên cơ chế SQLALCHEMY_BINDS_BC48 + SKIP_EXTENSIONS_IMPORT + get_bc48_engine()
# và bổ sung connect_args={"local_infile": 1} cho bc48_engine để nạp file CSV ~5GB vào bảng 5747_PCRT3.

# Cách chạy trên terminal,
# 1. Mở Terminal: cd /Users/lequocvan/Downloads/Cham_cong_Ngoai_gio
# 2. Kích hoạt môi trường ảo: source venv/bin/activate
# 3. Tạo thư mục: mkdir -p ./tmp_5747 ./logs ./uploads_manual/archive
# 4. Chạy
#python -m py_compile nap_5747_PCRT3.py
#nohup env SKIP_EXTENSIONS_IMPORT=1 python -u nap_5747_PCRT3.py ./uploads_manual \
#  --tmp-dir ./tmp_5747 \
#  --ghi-chu "Tra loi 5747 PCRT3 - uploads_manual" \
#  --max-retries 3 \
#  --skip-failed-parts \
#  --archive-dir ./uploads_manual/archive \
#  > ./logs/nap_5747_PCRT3.log 2>&1 &

# Theo dõi log trực tiếp
#tail -f ./logs/nap_5747_PCRT3.log

#lệnh sau chưa thử chạy:
#SKIP_EXTENSIONS_IMPORT=1 python nap_5747_PCRT3.py ./uploads_manual \
#  --tmp-dir /data/tmp_5747 \
#  --ghi-chu "Tra loi 5747 PCRT3 - uploads_manual" \
#  --max-retries 3 \
#  --skip-failed-parts \
#  --archive-dir ./uploads_manual/archive


from __future__ import annotations

import argparse
import csv
import gc
import hashlib
import os
import re
import shutil
import tempfile
import time
from pathlib import Path
from typing import Any

from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.engine.url import make_url

# --- ĐƯỜNG DẪN CƠ SỞ THEO VỊ TRÍ FILE (cùng cấp với .env và uploads_manual) ---
BASE_DIR = Path(__file__).resolve().parent
ENV_FILE = BASE_DIR / ".env"

load_dotenv(dotenv_path=ENV_FILE if ENV_FILE.exists() else None)

PCRT3_5747_COLUMNS = [
    "SOURCE_BANK_CODE",
    "SOURCE_BANK_NAME",
    "TNX_SOURCE_REF",
    "TNX_DATE_TIME",
    "TNX_CURRENCY",
    "TNX_VND_AMOUNT",
    "TNX_TYPE_CODE",
    "REPORT_FILE_NAME",
]

# Các cột tối thiểu phải có trong file CSV; SOURCE_BANK_NAME và TNX_CURRENCY có thể vắng mặt/rỗng
REQUIRED_PCRT3_5747_COLUMNS = [
    "SOURCE_BANK_CODE",
    "TNX_SOURCE_REF",
    "TNX_DATE_TIME",
    "TNX_VND_AMOUNT",
    "TNX_TYPE_CODE",
    "REPORT_FILE_NAME",
]

ILLEGAL_CTRL_RE = re.compile(r"[\x00-\x08\x0b-\x0c\x0e-\x1f\x7f]")


def _load_extensions_db():
    """Chỉ thử import extensions.db khi không đặt SKIP_EXTENSIONS_IMPORT=1."""
    if os.getenv("SKIP_EXTENSIONS_IMPORT", "1").strip() == "1":
        return None
    try:
        from extensions import db as ext_db
        return ext_db
    except Exception as exc:
        print(
            f">>> [INFO] Bỏ qua extensions.db khi chạy độc lập ({exc}). Dùng SQLALCHEMY_BINDS_BC48.",
            flush=True,
        )
        return None


db = _load_extensions_db()


def _resolve_bc48_db_uri_from_env() -> str | None:
    """Chỉ lấy URI dành riêng cho DB bc48 từ .env."""
    for key in ("SQLALCHEMY_BINDS_BC48", "SQLALCHEMY_BINDS_bc48"):
        val = (os.getenv(key) or "").strip()
        if val:
            return val
    return None


def _build_standalone_engine(db_uri: str | None) -> Engine | None:
    if not db_uri:
        return None
    connect_args: dict[str, Any] = {}
    try:
        url = make_url(db_uri)
        if "pymysql" in (url.drivername or ""):
            connect_args["local_infile"] = 1
    except Exception:
        pass
    return create_engine(
        db_uri,
        pool_pre_ping=True,
        pool_recycle=1800,
        connect_args=connect_args,
    )


BC48_DB_URI = _resolve_bc48_db_uri_from_env()
bc48_engine = _build_standalone_engine(BC48_DB_URI)


def get_bc48_engine(target_db=None) -> Engine:
    active_db = target_db if target_db is not None else db
    if active_db is not None:
        for bind_name in ("BC48", "db_bc48"):
            try:
                return active_db.get_engine(bind_key=bind_name)
            except TypeError:
                try:
                    return active_db.get_engine(bind=bind_name)
                except Exception:
                    pass
            except Exception:
                pass

    if bc48_engine is not None:
        return bc48_engine

    raise ValueError(
        "Không tìm thấy SQLALCHEMY_BINDS_BC48 trong .env "
        "(và không lấy được bind BC48/db_bc48 từ Flask-SQLAlchemy)."
    )


def _clean_text(val: str | None, max_len: int | None = None) -> str | None:
    if val is None:
        return None
    s = ILLEGAL_CTRL_RE.sub("", str(val)).strip()
    if not s or s.upper() in ("NA", "N/A", "NULL", "NONE"):
        return None
    return s[:max_len] if max_len else s


def _normalize_amount(val: str | None) -> str | None:
    s = _clean_text(val, max_len=64)
    if not s:
        return None
    return s.replace(",", "")


def _file_fingerprint(file_path: Path) -> str:
    """Dấu vân tay nhanh (size + đầu/cuối file) để nhận diện file 5GB khi resume."""
    stat = file_path.stat()
    h = hashlib.sha256()
    h.update(f"{stat.st_size}".encode("utf-8"))
    with open(file_path, "rb") as f:
        h.update(f.read(1024 * 1024))
        if stat.st_size > 1024 * 1024:
            f.seek(max(0, stat.st_size - 1024 * 1024))
            h.update(f.read(1024 * 1024))
    return h.hexdigest()[:32]


def ensure_tables(conn) -> None:
    conn.execute(text("""
        CREATE TABLE IF NOT EXISTS `5747_PCRT3` (
            `id` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
            `SOURCE_BANK_CODE` VARCHAR(32) DEFAULT NULL,
            `SOURCE_BANK_NAME` VARCHAR(255) DEFAULT NULL,
            `TNX_SOURCE_REF` VARCHAR(128) DEFAULT NULL,
            `TNX_DATE_TIME` VARCHAR(64) DEFAULT NULL,
            `TNX_CURRENCY` VARCHAR(16) DEFAULT NULL,
            `TNX_VND_AMOUNT` VARCHAR(64) DEFAULT NULL,
            `TNX_TYPE_CODE` VARCHAR(64) DEFAULT NULL,
            `REPORT_FILE_NAME` VARCHAR(255) DEFAULT NULL,
            `ten_file_goc` VARCHAR(255) NOT NULL,
            `ghi_chu_5747` VARCHAR(500) DEFAULT NULL,
            PRIMARY KEY (`id`),
            KEY `idx_5747_tfg` (`ten_file_goc`(100)),
            KEY `idx_5747_ref` (`TNX_SOURCE_REF`(64)),
            KEY `idx_5747_rpt` (`REPORT_FILE_NAME`(100))
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci
    """))

    conn.execute(text("""
        CREATE TABLE IF NOT EXISTS `5747_PCRT3_LOAD_LOG` (
            `id` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
            `ten_file_goc` VARCHAR(255) NOT NULL,
            `file_fingerprint` VARCHAR(64) NOT NULL,
            `part_index` INT NOT NULL,
            `part_name` VARCHAR(255) NOT NULL,
            `rows_in_part` BIGINT UNSIGNED NOT NULL DEFAULT 0,
            `status` VARCHAR(16) NOT NULL DEFAULT 'PENDING',
            `method` VARCHAR(32) DEFAULT NULL,
            `attempts` INT UNSIGNED NOT NULL DEFAULT 0,
            `error_msg` TEXT DEFAULT NULL,
            `created_at` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            `updated_at` TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
            PRIMARY KEY (`id`),
            UNIQUE KEY `uq_file_fp_part` (`ten_file_goc`(150), `file_fingerprint`, `part_index`),
            KEY `idx_status` (`status`)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci
    """))


def _get_part_logs(conn, pure_filename: str, fingerprint: str) -> dict[int, dict[str, Any]]:
    rows = conn.execute(
        text("""
            SELECT part_index, status, rows_in_part, attempts, method, error_msg
            FROM `5747_PCRT3_LOAD_LOG`
            WHERE ten_file_goc = :fname AND file_fingerprint = :fp
        """),
        {"fname": pure_filename, "fp": fingerprint},
    ).mappings().all()
    return {int(r["part_index"]): dict(r) for r in rows}


def _upsert_part_log(
    conn,
    pure_filename: str,
    fingerprint: str,
    part_index: int,
    part_name: str,
    rows_in_part: int,
    status: str,
    method: str | None = None,
    error_msg: str | None = None,
    inc_attempts: bool = False,
) -> None:
    conn.execute(
        text("""
            INSERT INTO `5747_PCRT3_LOAD_LOG` (
                ten_file_goc, file_fingerprint, part_index, part_name,
                rows_in_part, status, method, attempts, error_msg
            ) VALUES (
                :fname, :fp, :pidx, :pname,
                :rows_cnt, :status, :method, :init_att, :err
            )
            ON DUPLICATE KEY UPDATE
                part_name = VALUES(part_name),
                rows_in_part = VALUES(rows_in_part),
                status = VALUES(status),
                method = COALESCE(VALUES(method), method),
                attempts = attempts + :inc_att,
                error_msg = VALUES(error_msg)
        """),
        {
            "fname": pure_filename,
            "fp": fingerprint,
            "pidx": part_index,
            "pname": part_name,
            "rows_cnt": rows_in_part,
            "status": status,
            "method": method,
            "init_att": 1 if inc_attempts else 0,
            "inc_att": 1 if inc_attempts else 0,
            "err": (error_msg[:4000] if error_msg else None),
        },
    )


def _split_csv_to_parts(
    src_path: Path,
    pure_filename: str,
    ghi_chu: str,
    tmp_dir: Path,
    lines_per_part: int = 1_000_000,
) -> tuple[list[tuple[int, Path, int]], int]:
    """Đọc streaming file CSV lớn và tách thành các part TSV (UTF-8, \\N cho NULL) để nạp an toàn."""
    parts: list[tuple[int, Path, int]] = []
    total_rows = 0
    part_idx = 0
    part_rows = 0
    part_rows_prev = 0
    out_file = None
    writer = None
    current_path: Path | None = None

    def open_new_part(idx: int):
        p = tmp_dir / f"{pure_filename}.part{idx:04d}.tsv"
        f = open(p, "w", encoding="utf-8", newline="", buffering=1024 * 1024)
        w = csv.writer(
            f,
            delimiter="\t",
            quoting=csv.QUOTE_MINIMAL,
            escapechar="\\",
            lineterminator="\n",
        )
        return p, f, w

    with open(src_path, "r", encoding="utf-8-sig", errors="replace", newline="", buffering=1024 * 1024) as f_in:
        reader = csv.DictReader(f_in)
        if not reader.fieldnames:
            raise ValueError(f"File CSV không có header: {src_path}")

        header_map = {h.strip().upper(): h for h in reader.fieldnames if h}
        missing_required = [c for c in REQUIRED_PCRT3_5747_COLUMNS if c not in header_map]
        if missing_required:
            raise ValueError(
                f"Thiếu cột bắt buộc trong {pure_filename}: {', '.join(missing_required)}"
            )

        optional_missing = [c for c in PCRT3_5747_COLUMNS if c not in header_map]
        if optional_missing:
            print(
                f"    - [INFO] {pure_filename} thiếu cột tùy chọn ({', '.join(optional_missing)}) -> gán NULL.",
                flush=True,
            )

        def _col(row_dict: dict[str, Any], name: str) -> str | None:
            key = header_map.get(name)
            return row_dict.get(key) if key else None

        for row in reader:
            if part_rows == 0:
                if out_file and current_path is not None:
                    out_file.close()
                    parts.append((part_idx, current_path, part_rows_prev))
                part_idx += 1
                current_path, out_file, writer = open_new_part(part_idx)
                part_rows_prev = 0

            raw_values = [
                _clean_text(_col(row, "SOURCE_BANK_CODE"), 32),
                _clean_text(_col(row, "SOURCE_BANK_NAME"), 255),
                _clean_text(_col(row, "TNX_SOURCE_REF"), 128),
                _clean_text(_col(row, "TNX_DATE_TIME"), 64),
                _clean_text(_col(row, "TNX_CURRENCY"), 16),
                _normalize_amount(_col(row, "TNX_VND_AMOUNT")),
                _clean_text(_col(row, "TNX_TYPE_CODE"), 64),
                _clean_text(_col(row, "REPORT_FILE_NAME"), 255),
                pure_filename,
                ghi_chu,
            ]
            safe_values = [
                "\\N" if v is None else v.replace("\t", " ").replace("\r", " ").replace("\n", " ")
                for v in raw_values
            ]
            writer.writerow(safe_values)
            part_rows += 1
            part_rows_prev = part_rows
            total_rows += 1

            if part_rows >= lines_per_part:
                part_rows = 0

    if out_file and current_path is not None:
        out_file.close()
        parts.append((part_idx, current_path, part_rows))

    return parts, total_rows


def _load_part_to_mysql(
    engine: Engine,
    part_path: Path,
    pure_filename: str,
    ghi_chu: str,
    prefer_executemany: bool = False,
    batch_size: int = 25000,
) -> str:
    raw_conn = engine.raw_connection()
    try:
        cursor = raw_conn.cursor()
        try:
            if not prefer_executemany:
                cursor.execute("SET SESSION local_infile = 1")
                sql = """
                    LOAD DATA LOCAL INFILE %s
                    INTO TABLE `5747_PCRT3`
                    CHARACTER SET utf8mb4
                    FIELDS TERMINATED BY '\\t' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '\\\\'
                    LINES TERMINATED BY '\\n'
                    (
                        `SOURCE_BANK_CODE`,
                        `SOURCE_BANK_NAME`,
                        `TNX_SOURCE_REF`,
                        `TNX_DATE_TIME`,
                        `TNX_CURRENCY`,
                        `TNX_VND_AMOUNT`,
                        `TNX_TYPE_CODE`,
                        `REPORT_FILE_NAME`,
                        `ten_file_goc`,
                        `ghi_chu_5747`
                    )
                """
                cursor.execute(sql, (str(part_path),))
                raw_conn.commit()
                return "LOAD_DATA_LOCAL_INFILE"
            raise RuntimeError("Prefer executemany")
        except Exception:
            raw_conn.rollback()
            insert_sql = """
                INSERT INTO `5747_PCRT3` (
                    `SOURCE_BANK_CODE`, `SOURCE_BANK_NAME`, `TNX_SOURCE_REF`,
                    `TNX_DATE_TIME`, `TNX_CURRENCY`, `TNX_VND_AMOUNT`,
                    `TNX_TYPE_CODE`, `REPORT_FILE_NAME`, `ten_file_goc`, `ghi_chu_5747`
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """
            batch: list[tuple[Any, ...]] = []
            with open(part_path, "r", encoding="utf-8", newline="", buffering=1024 * 1024) as f:
                reader = csv.reader(f, delimiter="\t", escapechar="\\")
                for row in reader:
                    if not row:
                        continue
                    row = (row + ["\\N"] * 10)[:10]
                    row[8] = pure_filename
                    row[9] = ghi_chu
                    cleaned = tuple(None if (v is None or v == "" or v == "\\N") else v for v in row)
                    batch.append(cleaned)
                    if len(batch) >= batch_size:
                        cursor.executemany(insert_sql, batch)
                        raw_conn.commit()
                        batch.clear()
            if batch:
                cursor.executemany(insert_sql, batch)
                raw_conn.commit()
            return "EXECUTEMANY_FALLBACK"
        finally:
            cursor.close()
    finally:
        raw_conn.close()


def import_csv_file(
    file_path: Path,
    ghi_chu_5747: str,
    tmp_root: Path | None = None,
    lines_per_part: int = 1_000_000,
    force_reload: bool = False,
    max_retries: int = 2,
    skip_failed_parts: bool = False,
    prefer_executemany: bool = False,
) -> dict[str, Any]:
    t0 = time.time()
    pure_filename = file_path.name
    fingerprint = _file_fingerprint(file_path)
    engine = get_bc48_engine()
    tmp_dir = Path(tempfile.mkdtemp(prefix="pcrt3_5747_", dir=str(tmp_root) if tmp_root else None))

    stats: dict[str, Any] = {
        "file": pure_filename,
        "fingerprint": fingerprint,
        "parsed_rows": 0,
        "parts_total": 0,
        "parts_success": 0,
        "parts_skipped": 0,
        "parts_failed": 0,
        "db_rows": 0,
        "elapsed_sec": 0.0,
        "status": "OK",
    }

    try:
        with engine.connect() as conn:
            ensure_tables(conn)
            existing_logs = _get_part_logs(conn, pure_filename, fingerprint)
            if force_reload:
                conn.execute(
                    text("DELETE FROM `5747_PCRT3` WHERE ten_file_goc = :fname"),
                    {"fname": pure_filename},
                )
                conn.execute(
                    text("""
                        DELETE FROM `5747_PCRT3_LOAD_LOG`
                        WHERE ten_file_goc = :fname AND file_fingerprint = :fp
                    """),
                    {"fname": pure_filename, "fp": fingerprint},
                )
                existing_logs = {}
            conn.commit()

        parts, total_rows = _split_csv_to_parts(
            src_path=file_path,
            pure_filename=pure_filename,
            ghi_chu=ghi_chu_5747,
            tmp_dir=tmp_dir,
            lines_per_part=lines_per_part,
        )
        stats["parsed_rows"] = total_rows
        stats["parts_total"] = len(parts)

        for part_idx, part_path, rows_in_part in parts:
            prev = existing_logs.get(part_idx)
            if prev and prev.get("status") == "SUCCESS":
                stats["parts_skipped"] += 1
                print(f"    - Part {part_idx}/{len(parts)} đã SUCCESS -> BỎ QUA", flush=True)
                part_path.unlink(missing_ok=True)
                continue

            loaded = False
            last_err: str | None = None
            method_used: str | None = None

            for attempt in range(1, max_retries + 1):
                try:
                    method_used = _load_part_to_mysql(
                        engine=engine,
                        part_path=part_path,
                        pure_filename=pure_filename,
                        ghi_chu=ghi_chu_5747,
                        prefer_executemany=prefer_executemany,
                    )
                    with engine.connect() as conn:
                        _upsert_part_log(
                            conn=conn,
                            pure_filename=pure_filename,
                            fingerprint=fingerprint,
                            part_index=part_idx,
                            part_name=part_path.name,
                            rows_in_part=rows_in_part,
                            status="SUCCESS",
                            method=method_used,
                            error_msg=None,
                            inc_attempts=True,
                        )
                        conn.commit()
                    stats["parts_success"] += 1
                    loaded = True
                    print(
                        f"    - Part {part_idx}/{len(parts)} nạp xong (lần {attempt}, {method_used})",
                        flush=True,
                    )
                    break
                except Exception as exc:
                    last_err = str(exc)
                    print(
                        f"    - [WARN] Part {part_idx}/{len(parts)} lỗi lần {attempt}/{max_retries}: {last_err}",
                        flush=True,
                    )
                    time.sleep(min(5 * attempt, 15))

            if not loaded:
                stats["parts_failed"] += 1
                stats["status"] = "PARTIAL_FAILED"
                with engine.connect() as conn:
                    _upsert_part_log(
                        conn=conn,
                        pure_filename=pure_filename,
                        fingerprint=fingerprint,
                        part_index=part_idx,
                        part_name=part_path.name,
                        rows_in_part=rows_in_part,
                        status="FAILED",
                        method=method_used,
                        error_msg=last_err,
                        inc_attempts=True,
                    )
                    conn.commit()

                if not skip_failed_parts:
                    raise RuntimeError(f"Dừng tại part {part_idx}/{len(parts)} do lỗi: {last_err}")
                print(
                    f"    - [SKIP_FAILED] Bỏ qua part {part_idx}/{len(parts)} và tiếp tục các part sau.",
                    flush=True,
                )

            part_path.unlink(missing_ok=True)
            gc.collect()

        with engine.connect() as conn:
            db_count = conn.execute(
                text("SELECT COUNT(*) FROM `5747_PCRT3` WHERE ten_file_goc = :fname"),
                {"fname": pure_filename},
            ).scalar()

        stats["db_rows"] = int(db_count or 0)
        stats["elapsed_sec"] = round(time.time() - t0, 2)
        return stats
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)


def _print_summary(summaries: list[dict[str, Any]]) -> None:
    print("\n" + "=" * 96, flush=True)
    print(
        f"{'FILE':<36} {'STATUS':<14} {'PARSED':>11} {'DB_ROWS':>11} {'OK/SKIP/FAIL':>14} {'SEC':>7}",
        flush=True,
    )
    print("-" * 96, flush=True)
    tot_parsed = tot_db = tot_ok = tot_fail = 0
    for s in summaries:
        osf = f"{s['parts_success']}/{s['parts_skipped']}/{s['parts_failed']}"
        print(
            f"{s['file'][:36]:<36} {s['status']:<14} {s['parsed_rows']:>11,} {s['db_rows']:>11,} {osf:>14} {s['elapsed_sec']:>7.1f}",
            flush=True,
        )
        tot_parsed += s["parsed_rows"]
        tot_db += s["db_rows"]
        tot_ok += 1 if s["parts_failed"] == 0 else 0
        tot_fail += 1 if s["parts_failed"] > 0 else 0
    print("-" * 96, flush=True)
    print(
        f"Tổng file: {len(summaries)} | OK: {tot_ok} | Có part lỗi: {tot_fail} | Parsed: {tot_parsed:,} | DB rows: {tot_db:,}",
        flush=True,
    )
    print("=" * 96, flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="Nạp file CSV 5GB lỗi cấp trên vào MySQL 8 bảng 5747_PCRT3")
    parser.add_argument(
        "input_path",
        nargs="?",
        default=str(BASE_DIR / "uploads_manual"),
        help="Đường dẫn file CSV hoặc thư mục CSV (mặc định: uploads_manual)",
    )
    parser.add_argument("--ghi-chu", default="File tra loi cap tren - 5747_PCRT3", help="Giá trị cột ghi_chu_5747")
    parser.add_argument("--lines-per-part", type=int, default=1_000_000, help="Số dòng mỗi file tạm")
    parser.add_argument("--tmp-dir", default=None, help="Thư mục tạm (ưu tiên ổ đĩa trống lớn)")
    parser.add_argument("--force-reload", action="store_true", help="Xóa dữ liệu & log cũ của file rồi nạp lại từ đầu")
    parser.add_argument("--max-retries", type=int, default=2, help="Số lần thử lại mỗi part khi lỗi")
    parser.add_argument("--skip-failed-parts", action="store_true", help="Ghi FAILED và bỏ qua để nạp tiếp các part sau")
    parser.add_argument("--prefer-executemany", action="store_true", help="Bỏ qua LOAD DATA LOCAL INFILE, dùng executemany")
    parser.add_argument("--archive-dir", default=None, help="Thư mục chuyển file sau khi nạp (chỉ khi không có part FAILED)")
    args = parser.parse_args()

    target = Path(args.input_path)
    if not target.is_absolute() and not target.exists():
        candidate = BASE_DIR / target
        if candidate.exists():
            target = candidate
    target = target.resolve()
    if not target.exists():
        raise FileNotFoundError(f"Không tìm thấy đường dẫn: {target}")

    tmp_root = Path(args.tmp_dir).resolve() if args.tmp_dir else None
    archive_dir = Path(args.archive_dir).resolve() if args.archive_dir else None
    if archive_dir:
        archive_dir.mkdir(parents=True, exist_ok=True)

    if target.is_file():
        files = [target]
    else:
        files = sorted(
            p for p in target.iterdir()
            if p.is_file()
            and p.suffix.lower() == ".csv"
            and (archive_dir is None or p.parent != archive_dir)
        )

    if not files:
        print(f"Không có file .csv nào trong: {target}", flush=True)
        return

    summaries: list[dict[str, Any]] = []
    for f_path in files:
        print(f"\n>>> Bắt đầu nạp: {f_path.name}", flush=True)
        info = import_csv_file(
            file_path=f_path,
            ghi_chu_5747=args.ghi_chu,
            tmp_root=tmp_root,
            lines_per_part=args.lines_per_part,
            force_reload=args.force_reload,
            max_retries=args.max_retries,
            skip_failed_parts=args.skip_failed_parts,
            prefer_executemany=args.prefer_executemany,
        )
        summaries.append(info)
        if archive_dir and info["parts_failed"] == 0:
            shutil.move(str(f_path), str(archive_dir / f_path.name))

    _print_summary(summaries)


if __name__ == "__main__":
    main()
