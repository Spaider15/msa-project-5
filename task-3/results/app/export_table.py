"""Экспорт одной таблицы PostgreSQL в CSV за день.

Используется COPY ... TO STDOUT: PostgreSQL сам формирует CSV и отдаёт его потоком,
поэтому даже миллион строк не загружается в память приложения.

Переменные окружения:
  PGHOST, PGPORT, PGDATABASE, PGUSER, PGPASSWORD - подключение к БД;
  EXPORT_TABLE   - таблица (по умолчанию shipments);
  DATE_COLUMN    - колонка с датой для отбора строк за день (по умолчанию created_at,
                   пусто - выгрузить таблицу целиком);
  EXPORT_DATE    - дата выгрузки YYYY-MM-DD (по умолчанию сегодня);
  OUTPUT_DIR     - каталог для файлов (по умолчанию /export).
"""

import json
import logging
import os
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import psycopg
from psycopg import sql


class JsonFormatter(logging.Formatter):
    def format(self, record):
        payload = {
            "ts": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "msg": record.getMessage(),
        }
        payload.update(getattr(record, "extra_fields", {}))
        return json.dumps(payload, ensure_ascii=False)


handler = logging.StreamHandler(sys.stdout)
handler.setFormatter(JsonFormatter())
log = logging.getLogger("exporter")
log.addHandler(handler)
log.setLevel(logging.INFO)


def main() -> int:
    table = os.environ.get("EXPORT_TABLE", "shipments")
    date_column = os.environ.get("DATE_COLUMN", "created_at")
    export_date = date.fromisoformat(os.environ.get("EXPORT_DATE") or date.today().isoformat())
    out_dir = Path(os.environ.get("OUTPUT_DIR", "/export"))
    out_dir.mkdir(parents=True, exist_ok=True)

    final_path = out_dir / f"{table}_{export_date.isoformat()}.csv"
    tmp_path = final_path.with_suffix(".csv.part")

    if date_column:
        query = sql.SQL(
            "COPY (SELECT * FROM {table} WHERE {col} >= {start} AND {col} < {end} ORDER BY {col}) "
            "TO STDOUT WITH (FORMAT csv, HEADER true)"
        ).format(
            table=sql.Identifier(table),
            col=sql.Identifier(date_column),
            start=sql.Literal(export_date),
            end=sql.Literal(export_date + timedelta(days=1)),
        )
    else:
        query = sql.SQL("COPY {table} TO STDOUT WITH (FORMAT csv, HEADER true)").format(
            table=sql.Identifier(table)
        )

    log.info("export started", extra={"extra_fields": {"table": table, "date": str(export_date)}})
    started = time.monotonic()
    size = 0
    with psycopg.connect(connect_timeout=10) as conn, conn.cursor() as cur:
        with tmp_path.open("wb") as f, cur.copy(query) as copy:
            for chunk in copy:
                f.write(chunk)
                size += len(chunk)
    # Атомарная замена: аналитики никогда не увидят недописанный файл.
    tmp_path.replace(final_path)

    with final_path.open("rb") as f:
        rows = max(sum(1 for _ in f) - 1, 0)

    log.info(
        "export finished",
        extra={
            "extra_fields": {
                "table": table,
                "file": str(final_path),
                "rows": rows,
                "bytes": size,
                "duration_sec": round(time.monotonic() - started, 2),
            }
        },
    )
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:  # ненулевой код -> Kubernetes считает Job упавшим и повторяет
        log.error("export failed", extra={"extra_fields": {"error": repr(exc)}})
        sys.exit(1)
