"""POC пакетного пайплайна маркетинга на Apache Airflow 3.

Шаги:
  1. Чтение заказов и платежей из PostgreSQL (~1 млн строк, потоково, пачками).
  2. Чтение CSV-файла статусов доставки из файлового хранилища.
  3. Обогащение данными внешнего CRM API (нестабильный шаг, показывает retry).
  4. Анализ данных и ветвление: доля неуспешных платежей выше порога -> алерт,
     иначе -> формирование отчёта.
  5. Email-уведомления об успешном и неуспешном завершении всего пайплайна.

Параметры запуска (Trigger DAG w/ config):
  failed_share_threshold - порог доли неуспешных платежей (по умолчанию 0.05);
  force_fail              - принудительно уронить формирование отчёта, чтобы
                            показать retry и письмо о неуспешном завершении.
"""

from __future__ import annotations

import csv
import os
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.smtp.notifications.smtp import SmtpNotifier
from airflow.providers.smtp.operators.smtp import EmailOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Param, dag, task

DATA_DIR = Path("/opt/airflow/data")
REPORTS_DIR = DATA_DIR / "reports"
ALERT_EMAILS = os.environ.get("ALERT_EMAILS", "marketing-team@marketing.local").split(",")
FROM_EMAIL = "airflow@marketing.local"
BATCH_SIZE = 100_000

# --- Уведомления о завершении пайплайна (уровень DAG run) -------------------
notify_success = SmtpNotifier(
    from_email=FROM_EMAIL,
    to=ALERT_EMAILS,
    subject="[OK] {{ dag.dag_id }}: пайплайн выполнен успешно",
    html_content=(
        "<p>Пайплайн <b>{{ dag.dag_id }}</b> завершился успешно.</p>"
        "<p>Run: {{ run_id }}</p>"
    ),
)
notify_failure = SmtpNotifier(
    from_email=FROM_EMAIL,
    to=ALERT_EMAILS,
    subject="[FAILED] {{ dag.dag_id }}: пайплайн завершился с ошибкой",
    html_content=(
        "<p>Пайплайн <b>{{ dag.dag_id }}</b> упал.</p>"
        "<p>Run: {{ run_id }}</p>"
        "<p>Проверьте логи упавших задач в Airflow UI.</p>"
    ),
)

# --- Retry-политика по умолчанию для всех шагов ------------------------------
default_args = {
    "owner": "marketing-data",
    "retries": 3,
    "retry_delay": timedelta(seconds=5),
    "retry_exponential_backoff": True,  # 5s -> 10s -> 20s ...
    "max_retry_delay": timedelta(minutes=1),
    "execution_timeout": timedelta(minutes=30),
}


@dag(
    dag_id="marketing_batch_pipeline",
    description="Объединение заказов, платежей и доставок в маркетинговый отчёт",
    schedule="0 3 * * *",  # каждую ночь в 03:00; можно запускать и вручную
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    on_success_callback=[notify_success],
    on_failure_callback=[notify_failure],
    params={
        "failed_share_threshold": Param(0.05, type="number", minimum=0, maximum=1),
        "force_fail": Param(False, type="boolean"),
    },
    tags=["marketing", "poc"],
)
def marketing_batch_pipeline():
    @task
    def extract_orders() -> dict:
        """Потоковое чтение заказов с платежами из PostgreSQL пачками по BATCH_SIZE."""
        hook = PostgresHook(postgres_conn_id="marketing_db")
        conn = hook.get_conn()
        rows = 0
        revenue = 0.0
        payment_statuses: Counter = Counter()
        revenue_by_city: Counter = Counter()
        try:
            # Именованный курсор = server-side cursor: строки не грузятся в память разом.
            with conn.cursor(name="orders_stream") as cur:
                cur.itersize = BATCH_SIZE
                cur.execute(
                    """
                    SELECT o.amount, p.status, u.city
                    FROM orders o
                    JOIN payments p ON p.order_id = o.order_id
                    JOIN users u    ON u.user_id  = o.user_id
                    """
                )
                while batch := cur.fetchmany(BATCH_SIZE):
                    for amount, pay_status, city in batch:
                        rows += 1
                        payment_statuses[pay_status] += 1
                        if pay_status == "paid":
                            revenue += float(amount)
                            revenue_by_city[city] += float(amount)
                    print(f"Прочитано строк: {rows}")
        finally:
            conn.close()
        return {
            "rows": rows,
            "revenue": round(revenue, 2),
            "payment_statuses": dict(payment_statuses),
            "revenue_by_city": {k: round(v, 2) for k, v in revenue_by_city.items()},
        }

    @task
    def extract_delivery_statuses() -> dict:
        """Чтение CSV со статусами доставок из файлового хранилища."""
        path = DATA_DIR / "delivery_statuses.csv"
        statuses: Counter = Counter()
        with path.open(encoding="utf-8") as f:
            for row in csv.DictReader(f):
                statuses[row["status"]] += 1
        print(f"Статусы доставок: {dict(statuses)}")
        return dict(statuses)

    @task(retries=4, retry_delay=timedelta(seconds=3))
    def enrich_from_crm(ti=None) -> dict:
        """Имитация нестабильного внешнего API: первые две попытки падают.

        Показывает, что retry-политика переопределяется на уровне шага
        и что пайплайн переживает временные сбои внешних систем.
        """
        if ti.try_number <= 2:
            raise ConnectionError(f"CRM API недоступен (попытка {ti.try_number})")
        return {"vip_campaign_active": True}

    @task.branch
    def analyze(orders: dict, deliveries: dict, crm: dict, params=None) -> str:
        """Анализ данных и выбор ветки пайплайна."""
        total = orders["rows"] or 1
        failed_share = orders["payment_statuses"].get("failed", 0) / total
        threshold = params["failed_share_threshold"]
        print(f"Доля неуспешных платежей: {failed_share:.2%}, порог: {threshold:.2%}")
        if failed_share > threshold:
            return "notify_payment_anomaly"
        return "build_report"

    @task
    def build_report(orders: dict, deliveries: dict, params=None, run_id=None) -> str:
        if params["force_fail"]:
            raise RuntimeError("force_fail=true: имитация ошибки формирования отчёта")
        REPORTS_DIR.mkdir(parents=True, exist_ok=True)
        path = REPORTS_DIR / f"marketing_report_{datetime.now():%Y-%m-%d}_{run_id}.csv"
        with path.open("w", encoding="utf-8", newline="") as f:
            w = csv.writer(f)
            w.writerow(["metric", "key", "value"])
            w.writerow(["orders", "total", orders["rows"]])
            w.writerow(["revenue", "total", orders["revenue"]])
            for k, v in orders["payment_statuses"].items():
                w.writerow(["payments", k, v])
            for k, v in sorted(orders["revenue_by_city"].items()):
                w.writerow(["revenue_by_city", k, v])
            for k, v in deliveries.items():
                w.writerow(["deliveries", k, v])
        print(f"Отчёт сохранён: {path}")
        return str(path)

    notify_payment_anomaly = EmailOperator(
        task_id="notify_payment_anomaly",
        conn_id="smtp_default",
        from_email=FROM_EMAIL,
        to=ALERT_EMAILS,
        subject="[ANOMALY] Доля неуспешных платежей выше порога",
        html_content=(
            "<p>Пайплайн обнаружил аномалию в платежах. Отчёт не сформирован, "
            "данные требуют проверки.</p><p>Run: {{ run_id }}</p>"
        ),
    )

    done = EmptyOperator(task_id="done", trigger_rule="none_failed_min_one_success")

    orders = extract_orders()
    deliveries = extract_delivery_statuses()
    crm = enrich_from_crm()
    branch = analyze(orders, deliveries, crm)
    report = build_report(orders, deliveries)

    branch >> [report, notify_payment_anomaly]
    [report, notify_payment_anomaly] >> done


marketing_batch_pipeline()
