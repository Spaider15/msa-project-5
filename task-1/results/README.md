# Задание 1. Выбор и реализация решения для пакетной обработки данных

## Выбранное решение: Apache Airflow 3

Маркетингу нужно регулярно собирать данные из нескольких источников (CSV-файлы доставок, PostgreSQL с заказами, платежами и пользователями, Kafka с событиями изменения заказов), гибко строить пайплайн, интегрироваться с внешними API, BigQuery, Redshift, Kafka и Spark, иметь мониторинг и оповещения. Объём одного запуска около 1 млн записей.

Это задача **оркестрации** пакетных пайплайнов, а не "тяжёлых" вычислений. Миллион строк спокойно обрабатывается одним воркером, а если объёмы вырастут, тяжёлые шаги выносятся в Spark/BigQuery, и Airflow только запускает их и следит за результатом. Поэтому выбран Apache Airflow.

### Сравнение с альтернативами

| Критерий | Apache Airflow | Prefect | Dagster | Spring Batch | Apache NiFi |
|---|---|---|---|---|---|
| Пайплайн как код (Python) | да | да | да | Java | нет, визуальный поток |
| Готовые интеграции BigQuery / Redshift / Kafka / Spark | да, официальные provider-пакеты | частично | частично | нет, писать самим | частично |
| Ветвление и условия | да | да | да | да (decider) | да |
| Запуск по событию | да (Assets, AssetWatcher, сенсоры, REST API) | да | да | нет, нужен внешний планировщик | да |
| Retry, fallback, email из коробки | да | да | частично | retry/skip да, email нет | частично |
| UI мониторинга запусков | да | да | да | нет (Spring Cloud Data Flow отдельно) | да |
| Managed-сервисы в облаке | Cloud Composer (GCP), MWAA (AWS), Astronomer | Prefect Cloud | Dagster+ | нет | нет |
| Зрелость и сообщество | самое большое | среднее | среднее | большое (Java) | среднее |

Prefect и Dagster удобны, но у них меньше готовых интеграций и нет managed-сервисов у крупных облачных провайдеров. Spring Batch хорош для одного Java-сервиса, но оркестрацию, расписание и UI пришлось бы строить самим. NiFi ориентирован на потоковую маршрутизацию данных и плохо подходит для отчётных пакетных пайплайнов, описанных кодом.

### Интеграция с BigQuery, Redshift, Kafka и Spark

У Airflow есть официальные provider-пакеты, поэтому писать клиентов не нужно:

- **BigQuery**: `apache-airflow-providers-google` (`BigQueryInsertJobOperator`, `GCSToBigQueryOperator`, `BigQueryCheckOperator`, `BigQueryHook`).
- **Redshift**: `apache-airflow-providers-amazon` (`RedshiftSQLOperator`, `RedshiftDataOperator`, `S3ToRedshiftOperator`, `RedshiftClusterSensor`).
- **Kafka**: `apache-airflow-providers-apache-kafka` (`ConsumeFromTopicOperator`, `ProduceToTopicOperator`, `AwaitMessageSensor`, `AwaitMessageTrigger`). Цепочку событий изменения заказов можно вычитывать пачкой в начале запуска или запускать DAG по сообщению.
- **Spark**: `apache-airflow-providers-apache-spark` (`SparkSubmitOperator`, `SparkSqlOperator`), для Kubernetes `SparkKubernetesOperator`, для GCP `DataprocSubmitJobOperator`, для AWS `EmrAddStepsOperator`.
- **Внешние API**: `apache-airflow-providers-http` (`HttpOperator`, `HttpSensor`) или обычная Python-задача.

### Ветвление, условия и event-triggers

- Ветвление: `@task.branch` / `BranchPythonOperator`, `ShortCircuitOperator`, `trigger_rule` для слияния веток. В POC используется `@task.branch`.
- Динамические пайплайны: dynamic task mapping (`.expand()`), например по одной задаче на каждый файл или регион.
- События: data-aware scheduling через **Assets** (DAG запускается, когда другой DAG обновил данные), `AssetWatcher` с триггерами очередей сообщений, deferrable-сенсоры (файл появился в GCS/S3, сообщение в Kafka), запуск через REST API.

### Fallback, retry и email из коробки

- Retry: `retries`, `retry_delay`, `retry_exponential_backoff`, `max_retry_delay`, задаются для всего DAG и переопределяются на уровне шага.
- Fallback: задачи с `trigger_rule="one_failed"` / `"all_failed"` как запасная ветка, колбэки `on_failure_callback`, `on_retry_callback`, `execution_timeout`, SLA через Deadline Alerts.
- Email: `SmtpNotifier` и `EmailOperator` из `apache-airflow-providers-smtp`, есть и уведомления в Slack, Telegram, PagerDuty.

### Развёртывание в облаке

1. **Managed**: Google Cloud Composer или Amazon MWAA. DAG-файлы кладутся в бакет, а база метаданных, масштабирование воркеров, логи и мониторинг предоставляются облаком. Это самый быстрый путь.
2. **Kubernetes**: официальный Helm-чарт `apache-airflow/airflow` с `KubernetesExecutor` или `CeleryExecutor`. Метаданные в Cloud SQL / RDS, логи через remote logging в GCS/S3, секреты в Secret Manager / Vault через Secrets Backend, DAG-и доставляются git-sync из репозитория, метрики через StatsD/OpenTelemetry в Prometheus и Grafana.

Локальный POC использует тот же образ `apache/airflow` и те же DAG-файлы, поэтому в облако переносится без изменений кода. Меняются только подключения (переменные окружения превращаются в секреты) и executor.

## POC

Файлы:

- [`docker-compose.yaml`](docker-compose.yaml): Airflow 3 (api-server, scheduler, dag-processor, triggerer, LocalExecutor), PostgreSQL с данными маркетинга и Mailpit как SMTP-сервер для писем.
- [`initdb/01_marketing.sql`](initdb/01_marketing.sql): таблицы `users` (50 тыс.), `orders` (1 млн), `payments` (1 млн).
- [`data/delivery_statuses.csv`](data/delivery_statuses.csv): CSV со статусами доставок (файловое хранилище).
- [`dags/marketing_batch_pipeline.py`](dags/marketing_batch_pipeline.py): пайплайн.

### Пайплайн `marketing_batch_pipeline`

```
extract_orders ────────────┐
extract_delivery_statuses ─┼─> analyze ─┬─> build_report ──────────┐
enrich_from_crm ───────────┘  (branch)  └─> notify_payment_anomaly ┴─> done
```

| Требование | Как реализовано |
|---|---|
| Чтение из БД и файловой системы | `extract_orders` потоково читает 1 млн заказов с платежами из PostgreSQL пачками по 100 000 (server-side cursor). `extract_delivery_statuses` читает CSV. |
| Анализ и ветвление | `analyze` считает долю неуспешных платежей. Выше порога `failed_share_threshold` идёт ветка `notify_payment_anomaly` (письмо об аномалии), иначе `build_report` (CSV-отчёт в `data/reports`). |
| Email об успехе и ошибке | `on_success_callback` и `on_failure_callback` на уровне DAG через `SmtpNotifier`. Письма видны в Mailpit. |
| Retry-политика | По умолчанию 3 повтора с экспоненциальной задержкой 5 -> 10 -> 20 с (максимум 1 мин). `enrich_from_crm` переопределяет её (4 повтора по 3 с) и специально падает на первых двух попытках, имитируя недоступный внешний API. |

### Запуск

```powershell
cd task-1/results
docker compose up -d
```

- Airflow UI: http://localhost:8080
- Почта (Mailpit): http://localhost:8025

Сценарии демонстрации (кнопка Trigger, вкладка конфигурации запуска):

1. Без параметров: `enrich_from_crm` дважды падает и проходит с третьей попытки, доля неуспешных платежей 4 % < 5 %, строится отчёт, приходит письмо `[OK]`.
2. `{"failed_share_threshold": 0.03}`: пайплайн уходит в ветку `notify_payment_anomaly`, приходят письма `[ANOMALY]` и `[OK]`.
3. `{"force_fail": true}`: `build_report` исчерпывает повторы, DAG падает, приходит письмо `[FAILED]`.

### Демонстрация

Скриншоты в папке [`screenshots`](screenshots):

| Файл | Что видно |
|---|---|
| `00_airflow_dags_list.png` | Локально развёрнутый Airflow 3, DAG `marketing_batch_pipeline` |
| `01_dag_runs_grid.png` | Сетка запусков: плановый, `run_ok`, `run_anomaly`, `run_force_fail` |
| `02_run_ok.png` | Успешный запуск: ветка `build_report`, `notify_payment_anomaly` пропущена |
| `03_retry_enrich_from_crm.png` | Retry: попытки 1 и 2 упали, третья успешна |
| `04_run_anomaly_branch.png` | Ветвление: порог 3 %, выполнена `notify_payment_anomaly`, `build_report` пропущена |
| `05_run_force_fail.png` | Неуспешный запуск с `force_fail=true` |
| `06_force_fail_build_report_retries.png` | `build_report` исчерпал 4 попытки (1 + 3 повтора с экспоненциальной задержкой) |
| `07_mailpit_inbox.png` | Письма `[OK]`, `[ANOMALY]`, `[FAILED]` в Mailpit |
| `08_mailpit_failed_email.png` | Письмо о неуспешном завершении пайплайна |
