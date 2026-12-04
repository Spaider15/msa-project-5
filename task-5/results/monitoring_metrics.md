# Метрики мониторинга и оповещения

## Принципы выбора

Метрики выбраны так, чтобы отвечать на вопросы бизнеса из кейса, а не собирать всё подряд:

1. **Укладываемся ли в SLO?** Отчёт на 2 000 строк обрабатывается до 30 секунд, система выдерживает 100-150 параллельных загрузок.
2. **Где узкое место?** Очередь, сервис обработки, БД, монолит.
3. **Не теряются ли данные?** Ошибки валидации, упавшие Job, сообщения в dead-letter.
4. **Нужно ли масштабироваться?** Длина очереди и загрузка подов как сигнал для автоскейлинга.

Для сервисов используется метод **RED** (Rate, Errors, Duration), для ресурсов **USE** (Utilization, Saturation, Errors), а для пакетной обработки добавлены бизнес-метрики загрузок.

## 1. Бизнес-метрики обработки отчётов (Report Batch Service)

| Метрика | Тип | Источник | Зачем |
|---|---|---|---|
| `tradeware_report_uploads_total{status, warehouse}` | counter | приложение | Число загрузок по статусам (`accepted`, `completed`, `failed_validation`, `failed`). Видно рост нагрузки в сезон и долю неудачных загрузок по складам. |
| `tradeware_report_processing_seconds` | histogram | приложение | Время от приёма файла до записи в БД. **Главная метрика SLO** (p95 ≤ 30 с для 2 000 строк). |
| `tradeware_report_rows` | histogram | приложение | Размер файлов. Позволяет понять, медленно ли из-за размера файла или из-за системы. |
| `tradeware_report_rows_rejected_total{reason}` | counter | приложение | Строки, отброшенные валидацией. Рост сигнализирует о проблеме с шаблоном Excel или данными конкретного склада. |
| `spring_batch_job_seconds{name, status}` | timer | Spring Batch / Micrometer | Длительность и результат Job. |
| `spring_batch_step_seconds{job_name, name, status}` | timer | Spring Batch / Micrometer | Какой шаг (validate, enrich, load) тормозит. |
| `spring_batch_item_read_seconds`, `spring_batch_item_process_seconds`, `spring_batch_chunk_write_seconds` | timer | Spring Batch / Micrometer | Детализация до чтения, обработки и записи чанка. |
| `spring_batch_job_active` | long task timer | Spring Batch / Micrometer | Число выполняющихся Job: фактическая параллельность. |

## 2. Очередь (Pub/Sub)

| Метрика | Источник | Зачем |
|---|---|---|
| `pubsub_subscription_num_undelivered_messages` | Stackdriver exporter | Длина очереди загрузок. **Сигнал для автоскейлинга (KEDA)** и ранний признак того, что обработка не успевает. |
| `pubsub_subscription_oldest_unacked_message_age` | Stackdriver exporter | Сколько ждёт самый старый отчёт. Прямо влияет на время, которое видит пользователь. |
| `pubsub_subscription_dead_letter_message_count` | Stackdriver exporter | Сообщения, которые не удалось обработать. Каждое - потерянная загрузка, нужна реакция. |

## 3. Сервисы: RED (Report Batch Service и монолит)

| Метрика | Источник | Зачем |
|---|---|---|
| `http_server_requests_seconds_count{uri, status}` | Actuator / JMX Exporter (WildFly Undertow) | Rate и Errors API загрузки и ERP. Жалоба "интерфейс тормозит" видна в цифрах. |
| `http_server_requests_seconds` (histogram) | Actuator / JMX Exporter | Duration: p95/p99 времени ответа ERP. После выноса обработки загрузка должна отвечать < 1 с. |
| `jvm_memory_used_bytes`, `jvm_gc_pause_seconds`, `jvm_threads_live_threads` | Micrometer / JMX Exporter | Нехватка памяти и долгие паузы GC - частая причина "висящих" Java-приложений. |
| `wildfly_undertow_*`, `wildfly_datasources_pool_*` | JMX Exporter | Исчерпание пула потоков и соединений монолита. В текущей системе это главный кандидат на причину зависаний. |
| `hikaricp_connections_active`, `hikaricp_connections_pending` | Micrometer | Ожидание соединения с БД в сервисе обработки: если растёт `pending`, упираемся в БД, а не в CPU. |

## 4. База данных (USE)

| Метрика | Источник | Зачем |
|---|---|---|
| `pg_stat_activity_count{state}` | postgres_exporter | Число активных и ожидающих соединений. |
| `pg_locks_count{mode}`, длительные транзакции | postgres_exporter | Взаимные блокировки, о которых говорится в кейсе ("один поток данных тормозит все остальные"). |
| `pg_stat_database_xact_commit`, `rate(...)` | postgres_exporter | Число транзакций в секунду. После перехода на chunk-запись должно резко упасть при том же объёме данных. |
| `pg_stat_database_deadlocks` | postgres_exporter | Дедлоки при параллельной записи остатков. |
| CPU, память, IOPS, диск Cloud SQL | Stackdriver exporter | Насыщение БД, решение о вертикальном масштабировании или репликах. |

## 5. Инфраструктура

| Метрика | Источник | Зачем |
|---|---|---|
| CPU, память, перезапуски подов (`kube_pod_container_status_restarts_total`) | cAdvisor, kube-state-metrics | Перегрузка и падения подов (OOMKilled). |
| `kube_deployment_status_replicas`, HPA текущие/желаемые реплики | kube-state-metrics | Работает ли автомасштабирование и не упёрлись ли в максимум. |
| `kube_job_status_failed`, `kube_cronjob_status_last_successful_time` | kube-state-metrics | Ночные отчёты по расписанию. |
| CPU, память, диск VM монолита | node_exporter | Стандартный мониторинг, который уже есть, но теперь в общем Prometheus. |

## Дашборды Grafana

1. **Загрузка отчётов (бизнес):** загрузки в минуту по статусам и складам, p50/p95/p99 времени обработки с линией SLO 30 с, длина и возраст очереди, доля отклонённых строк.
2. **Spring Batch:** активные Job, длительность Job и шагов, скорость чтения и записи, ошибки и skip.
3. **ERP / монолит:** RED по эндпоинтам, JVM, пулы потоков и соединений WildFly.
4. **PostgreSQL:** соединения, блокировки, TPS, медленные запросы, ресурсы Cloud SQL.
5. **Kubernetes:** поды, реплики HPA, перезапуски, ресурсы.

## Правила оповещения (Alertmanager)

| Алерт | Условие | Важность | Кому |
|---|---|---|---|
| `ReportProcessingSLOBreach` | p95 `tradeware_report_processing_seconds` > 30 с в течение 10 мин | critical | дежурный бэкенд, PagerDuty |
| `ReportQueueBacklog` | `oldest_unacked_message_age` > 120 с в течение 5 мин | warning | дежурный DevOps |
| `ReportDeadLetter` | рост `dead_letter_message_count` > 0 | critical | дежурный бэкенд |
| `ReportFailureRateHigh` | доля `failed` среди загрузок > 5 % за 15 мин | warning | бэкенд, отдел складской логистики |
| `BatchServiceScaledToMax` | реплики HPA = максимум в течение 15 мин | warning | DevOps (поднять лимит) |
| `ErpLatencyHigh` | p95 `http_server_requests_seconds` ERP > 2 с в течение 10 мин | warning | бэкенд |
| `DbConnectionsSaturated` | `hikaricp_connections_pending` > 0 в течение 5 мин или занято > 90 % `max_connections` | critical | DevOps, DBA |
| `DbLongTransactions` | транзакции дольше 5 мин | warning | DBA |
| `PodCrashLooping` | > 3 перезапусков за 15 мин | critical | DevOps |
| `NightlyReportMissing` | нет успешного ночного Job больше 26 ч | warning | бэкенд, отдел аналитики |

Каналы: Telegram/Slack-чат команды для всех алертов, email для warning, PagerDuty для critical в нерабочее время. Алерты группируются по сервису, чтобы один сбой БД не порождал десятки сообщений, и подавляются (inhibit) при недоступности самого Prometheus или кластера.
