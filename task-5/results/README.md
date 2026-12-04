# Задание 5. Мониторинг, оповещение и логирование для TradeWare

Решение продолжает архитектуру из задания 4 (монолит ERP + Report Batch Service на Spring Batch в GKE).

- [`monitoring_metrics.md`](monitoring_metrics.md): какие метрики собираем и почему, дашборды, правила алертов.
- [`logging.md`](logging.md): выбор и обоснование решения для логирования, формат логов.
- [`c4_observability.puml`](c4_observability.puml) / [`c4_observability.png`](c4_observability.png): доработанная C4-диаграмма с мониторингом, логированием, трейсингом и оповещениями.

## Кратко

| Что | Решение |
|---|---|
| Метрики | Micrometer (Spring Boot Actuator) в сервисах, JMX Exporter для WildFly, postgres_exporter для Cloud SQL, kube-state-metrics. Сбор Prometheus, хранение и дашборды Grafana. |
| Логи | JSON-логи в stdout, сбор Fluent Bit, хранение и поиск в Elasticsearch, просмотр в Kibana (ELK/EFK). |
| Трейсинг | OpenTelemetry (Micrometer Tracing), Jaeger. `traceId` пишется в логи, поэтому из лога можно перейти в трейс. |
| Оповещения | Prometheus Alertmanager -> Telegram/Slack и email дежурному, критичные в PagerDuty. Алерты по логам через Kibana Alerting. |

Почему так: три сигнала (метрики, логи, трейсы) связаны общими идентификаторами `uploadId` и `traceId`, и это закрывает главную проблему кейса: "в случае ошибок трудно отследить причину и свести логи и метрики в одну картину". Все компоненты open source, разворачиваются в том же GKE через Helm и не привязывают к одному облаку. Prometheus и ELK изучаются в курсе и знакомы команде DevOps.
