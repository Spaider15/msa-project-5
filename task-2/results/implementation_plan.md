# План имплементации и конфигурации выгрузки прайс-листов (K8s CronJob)

## 1. Подготовка данных

1. Создать в PostgreSQL read-only роль `price_export` с `SELECT` на `products`, `categories`, `clients`, `client_prices`.
2. Проверить индексы под запрос выгрузки: `client_prices(client_id, product_id)`, `products(category_id)`.
3. Если есть read-реплика, направлять выгрузку на неё.

## 2. Экспортёр

1. Небольшое приложение (Python: `psycopg` + `csv`/`openpyxl`), без бизнес-логики:
   ```sql
   SELECT c.client_id, c.name AS client, cat.name AS category,
          p.sku, p.name AS product, cp.price, cp.currency
   FROM client_prices cp
   JOIN clients    c   ON c.client_id    = cp.client_id
   JOIN products   p   ON p.product_id   = cp.product_id
   JOIN categories cat ON cat.category_id = p.category_id
   WHERE c.is_active
   ORDER BY c.client_id, cat.name, p.name;
   ```
2. Результат группируется по `client_id`, на каждого клиента пишется файл в формате из настроек клиента (CSV или XLSX).
3. Файлы загружаются в объектное хранилище `price-lists/<client_id>/<YYYY-MM-DD>.<ext>`, затем ссылки отправляются в сервис уведомлений.
4. Все параметры из переменных окружения: строка подключения, бакет, формат по умолчанию, таймзона.
5. Логи в stdout в JSON (`client_id`, `rows`, `duration_ms`, `status`). Код возврата не 0 при любой ошибке, чтобы Kubernetes считал Job упавшим.
6. Идемпотентность: повторный запуск за ту же дату перезаписывает те же файлы.

## 3. Образ и CI/CD

1. `Dockerfile` на `python:3.12-slim`, пользователь без root.
2. Сборка и публикация образа в Container Registry в существующем пайплайне CI.
3. Тесты: unit на формирование файла, интеграционный с PostgreSQL в Testcontainers.

## 4. Конфигурация Kubernetes

1. `Secret` с логином и паролем БД (в облаке через External Secrets из Secret Manager).
2. `ConfigMap` с бакетом, форматом и URL сервиса уведомлений.
3. `ServiceAccount` с правом записи в бакет (Workload Identity / IRSA).
4. `CronJob`:
   ```yaml
   apiVersion: batch/v1
   kind: CronJob
   metadata:
     name: price-list-export
   spec:
     schedule: "0 6 * * *"
     timeZone: "Asia/Almaty"
     concurrencyPolicy: Forbid
     startingDeadlineSeconds: 600
     successfulJobsHistoryLimit: 3
     failedJobsHistoryLimit: 5
     jobTemplate:
       spec:
         backoffLimit: 3
         activeDeadlineSeconds: 900
         template:
           spec:
             restartPolicy: Never
             serviceAccountName: price-list-export
             containers:
               - name: exporter
                 image: registry.example.com/price-list-exporter:1.0.0
                 envFrom:
                   - secretRef: { name: price-export-db }
                   - configMapRef: { name: price-export-config }
                 resources:
                   requests: { cpu: 100m, memory: 128Mi }
                   limits:   { cpu: 500m, memory: 256Mi }
   ```
5. Манифесты хранятся в Git и раскатываются тем же способом, что и остальные сервисы (Helm / Argo CD).

## 5. Мониторинг и оповещения

1. Prometheus + kube-state-metrics уже собирают состояние Job.
2. Алерты:
   - `kube_job_status_failed{job_name=~"price-list-export.*"} > 0`: выгрузка упала;
   - `time() - kube_cronjob_status_last_successful_time{cronjob="price-list-export"} > 26*3600`: не было успешной выгрузки больше суток.
3. Логи пода собираются общим стеком (Fluent Bit -> Loki/ELK), дашборд в Grafana: длительность, число строк и файлов по дням.

## 6. Запуск в эксплуатацию

1. Развернуть в staging, вручную запустить `kubectl create job --from=cronjob/price-list-export manual-test`, сверить файлы с данными в БД.
2. Проверить алерт, уронив Job (неверный пароль в staging).
3. Включить в production, первую неделю сверять количество файлов с числом активных клиентов.
