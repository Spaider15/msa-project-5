# Задание 3. Distributed Scheduling с k8s CronJob

Ежедневно в 20:00 выгружаются данные о перевозках из БД аналитики в CSV для аналитиков. Реализован экспорт одной таблицы, `shipments`, за текущий день.

## Состав

| Файл | Назначение |
|---|---|
| [`app/export_table.py`](app/export_table.py) | Экспортёр на Python. `COPY (SELECT ... за день) TO STDOUT WITH CSV` потоком пишет файл, не загружая строки в память, затем атомарно переименовывает его. Логи в JSON в stdout, при ошибке код возврата 1. |
| [`Dockerfile`](Dockerfile) | Образ `shipments-exporter` на `python:3.12-slim`, запуск не от root. |
| [`k8s/00-namespace.yaml`](k8s/00-namespace.yaml) | Namespace `shipments-analytics`. |
| [`k8s/01-secret.yaml`](k8s/01-secret.yaml) | Логин и пароль БД. |
| [`k8s/02-postgres.yaml`](k8s/02-postgres.yaml) | Демонстрационная PostgreSQL с таблицей `shipments` (200 тыс. строк за сегодня и вчера). |
| [`k8s/03-export-config.yaml`](k8s/03-export-config.yaml) | ConfigMap с параметрами выгрузки и PVC под файлы. |
| [`k8s/04-cronjob.yaml`](k8s/04-cronjob.yaml) | CronJob `shipments-export`. |

## Настройки CronJob

- `schedule: "0 20 * * *"` и `timeZone: "Asia/Almaty"`: ровно в 20:00 по местному времени, независимо от таймзоны нод.
- `concurrencyPolicy: Forbid`: две выгрузки одновременно не запускаются.
- `startingDeadlineSeconds: 900`: если контроллер пропустил момент запуска (например, перезапускался), Job ещё стартует в течение 15 минут.
- `backoffLimit: 3` и `activeDeadlineSeconds: 3600`: повторы при сбое и защита от зависания.
- `successfulJobsHistoryLimit` / `failedJobsHistoryLimit`: в кластере остаётся история последних запусков для разбора.
- `requests` / `limits`: под берёт ресурсы только на время выгрузки.
- `TZ` и `PGTZ` в ConfigMap: и дата выгрузки, и границы суток в SQL-запросе считаются по Алматы. Без `PGTZ` PostgreSQL сравнивал бы `created_at` с полуночью по UTC, и в файл попадали бы перевозки со сдвигом на 5 часов.

Почему это "распределённое" расписание: CronJob-контроллер работает в control plane Kubernetes, а не на конкретной машине. Под выгрузки запускается на любой свободной ноде, при падении ноды Job перезапускается на другой, а `concurrencyPolicy` гарантирует единственный запуск без отдельных блокировок.

## Запуск в Minikube

```powershell
minikube start
cd task-3/results

# Собрать образ сразу внутри Minikube
minikube image build -t shipments-exporter:1.0.0 .

kubectl apply -f k8s/
kubectl -n shipments-analytics rollout status deploy/shipments-db

# Не ждать 20:00: запустить Job из CronJob вручную
kubectl -n shipments-analytics create job --from=cronjob/shipments-export shipments-export-manual
kubectl -n shipments-analytics get cronjob,jobs,pods
kubectl -n shipments-analytics logs job/shipments-export-manual
```

Проверить файл:

```powershell
kubectl -n shipments-analytics run csv-viewer --rm -i --restart=Never --image=busybox `
  --overrides='{"spec":{"containers":[{"name":"v","image":"busybox","command":["sh","-c","ls -l /export && head -5 /export/*.csv"],"volumeMounts":[{"name":"e","mountPath":"/export"}]}],"volumes":[{"name":"e","persistentVolumeClaim":{"claimName":"shipments-export"}}]}}'
```

Для демонстрации срабатывания по расписанию можно временно поставить расписание на каждую минуту:

```powershell
kubectl -n shipments-analytics patch cronjob shipments-export -p '{"spec":{"schedule":"*/1 * * * *"}}'
```

## Демонстрация

Скриншоты в папке [`screenshots`](screenshots) (Minikube v1.37 / Kubernetes 1.37, драйвер Docker):

| Файл | Что видно |
|---|---|
| `01_minikube_and_image.png` | Minikube запущен, образ `shipments-exporter:1.0.0` собран внутри Minikube |
| `02_resources_and_cronjob.png` | Ресурсы namespace и `describe` CronJob: расписание `0 20 * * *`, Asia/Almaty, Forbid |
| `03_manual_job_run.png` | Ручной запуск Job из CronJob: выгружено 100 000 строк за 0,3 с |
| `04_scheduled_runs.png` | Запуски по расписанию (для демонстрации временно `*/1 * * * *`) |
| `05_exported_csv.png` | Готовый CSV в хранилище выгрузок |
| `06_schedule_restored_20_00.png` | Расписание возвращено на 20:00 |
