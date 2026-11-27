# Kaftal Data Architecture

Архив исходников со старой ВМ из коммита `5b81b0d`. Сохранены DAG и Spark-джобы
для чипсов и снеков, витрина ClickHouse, обычный Superset, MinIO, Iceberg,
Trino, dbt, мониторинг, AI-агент и код карт.

Архитектурные схемы и примеры описаны в [HTML-документации](kaftal_etl_documentation.html).
Исходные данные карт и готовые HTML-файлы со старой ВМ находятся в `ad_hoc_analysis/`.
Как открыть и пересобрать карты, описано в [документации карт](ad_hoc_analysis/README.md).
Ноутбук `data/X5_protype.ipynb` сохранён без результатов ячеек.

## Как запустить старую ВМ в Yandex Cloud

Инструкция для уже созданной ВМ **`compute-vm-8-32-10-ssd-1793701621629`**.
На ней проект лежит в `/data/Kaftal_Data_Architecture`, а Docker хранит данные
в `/data/docker`. Чтобы посмотреть существующие дашборды и данные, используйте
контейнеры и диски этой ВМ. Для развёртывания исходников архива на другой машине
есть раздел ниже.

### 1. Получить доступ

- Владелец облака выдаёт оператору право запускать ВМ, например роль
  `compute.operator` на эту машину, и сообщает, в каком облаке и каталоге её искать.
  [Роли Compute Cloud](https://yandex.cloud/ru/docs/compute/security/)
- Для входа в Ubuntu администратор сообщает оператору его SSH-логин и добавляет
  открытый ключ оператора (`.pub`) к этому пользователю. Администратору для
  обслуживания Docker также нужен доступ к `sudo`. Учётные записи Superset
  и Airflow запрашивайте у владельца отдельно. [Подключение по SSH](https://yandex.cloud/ru/docs/compute/operations/vm-connect/ssh)
- Если новая ВМ работает с теми же входными данными, согласуйте, на какой ВМ
  будут выполняться задания Airflow. На старой ВМ Airflow и служба прогрева
  настроены на автозапуск.

### 2. Включить ВМ и подключиться

1. В консоли Yandex Cloud откройте нужный каталог → **Compute Cloud → Виртуальные машины**.
2. Найдите **`compute-vm-8-32-10-ssd-1793701621629`**. Если она остановлена,
   откройте меню **⋯ → Запустить** и дождитесь статуса `RUNNING`.
3. На странице ВМ в разделе **Сеть** скопируйте её текущий публичный IPv4.
   [Запуск ВМ](https://yandex.cloud/ru/docs/compute/operations/vm-control/vm-stop-and-start#start)
4. С компьютера оператора подключитесь командой ниже. Подставьте свой SSH-логин
   и IPv4 из консоли. Если SSH-клиент впервые видит этот сервер, сверяйте
   отпечаток его ключа с администратором.

   ```bash
   ssh LOGIN@PUBLIC_IP
   ```

У Богдана для этой ВМ настроен алиас `kaftal-vm`, поэтому можно выполнить
`ssh kaftal-vm`. После входа команда `hostname` должна показать
`compute-vm-8-32-10-ssd-1793701621629`.

### 3. Проверить диск и контейнеры

Выполните на ВМ:

```bash
hostname
findmnt --mountpoint /data
ls -ld /data/Kaftal_Data_Architecture
```

Ожидается отдельное монтирование `/data` с диска `/dev/vdb` (`ext4`). Если
`findmnt` ничего не вывел, сначала проверьте подключение диска и запись `/data`
в `/etc/fstab`. Запускайте Docker после успешного монтирования диска с данными.

```bash
sudo systemctl start docker.service
sudo docker info --format 'DockerRootDir={{.DockerRootDir}}'
sudo docker ps -a --format 'table {{.Names}}\t{{.Status}}'
```

`DockerRootDir` должен быть `/data/docker`. Если нужные контейнеры уже имеют
статус `Up`, переходите к проверке готовности. Если они остановлены, сначала
запустите действующий PostgreSQL и дождитесь `accepting connections`:

```bash
sudo docker start postgres-restored-live
sudo docker exec postgres-restored-live pg_isready
```

Рабочая база на этой ВМ обслуживается контейнером `postgres-restored-live`.
Для запуска уже существующих сервисов используйте `docker start`:

```bash
sudo docker start clickhouse superset airflow
```

Чтобы только открыть дашборд с существующими данными, проверьте Superset и
ClickHouse. Для обновления витрины через ETL также проверьте MinIO, Iceberg
и Spark, а для запросов к Iceberg из SQL-клиента — Trino. Если эти контейнеры
остановлены и нужны для работы, их можно поднять отдельно:

```bash
sudo docker start minio spark-master
sudo docker start spark-worker iceberg-rest trino
```

### 4. Проверить, что всё работает

```bash
curl -fsS http://127.0.0.1:8088/health && echo
curl -fsS http://127.0.0.1:8123/ping
sudo docker exec postgres-restored-live pg_isready
sudo docker exec airflow airflow jobs check --job-type SchedulerJob --local
```

Superset и ClickHouse должны ответить `OK` или `Ok.`, PostgreSQL —
`accepting connections`, планировщик Airflow — `Found one alive job.`
Если какой-то сервис не отвечает, посмотрите `sudo docker logs --tail 80 ИМЯ_КОНТЕЙНЕРА`.

Чтобы открыть интерфейсы через SSH, запустите **на своём компьютере** отдельный
терминал и оставьте его открытым:

```bash
ssh -N -L 18088:127.0.0.1:8088 -L 18080:127.0.0.1:8080 LOGIN@PUBLIC_IP
```

Откройте [Superset](http://localhost:18088/) или [Airflow](http://localhost:18080/).
В Superset откройте нужный дашборд и проверьте, что графики показывают данные.
Для работы с файлами через VS Code подключитесь к ВМ через **Remote-SSH** и
откройте `/data/Kaftal_Data_Architecture`.

### 5. Проверить прогрев кэша

Служба `kaftal-cache-warmup.service` ставит DAG `cache_warmup_nightly` в очередь
при загрузке старой ВМ. Проверьте службу и статус запуска для текущей загрузки:

```bash
sudo journalctl -u kaftal-cache-warmup.service -b -n 30 --no-pager
run_id="vm_boot__$(cat /proc/sys/kernel/random/boot_id)"
sudo docker exec airflow airflow dags state cache_warmup_nightly "$run_id"
```

Статус `success` подтверждает завершение DAG. В логе задачи `warm` видны
количество прогретых графиков и ошибки, если они были. Если запуск для этой
загрузки не найден, начните с вывода `journalctl`.

## Настройка окружения для развёртывания из архива

Скопируйте `.env.example` в `.env` и заполните пустые значения. Для паролей,
которые Compose подставляет в URL подключения, используйте значения без
зарезервированных символов URL, например случайные шестнадцатеричные строки.
`AIRFLOW_FERNET_KEY` требует ключ Fernet. Перед запуском проверьте состав
сервисов командой `docker compose config --services`.

Для выполнения DAG настройте подключения Airflow и перенесите необходимые
исходные данные в MinIO. Для восстановления существующих дашбордов Superset
понадобится отдельный экспорт либо резервная копия его базы метаданных.
Для автономного запуска AI-агента используйте его [шаблон окружения](ai-agent/.env.example).


# Запуск dbt-моделей

1) `source venv/bin/activate`
2) cd `dbt_part`
3) `dbt debug`


```
┌──────────────────────────────────────────────────────────────┐
│                   АРХИТЕКТУРА                                │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  Airflow          ← Оркестрация                              │
│    │                                                         │
│    ├─► CSV → Parquet (S3)        ← Bronze (raw data lake)    │
│    │                                                         │
│    ├─► Spark → Iceberg           ← Silver (нормализация)     │
│    │                                                         │
│    ├─► dbt → ClickHouse          ← Gold (агрегаты для BI)    │
│    │                                                         │
│    └─► Superset                  ← Визуализация              │
│                                                              │
│  Trino (ad-hoc)  ← Для аналитиков (гибкие запросы по Raw)    │
│                                                              │
└──────────────────────────────────────────────────────────────┘


┌─────────────────────────────────────────────────────────────┐
│                                                             │
│  BRONZE (Data Lake)                                         │
│  ├─ S3: s3://data/2024/september/okey.csv                   │
│  ├─ S3: s3://data/2024/september/perekrestok.csv            │
│  └─ Формат: CSV/JSON (как есть)                             │
│      └─► Airflow Task 1: конвертация в Parquet              │
│                                                             │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  SILVER (Normalized)                                        │
│  ├─ Iceberg: iceberg.silver.sales                           │
│  ├─ Формат: Parquet                                         │
│  ├─ Партиции: retail_chain, year, month                     │
│  └─ Схема: единая, типизированная                           │
│      └─► Spark Task 2: нормализация                         │
│           ├─ Маппинг колонок (Вкус → flavor)                │
│           ├─ Каст типов (string → double)                   │
│           └─ Добавление метаданных (source_file)            │
│                                                             │
├─────────────────────────────────────────────────────────────┤
│                                                             │
│  GOLD (Business Metrics)                                    │
│  ├─ ClickHouse: gold.monthly_sales                          │
│  ├─ ClickHouse: gold.top_brands                             │
│  ├─ ClickHouse: gold.chain_comparison                       │
│  └─ Формат: MergeTree (оптимизировано для агрегатов)        │
│      └─► dbt Task 3: SQL-трансформации                      │
│           ├─ Агрегации (SUM, AVG по месяцам)                │
│           ├─ Джойны (если нужно)                            │
│           └─ Бизнес-метрики (margin %, top products)        │
│                                                             │
└─────────────────────────────────────────────────────────────┘
         │                      │                     │
         ▼                      ▼                     ▼
      Trino                  Trino               ClickHouse
  (для ad-hoc           (для разработки)      (для Superset)
   по сырым данным)

```

# Модель DWH Kimball Star Schema ⭐ в Clickhouse

```
┌─────────────────────────────────────────────────────┐
│                   S3 (MinIO)                        │
├─────────────────────────────────────────────────────┤
│  Bronze: CSV (сырые данные)                         │
│  Silver: Iceberg (очищенные, нормализованные)       │
│  Gold:   Iceberg (витрины, агрегаты) [ОПЦИОНАЛЬНО]  │
└─────────────────────────────────────────────────────┘
                      ↓
              ┌───────────────┐
              │  dbt (Trino)  │ ← читает Silver из Iceberg
              │               │   создаёт факты + dims
              └───────────────┘
                      ↓
┌─────────────────────────────────────────────────────┐
│              ClickHouse (DWH)                       │
├─────────────────────────────────────────────────────┤
│  fact_sales        ← ФАКТЫ (продажи)                │
│  dim_product       ← справочник продуктов           │
│  dim_retail        ← справочник магазинов           │
│  dim_date          ← справочник дат                 │
│  dim_supplier      ← справочник поставщиков         │
└─────────────────────────────────────────────────────┘
                      ↓
              ┌───────────────┐
              │   Superset    │ ← дашборды
              └───────────────┘

```

# TODO: 

1. Грамотнее справочники/разметку сделать + добавить категории вкуса (сметана и лук, и т.д)

2. Superset (дашборды)

3. Мониторинг и алерты (Telegram)

4. Data Quality (dbt tests). Настроить более корректно обновление

5. Incremental Load

6. Soda / Great Expectations

7. GitHub Actions (CI/CD для dbt)

8. Grafana + Prometheus

9. Data Vault / Anchor Modeling
