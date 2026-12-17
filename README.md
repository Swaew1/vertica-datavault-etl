# Community Activity DWH (Vertica & Data Vault)

ETL-пайплайн для загрузки логов пользовательской активности в сообществах из S3 в аналитическое хранилище **Vertica** (архитектура **Data Vault 2.0**) и расчёта продуктовой метрики конверсии в отправку сообщений.

## Бизнес-задача
Оценить вовлечённость пользователей в 10 самых ранних сообществах платформы: рассчитать метрику **`group_conversion`** — долю пользователей, которые после вступления в группу написали хотя бы одно сообщение.

## Архитектура пайплайна

```mermaid
flowchart LR
    S3[(S3 Storage<br/>group_log.csv)] -->|Airflow DAG 1<br/>boto3| Local[Local Buffer<br/>/data]
    Local -->|Airflow DAG 2<br/>Pandas Int64 + COPY| STG[(Vertica STAGING<br/>group_log)]
    STG -->|SQL DML| Link[(DWH Link<br/>l_user_group_activity)]
    STG -->|SQL DML| Sat[(DWH Satellite<br/>s_auth_history)]
    Link --> Mart[Analytics Query<br/>group_conversion]
    Sat --> Mart
```

## Стек технологий
* **Хранилище (MPP DWH):** Vertica (слои `staging` и `dwh`, модель Data Vault: Hubs, Links, Satellites)
* **Оркестрация:** Apache Airflow
* **Языки и библиотеки:** Python (`boto3`, `pandas`, `vertica-python`, `pendulum`), SQL
* **Источник данных:** S3-совместимое объектное хранилище

## Ключевые инженерные решения
* **Высокоскоростная загрузка:** использование нативного `COPY ... FROM STDIN` вместо построчного `INSERT`, с изоляцией некорректных записей через `REJECTED DATA AS TABLE`.
* **Обработка nullable-типов:** нормализация поля `user_id_from` в тип `Int64` средствами Pandas для предотвращения ошибок типизации (`float` vs `int`) при загрузке пустых значений в Vertica.
* **Оптимизация хранения в Vertica:** применены сегментация по хэш-ключам (`SEGMENTED BY ... ALL NODES`), сортировка проекций (`ORDER BY`) и иерархическое партиционирование по дате (`calendar_hierarchy_day`).
* **Безопасность:** учётные данные S3 и Vertica вынесены в Airflow Variables и Connections.

## Структура проекта
```text
├── dags/
│   ├── s3_extract_group_log.py     # Выгрузка group_log.csv из S3
│   └── vertica_load_staging.py     # Предобработка и загрузка в staging через COPY
├── sql/
│   ├── ddl/
│   │   ├── stg_group_log.sql
│   │   ├── dwh_l_user_group_activity.sql
│   │   └── dwh_s_auth_history.sql
│   ├── dml/
│   │   ├── load_l_user_group_activity.sql
│   │   └── load_s_auth_history.sql
│   └── analytics/
│       └── group_conversion.sql    # Расчёт конверсии пользователей по 10 ранним группам
├── .gitignore
├── requirements.txt
└── README.md
```

## Настройка и запуск
1. Установите зависимости:
   ```bash
   pip install -r requirements.txt
   ```
2. Настройте в **Apache Airflow**:
   * **Variables:** `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`
   * **Connection:** `vertica_conn` (параметры подключения к кластеру Vertica)
3. Выполните DDL-скрипты из `sql/ddl/` для создания таблиц.
4. Запустите DAG `s3_extract_group_log`, затем `vertica_load_staging`.
5. Выполните скрипты наполнения из `sql/dml/` и аналитический запрос `sql/analytics/group_conversion.sql`.