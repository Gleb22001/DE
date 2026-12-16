# ДЗ2. Хранилище банковских транзакций и оркестрация в Apache Airflow



Пайплайн берёт CSV с транзакциями, раскладывает данные по слоям **STG -> ODS**
и загружает их в PostgreSQL под управлением Airflow (DAG `hw2`).

## 1. Связь с ДЗ1 и источник данных

- ДЗ1 (папка `hw1/`): модель данных по фрод-транзакциям и первая загрузка в PostgreSQL.
- ДЗ2 (папка `hw2/`): та же предметная область, но загрузка автоматизирована в Airflow
  с разбивкой на задачи, слоями, инкрементальной загрузкой и логом пакетов.
- Источник: генератор Sparkov (`Sparkov_Data_Generation/datagen.py`).
  DAG запускает его с параметрами `-n 40`, период `01-01-2022 .. 01-31-2022`.
- Первичная (начальная) загрузка делается в ноутбуке `notebooks/etl.ipynb`
  (в `load_log` это пакет `id=1`).

## 2. DAG и декомпозиция

```
gen_data -> transform -> create_table_all -> load_data_totable
```

| Задача | Слой | Что делает |
|---|---|---|
| `gen_data` | source | Запускает datagen, объединяет CSV, сохраняет `transactions.csv` |
| `transform` | подготовка | Типизирует поля, считает `age`, `trans_year/month/day/time`, `part_day`, делает `trans_num` уникальным внутри пакета |
| `create_table_all` | STG | Выполняет `init.sql` (создание таблиц) и загружает CSV в STG-таблицу `all` через `COPY` |
| `load_data_totable` | ODS | Выполняет `load.sql` (STG -> ODS) и `log.sql` (запись пакета в `load_log`, удаление STG) |

Параметры DAG: `schedule=None` (ручной запуск), `retries=2`, `retry_delay=5 c`,
`execution_timeout=30 мин`, `max_active_runs=1`.

## 3. Слои данных

Схема движения данных:

```
datagen (CSV) -> transform -> STG: "all" -> ODS: holders, cards, cities,
                                                   merchants, categories,
                                                   transactions, load_log
```

![схема](scema.png)

### STG (staging)

- Назначение: буфер для одного пакета данных после типизации.
- Таблица: `all` (одна широкая таблица, затем из неё заполняются все таблицы ODS).
- Поля и типы: `cc_num varchar(50)`, `merchant varchar(100)`, `category varchar(20)`,
  `amt numeric(20,10)`, `first`, `last varchar(20)`, `gender varchar(1)` (M/F),
  `street varchar(50)`, `city varchar(30)`, `state varchar(2)`, `zip int`,
  `lat`, `long double`, `city_pop int`, `job varchar(100)`, `dob date`,
  `trans_num varchar(100)`, `unix_time int`, `merch_lat`, `merch_long double`,
  `is_fraud int`, `merch_zipcode double`, `age int`, `trans_year`, `trans_month`,
  `trans_day int`, `trans_time time`, `part_day varchar(50)`.
- Ключ: нет (буфер).
- Гранулярность: одна строка = одна транзакция из пакета.
- Обновление: таблица удаляется (`DROP TABLE "all"`) после загрузки в ODS и
  создаётся заново в следующем запуске. Причина: STG используется только как временный
  буфер одного пакета, накапливать в нём данные не нужно, а полная история хранится в ODS.

### ODS (operational data store)

| Таблица | Поля и типы | Ключи | Гранулярность | Обновление |
|---|---|---|---|---|
| `holders` | `id serial`, `first`, `last varchar(20)`, `job varchar(70)`, `gender varchar(1)`, `dob date`, `age int`, `zip int` | PK `id`; уникально `(first, last, job, gender, dob, zip)` | один держатель карты | INSERT новых, `ON CONFLICT DO NOTHING` |
| `cards` | `id serial`, `cc_num varchar(50)`, `holder_id int` | PK `id`; уникально `cc_num`; FK `holder_id -> holders` | одна карта | INSERT новых |
| `cities` | `id serial`, `city varchar(30)`, `state varchar(2)`, `city_pop int` | PK `id`; уникально `(city, state)` | один город | INSERT новых |
| `merchants` | `id serial`, `merchant varchar(50)`, `street varchar(100)`, `city_id int`, `merch_lat`, `merch_long double`, `merch_zipcode int` | PK `id`; уникально `(merchant, merch_lat, merch_long)`; FK `city_id -> cities` | один мерчант | INSERT новых |
| `categories` | `id serial`, `category varchar(20)` | PK `id`; уникально `category` | одна категория | INSERT новых |
| `transactions` | `id serial`, `amt numeric(20,10)`, `trans_num varchar(100)`, `unix_time int`, `is_fraud int`, `lat`, `long double`, `card_id int`, `merchant_id int`, `category_id int`, `trans_year`, `trans_month`, `trans_day int`, `trans_time time`, `part_day varchar(50)`, `load_id int` | PK `id`; уникально `trans_num`; FK на `cards`, `merchants`, `categories`, `load_log` | одна транзакция | INSERT новых, `ON CONFLICT (trans_num) DO NOTHING` |
| `load_log` | `id serial`, `business_date timestamp NOT NULL`, `rows_generated int`, `holders_inserted int`, `cards_inserted int`, `cities_inserted int`, `merchants_inserted int`, `categories_inserted int`, `trans_inserted int` | PK `id`; UNIQUE `business_date` | один загруженный пакет с разбивкой по таблицам | INSERT одной строки на каждый запуск |

## 4. Способ загрузки: инкрементальная (слой ODS)

- **Источник append-only**: транзакции это неизменяемые факты, поэтому обновления и удаления
  существующих записей источником не предполагаются.
- **Бизнес-ключ**: `trans_num` для транзакций; для справочников свои уникальные ключи (см. таблицу выше).
- **Отбор новых записей**: источник отдаёт полный срез пакета, новые строки выделяются
  сравнением по ключу: вставка делается с `ON CONFLICT ... DO NOTHING`, уже загруженные записи не дублируются.
  Инкремент реализован на слое ODS (`load.sql`).
- **Прогресс**: каждый запуск пишет запись в `load_log` (`business_date` = `logical_date` запуска,
  число сгенерированных и загруженных строк).
- **Опоздавшие записи**: попадают в базу как новые ключи при следующем запуске.
- **Удаления и обновления**: не обрабатываются (см. раздел 8).

## 5. Запуск


База до запуска:

![alt text](image-11.png)

#### Первый запуск


![alt text](image-12.png)  

![alt text](image-13.png) 

![alt text](image-14.png)


Требования: Docker, Docker Compose, свободные порты `8080` (Airflow) и `5433` (PostgreSQL).


1. Скопировать настройки: `cp .env.example .env` и заполнить значения
   (`DB_HOST`, `DB_PORT`, `DB_USER`, `DB_PASS`, `DB_NAME`, `AIRFLOW_USER`, `AIRFLOW_PASSWORD`).
   Файл `.env` в Git не попадает (см. `.gitignore`).
2. Поднять Airflow и PostgreSQL: `docker compose -f hw2/docker-compose.yaml up -d --build`.
   (Отдельный `docker-compose.yml` в корне `hw2/` поднимает только PostgreSQL.)
3. Для первичной загрузки данных выполнить `notebooks/etl.ipynb`.
4. Открыть Airflow UI `http://localhost:8080`, включить DAG `hw2` и нажать Trigger DAG.
5. Дождаться статуса `success` у всех четырёх задач.

Параметры запуска: `batch_size` (по умолчанию 32), остальные настройки берутся из переменных окружения.

## 6. Как прочитать результат каждого слоя

STG (чтобы данные не удалялись, закомментировать `DROP TABLE "all"` в `log.sql`):

```sql
SELECT count(*) FROM "all";
SELECT * FROM "all" LIMIT 10;
```

ODS:

```sql
SELECT count(*), count(DISTINCT trans_num) FROM transactions;
SELECT * FROM load_log ORDER BY id;
SELECT * FROM transactions WHERE load_id = 2 LIMIT 10;
```

## 7. Повторный запуск и проверки качества

### Повторный запуск на одном входе

Закоммену удаление csv и сделаю еще один прогон:

![alt text](image-15.png) 


![alt text](image-16.png)  


Затем закомменчу такси по генерации данных и их трансформации и сделаю еще один прогон:

![alt text](image-17.png) 

Те же строки не вставились:

![alt text](image-18.png)


![alt text](image-19.png)




### Демонстрация дедупликации внутри пакета

Генератор выдаёт повторяющиеся номера транзакций. В `transform` их делают уникальными строкой

```python
df['trans_num'] = df['trans_num'].astype(str) + '_' + df.groupby('trans_num').cumcount().astype(str)
```

Если строку закомментировать, пакет содержит дубли, но в ODS они не попадают:
в `load_log` `rows_generated = 6276`, `rows_inserted = 4482`, в `transactions` для этого пакета 4482 строки.

![код](image-7.png)
![граф DAG](image-8.png)
![load_log](image-9.png)
![результат](image-10.png)

### Проверки качества

Проверки заданы ограничениями в БД и срабатывают при загрузке:

- `card_id NOT NULL` в `transactions`;
- `UNIQUE (trans_num)` в `transactions`, `UNIQUE (business_date)` в `load_log`;
- `CHECK (gender IN ('M','F'))`, `CHECK (amt >= 0)`, `CHECK (zip >= 0)`, `CHECK (is_fraud IN (0,1))`.

Нарушение приводит к ошибке SQL и статусу `failed` у задачи. <ДОБАВИТЬ: скриншот нарушения и
(желательно) отдельную задачу quality_check с SQL-проверками.>

## 8. Ограничения и возможные улучшения

- Не обрабатываются обновления существующих записей и удаления (источник считается append-only).
- Нет истории изменений сущностей (SCD2) и dbt.
- `load_id` проставляется отдельным `UPDATE` по `trans_num`, поэтому у ранее загруженных строк он
  может перезаписываться. Улучшение: проставлять `load_id` прямо в `INSERT`.
- Добавить отдельную задачу `quality_check` в DAG.

## 9. Структура репозитория

```
DE/
│
├── .vscode/
│
├── Sparkov_Data_Generation/
│
├── hw1/
│
╔══════════════════════════════════════════════════════════════════════════╗
║ 🟦  hw2/                                                                 ║
║                                                                           ║
║   ├── hw2/                        # вложенная папка с кодом пайплайна     ║
║   │   ├── dags/                                                           ║
║   │   │   └── hw2.py              # DAG: gen_data → transform →           ║
║   │   │                           #   create_table_all → load_data_totable║
║   │   ├── init/                                                           ║
║   │   │   └── init.sql            # DDL/инициализация БД                  ║
║   │   ├── Dockerfile              # образ Airflow                         ║
║   │   ├── config.py               # конфиг пайплайна                      ║
║   │   ├── docker-compose.yaml     # Airflow + Postgres                    ║
║   │   ├── load.sql                # STG → ODS (ON CONFLICT DO NOTHING)    ║
║   │   ├── log.sql                 # работа с load_log                     ║
║   │	├── env.example
║   │   ├── README.md
║   │   └── requirements.txt        # Python-зависимости                    ║
║   │                                                                       ║
║   ├── init/                                                               ║
║   │   └── init.sql                # ещё один init-скрипт                  ║
║   │                                                                       ║
║   ├── notebooks/                                                          ║
║   │   └── etl.ipynb               # исследовательский ноутбук ETL         ║
║   │                                                                       ║
║   ├── src/                                                                ║
║   │   └── hw1/                                                            ║
║   │       └── __init__.py                                                 ║
║   │                                                                       ║
║   ├── .gitignore                                                          ║
║   ├── .python-version                                                     ║
║   ├── README.md                   # документация пайплайна                ║
║   ├── docker-compose.yml          # альтернативный compose-файл           ║
║   ├── image.png                   # скриншот/схема                        ║
║   ├── load.sql                    # ещё один load.sql (в корне hw2)       ║
║   ├── pyproject.toml              # управление зависимостями (uv)         ║
║   ├── scema-1.png                 # схема данных                          ║
║   ├── scema.png                   # схема данных                          ║
║   └── uv.lock                     # lock-файл зависимостей                ║
║                                                                           ║
╚═══════════════════════════════════════════════════════════════════════════╝
│
├── .gitignore
│
└── test.ipynb
```
