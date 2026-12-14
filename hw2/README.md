# DE HW2 — пайплайн загрузки банковских транзакций (Airflow + Postgres)

Пайплайн извлекает исходные CSV, раскладывает их по слоям **STG → ODS**
и загружает в целевую БД под управлением Airflow. Воспроизводится одной
командой через `docker compose`.

## 1. Архитектура и слои

Пайплайн построен на декомпозиции DAG `hw2` (`hw2.py`). Задачи идут в
порядке:

```
gen_data → transform → create_table_all → load_data_totable
```

| Задача | Слой | Что делает |
|---|---|---|
| `gen_data` | source | Генерирует/кладёт исходные CSV (holders, cards, transactions, …) в `data/raw/` |
| `transform` | STG | Чистит и типизирует сырые данные, приводит к структуре STG-таблиц |
| `create_table_all` | DDL | Создаёт таблицы STG и ODS (идемпотентно: `CREATE TABLE IF NOT EXISTS`) |
| `load_data_totable` | ODS | Загружает подготовленные данные в целевые таблицы через `load.sql` |

### Слои и их назначение

**STG (staging)** — сырые данные после минимальной очистки: приведённые типы,
обрезка пробелов, нормализация дат. Используется как «буфер» перед загрузкой
в ODS. Перезаписывается полностью на каждом запуске.

**ODS (operational data store)** — целевые таблицы с бизнес-ключами и
ограничениями. Здесь применяется инкрементальная загрузка (см. раздел 3).

## 2. Модель данных

### STG-таблицы
| Таблица | Назначение | Гранулярность |
|---|---|---|
| `stg_holders` | Держатели карт | 1 строка = 1 держатель (`client_id`) |
| `stg_cards` | Карты | 1 строка = 1 карта (`card_num`) |
| `stg_transactions` | Транзакции | 1 строка = 1 транзакция (`trans_num`) |
| `stg_[mcc]` | Справочник MCC *(если есть)* | 1 строка = 1 код MCC |

### ODS-таблицы
| Таблица | Ключ | Правило обновления |
|---|---|---|
| `holders` | `client_id` (PK) | INSERT новых, UPSERT изменённых |
| `cards` | `card_num` (PK) | INSERT новых, UPSERT изменённых |
| `transactions` | `trans_num` (PK) | INSERT только новых (`ON CONFLICT DO NOTHING`) |
| `[load_log]` *(если есть)* | `[batch_id]` | Лог обработанных пакетов |

> Заполните колонки «Ключ» и «Правило обновления» фактическими значениями
> из вашего `load.sql` и `hw2.py`.

## 3. Способ загрузки (инкрементальная загрузка)

Выбран **инкрементальный** способ загрузки на уровне ODS:

- **Ключ дедупликации** — бизнес-ключ таблицы (`trans_num` для транзакций,
  `card_num` для карт, `client_id` для держателей).
- **Механизм** — `INSERT ... ON CONFLICT (<key>) DO NOTHING` в `load.sql`.
  Повторная загрузка того же пакета не создаёт дублей.
- **Прогресс** — [опишите, как храните прогресс: таблица `load_log`,
  `business_date`, watermark по `trans_date` и т.п.]. Опоздавшие записи
  [опишите: обрабатываются повторно / отбрасываются / попадают в DLQ].
- **Демонстрация** — в разделе 6 показаны результаты двух запусков на
  разных пакетах и повторного запуска одного из них.

## 4. Воспроизводимость и запуск

### Требования
- Docker + Docker Compose
- Свободные порты: [8080] (Airflow UI), [5432] (Postgres)

### Переменные окружения
Скопируйте шаблон и заполните:

```bash
cp .env.example .env
```

`.env.example`:
```env
POSTGRES_USER=de
POSTGRES_PASSWORD=de
POSTGRES_DB=de_hw2
POSTGRES_HOST=postgres
POSTGRES_PORT=5432
AIRFLOW__CORE__LOAD_EXAMPLES=False
```

> Реальный `.env` в Git не коммитится (добавлен в `.gitignore`).

### Запуск
```bash
docker compose -f hw2/docker-compose.yaml up -d --build
```

Airflow UI: `http://localhost:8080` (логин/пароль — по умолчанию
`airflow`/`airflow`, если не переопределены).

### Запуск DAG
1. В UI включите DAG `hw2` (тумблер слева).
2. Нажмите **Trigger DAG** (▶).
3. Дождитесь статуса `success` всех задач.

Либо через CLI:
```bash
docker compose exec airflow-scheduler \
  airflow dags trigger hw2
```

### Как прочитать результат из каждого слоя
```bash
# STG
docker compose exec postgres psql -U de -d de_hw2 -c \
  "SELECT count(*) FROM stg_transactions;"

# ODS
docker compose exec postgres psql -U de -d de_hw2 -c \
  "SELECT count(*) FROM transactions;"
```

## 5. Проверки качества данных

Проверки выполняются **внутри пайплайна** (в задаче `[load_data_totable /
отдельной задаче check]`). При критической ошибке задача падает
(`raise ValueError` / ненулевой exit code), и DAG помечается как `failed`.

Реализованные проверки (минимум две):

| # | Проверка | Таблица | Правило | Реакция |
|---|---|---|---|---|
| 1 | `unique` | `transactions` | `trans_num` уникален | fail задачи |
| 2 | `not_null` | `transactions` | `cc_num`, `amt`, `trans_date` не NULL | fail задачи |
| 3 | `[not_null]` | `cards` | `card_num`, `client_id` не NULL | fail задачи |

### Демонстрация успешного запуска
[Вставьте скриншот/лог успешного прогона, где все проверки прошли.]

### Демонстрация срабатывания проверки
Чтобы показать, что проверка реально работает, намеренно вставьте дубль
`trans_num` в STG и перезапустите DAG:

```bash
docker compose exec postgres psql -U de -d de_hw2 -c \
  "INSERT INTO stg_transactions SELECT * FROM stg_transactions LIMIT 1;"
```

После повторного запуска задача `[check/load_data_totable]` должна упасть
с сообщением вида:

```
[QUALITY] duplicate trans_num: 1
```

[Вставьте лог падения.]

## 6. Идемпотентность и повторный запуск

Пайплайн идемпотентен: повторный запуск на тех же входных данных не
изменяет число строк в ODS.

| Запуск | `count(*) transactions` | `count(distinct trans_num)` | Дубли |
|---|---|---|---|
| 1-й | [N] | [N] | 0 |
| 2-й (повтор) | [N] | [N] | 0 |

Команда для проверки:
```bash
docker compose exec postgres psql -U de -d de_hw2 -c \
  "SELECT count(*), count(DISTINCT trans_num) FROM transactions;"
```

[Вставьте фактические цифры после прогона.]

## 7. SCD2 (дополнительно)

[Если реализовано — опишите: для какого измерения (`holders` / `merchants`),
какие поля добавлены (`valid_from`, `valid_to`, `is_current`), как
определяется изменение атрибутов и как закрывается предыдущая версия.
Приложите пример: две версии одной записи с разными `valid_from`/`valid_to`.]

Если SCD2 не реализовано — удалите этот раздел.

## 8. Структура репозитория

```
.
├── hw2/
│   ├── docker-compose.yaml   # Airflow + Postgres
│   ├── dags/
│   │   └── hw2.py            # DAG: gen_data → transform → create_table_all → load_data_totable
│   ├── sql/
│   │   ├── load.sql          # загрузка STG → ODS (ON CONFLICT DO NOTHING)
│   │   └── check.sql         # проверки качества
│   └── data/raw/             # исходные CSV
├── .env.example
├── .gitignore
└── README.md
```

> Скорректируйте пути под фактическую структуру вашего репозитория.

## 9. Ограничения и возможные улучшения

- [Опишите: например, нет обработки опоздавших записей, нет DLQ,
  проверки реализованы на SQL без Great Expectations и т.п.]