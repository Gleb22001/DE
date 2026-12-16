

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