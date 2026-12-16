--В этом скрипте буду делать базу данных по фродовым транзакциям
-- SELECT 'CREATE DATABASE fraud_de'
-- WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'fraud_de')\gexec
-- \c fraud_de;


CREATE TABLE IF NOT EXISTS holders(
    id SERIAL,
    first VARCHAR(20),
    last VARCHAR(20),
    job VARCHAR(70),
    gender VARCHAR(1) CHECK(gender IN ('M', 'F')),
    dob DATE,
    age INTEGER,
    zip INTEGER CHECK(zip >= 0),
    PRIMARY KEY(id)
);

CREATE TABLE IF NOT EXISTS cards(
    id  SERIAL,
    cc_num VARCHAR(50),
    holder_id INTEGER,
    PRIMARY KEY(id),
    FOREIGN KEY(holder_id) REFERENCES holders(id)
);

CREATE TABLE IF NOT EXISTS cities(
    id SERIAL,
    city VARCHAR(30),
    state VARCHAR(2),
    city_pop INTEGER,
    PRIMARY KEY(id)
);


CREATE TABLE IF NOT EXISTS merchants(
    id SERIAL,
    merchant VARCHAR(50),
    street VARCHAR(100),
    city_id INTEGER,
    merch_lat DOUBLE PRECISION,
    merch_long DOUBLE PRECISION,
    merch_zipcode INTEGER CHECK(merch_zipcode>=0),
    PRIMARY KEY(id),
    FOREIGN KEY(city_id) REFERENCES cities(id)
);

CREATE TABLE IF NOT EXISTS categories(
    id SERIAL,
    category VARCHAR(20),
    PRIMARY KEY(id)
);

CREATE TABLE IF NOT EXISTS load_log (
    id            SERIAL,
    business_date TIMESTAMP UNIQUE NOT NULL,
    rows_generated INT,
    holders_inserted INT,
    cards_inserted INT,
    cities_inserted INT,
    merchants_inserted INT,
    categories_inserted INT,
    trans_inserted INT,
    PRIMARY KEY(id)
);


-- CREATE TABLE IF NOT EXISTS transactions(
--     id SERIAL,
--     --"timestamp" TIMESTAMP,
--     amt DECIMAL(20, 10) CHECK(amt >=0),
--     trans_num VARCHAR(100),
--     unix_time INTEGER CHECK (unix_time>=0) ,
--     is_fraud INTEGER CHECK(is_fraud in (0,1)),
--     lat DOUBLE PRECISION,
--     long DOUBLE PRECISION,
--     card_id INTEGER NOT NULL,
--     merchant_id INTEGER,
--     category_id INTEGER,
--     trans_year INTEGER,
--     trans_month INTEGER,
--     trans_day INTEGER,
--     trans_time TIME,
--     part_day VARCHAR(50),
--     PRIMARY KEY(id),
--     FOREIGN KEY(card_id) REFERENCES cards(id),
--     FOREIGN KEY(merchant_id) REFERENCES merchants(id),
--     FOREIGN KEY(category_id) REFERENCES categories(id)
    
-- );

CREATE TABLE IF NOT EXISTS transactions(
    id SERIAL,
    --"timestamp" TIMESTAMP,
    amt DECIMAL(20, 10) CHECK(amt >=0),
    trans_num VARCHAR(100),
    unix_time INTEGER CHECK (unix_time>=0),
    is_fraud INTEGER CHECK(is_fraud in (0,1)),
    lat DOUBLE PRECISION,
    long DOUBLE PRECISION,
    card_id INTEGER NOT NULL,
    merchant_id INTEGER,
    category_id INTEGER,
    trans_year INTEGER,
    trans_month INTEGER,
    trans_day INTEGER,
    trans_time TIME,
    part_day VARCHAR(50),
    load_id INT,
    PRIMARY KEY(id),
    FOREIGN KEY(load_id) REFERENCES load_log(id),
    FOREIGN KEY(card_id) REFERENCES cards(id),
    FOREIGN KEY(merchant_id) REFERENCES merchants(id),
    FOREIGN KEY(category_id) REFERENCES categories(id)
);


CREATE TABLE IF NOT EXISTS "all"(
    --"Unnamed: 0" INTEGER,
    --trans_date_trans_time TIMESTAMP,
    cc_num   VARCHAR(50),
    merchant VARCHAR(100),
    category VARCHAR(20),
    amt DECIMAL(20,10),
    first VARCHAR(20),
    last VARCHAR(20),
    gender VARCHAR(1) CHECK(gender IN ('M', 'F')),
    street VARCHAR(50),
    city VARCHAR(30),
    state VARCHAR(2),
    zip INTEGER,
    lat DOUBLE PRECISION,
    long DOUBLE PRECISION,
    city_pop INTEGER,
    job VARCHAR(100),
    dob DATE,
    trans_num VARCHAR(100),
    unix_time INTEGER,
    merch_lat DOUBLE PRECISION,
    merch_long DOUBLE PRECISION,
    is_fraud INTEGER,
    merch_zipcode DOUBLE PRECISION,
    age INTEGER,
    trans_year INTEGER,
    trans_month INTEGER,
    trans_day INTEGER,
    trans_time TIME,
    part_day VARCHAR(50)
);
-- Здесь нужно поправить порядок таблиц, CHECK, типы данных для PostgreSQL
-- \copy "all" FROM '../../Sparkov_Data_Generation/output/transactions.csv' DELIMITER ',' CSV HEADER ENCODING 'UTF-8';

--ALTER TABLE "all" DROP COLUMN "Unnamed: 0";

