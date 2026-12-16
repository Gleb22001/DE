-- =====================================================================
-- 1. ИНДЕКСЫ ДЛЯ ТАБЛИЦЫ "all" 
-- =====================================================================
CREATE INDEX IF NOT EXISTS idx_all_holders_join ON "all" 
  (COALESCE(first::text, '__NULL__'), COALESCE(last::text, '__NULL__'), COALESCE(job::text, '__NULL__'), 
   COALESCE(gender::text, '__NULL__'), COALESCE(zip::text, '__NULL__'));

CREATE INDEX IF NOT EXISTS idx_all_cards_join ON "all" (COALESCE(cc_num::text, '__NULL__'));

CREATE INDEX IF NOT EXISTS idx_all_cities_join ON "all" 
  (COALESCE(city::text, '__NULL__'), COALESCE(state::text, '__NULL__'), COALESCE(city_pop::text, '__NULL__'));

CREATE INDEX IF NOT EXISTS idx_all_merchants_join ON "all" 
  (COALESCE(merchant::text, '__NULL__'));

CREATE INDEX IF NOT EXISTS idx_all_categories_join ON "all" (COALESCE(category::text, '__NULL__'));


-- =====================================================================
-- 2. УНИКАЛЬНЫЕ ИНДЕКСЫ ДЛЯ ТАБЛИЦ (для ON CONFLICT)
-- =====================================================================
CREATE UNIQUE INDEX IF NOT EXISTS uq_holders ON holders (first, last, job, gender, dob, zip) NULLS NOT DISTINCT;
CREATE UNIQUE INDEX IF NOT EXISTS uq_cc_num ON cards(cc_num);
CREATE UNIQUE INDEX IF NOT EXISTS uq_cities ON cities(city, state);
CREATE UNIQUE INDEX IF NOT EXISTS uq_merchants ON merchants(merchant, merch_lat, merch_long);
CREATE UNIQUE INDEX IF NOT EXISTS uq_categories ON categories(category);
CREATE UNIQUE INDEX IF NOT EXISTS uq_trans_num ON transactions(trans_num);


-- =====================================================================
-- 3. "ВЫРАЖЕННЫЕ" ИНДЕКСЫ НА ЦЕЛЕВЫЕ ТАБЛИЦЫ (без dob и координат)
-- =====================================================================
CREATE INDEX IF NOT EXISTS idx_holders_join ON holders 
  (COALESCE(first::text, '__NULL__'), COALESCE(last::text, '__NULL__'), COALESCE(job::text, '__NULL__'), 
   COALESCE(gender::text, '__NULL__'), COALESCE(zip::text, '__NULL__'));

CREATE INDEX IF NOT EXISTS idx_cards_join ON cards (COALESCE(cc_num::text, '__NULL__'));

CREATE INDEX IF NOT EXISTS idx_cities_join ON cities 
  (COALESCE(city::text, '__NULL__'), COALESCE(state::text, '__NULL__'), COALESCE(city_pop::text, '__NULL__'));

CREATE INDEX IF NOT EXISTS idx_merchants_join ON merchants 
  (COALESCE(merchant::text, '__NULL__'));

CREATE INDEX IF NOT EXISTS idx_categories_join ON categories (COALESCE(category::text, '__NULL__'));


-- =====================================================================
-- 4. ВСТАВКА ДАННЫХ
-- =====================================================================





INSERT INTO holders (first, last, job, gender, dob, zip, age)
    SELECT first, last, job, gender, dob, zip, age FROM "all"
    ON CONFLICT (first, last, job, gender, dob, zip) DO NOTHING;

INSERT INTO cards (cc_num, holder_id)
    SELECT "all".cc_num, holders.id FROM "all"
    JOIN holders 
      ON COALESCE("all".first::text, '__NULL__') = COALESCE(holders.first::text, '__NULL__') 
     AND COALESCE("all".last::text, '__NULL__') = COALESCE(holders.last::text, '__NULL__') 
     AND COALESCE("all".job::text, '__NULL__') = COALESCE(holders.job::text, '__NULL__') 
     AND COALESCE("all".dob::text, '1900-01-01') = COALESCE(holders.dob::text, '1900-01-01') 
     AND COALESCE("all".gender::text, '__NULL__') = COALESCE(holders.gender::text, '__NULL__') 
     AND COALESCE("all".zip::text, '__NULL__') = COALESCE(holders.zip::text, '__NULL__')
    ON CONFLICT (cc_num) DO NOTHING;  

INSERT INTO cities(city, state, city_pop)
    SELECT city, state, city_pop FROM "all"
    ON CONFLICT (city, state) DO NOTHING;

INSERT INTO merchants(street, merchant, city_id, merch_lat, merch_long, merch_zipcode)
    SELECT "all".street, "all".merchant, cities.id, "all".merch_lat, "all".merch_long, "all".merch_zipcode 
    FROM "all" JOIN cities
      ON COALESCE("all".city::text, '__NULL__') = COALESCE(cities.city::text, '__NULL__') 
     AND COALESCE("all".state::text, '__NULL__') = COALESCE(cities.state::text, '__NULL__') 
     AND COALESCE("all".city_pop::text, '__NULL__') = COALESCE(cities.city_pop::text, '__NULL__')
    ON CONFLICT (merchant, merch_lat, merch_long) DO NOTHING;

INSERT INTO categories(category)
    SELECT category FROM "all"
    ON CONFLICT (category) DO NOTHING;

INSERT INTO load_log(business_date, rows_generated, holders_inserted,cards_inserted, cities_inserted,
 merchants_inserted, categories_inserted, trans_inserted )
VALUES (CURRENT_TIMESTAMP, (SELECT COUNT(*) FROM "all"), (SELECT COUNT(*) FROM holders),
(SELECT COUNT(*) FROM cards), (SELECT COUNT(*) FROM cities),
(SELECT COUNT(*) FROM merchants), (SELECT COUNT(*) FROM categories),
(SELECT COUNT(*) FROM "all"))
ON CONFLICT (business_date) DO NOTHING;


INSERT INTO transactions(amt, trans_num, unix_time, is_fraud, lat, long, card_id, merchant_id, category_id, trans_year,
  trans_month, trans_day, trans_time, part_day, load_id)
    SELECT "all".amt, "all".trans_num, "all".unix_time, "all".is_fraud, "all".lat, "all".long, 
           cards.id, merchants.id, categories.id, "all".trans_year, "all".trans_month, 
           "all".trans_day, "all".trans_time, "all".part_day,
           (SELECT id FROM load_log WHERE business_date = CURRENT_TIMESTAMP)
    FROM "all" 
    JOIN cards 
      ON COALESCE("all".cc_num::text, '__NULL__') = COALESCE(cards.cc_num::text, '__NULL__') 
    JOIN merchants 
      ON COALESCE("all".merchant::text, '__NULL__') = COALESCE(merchants.merchant::text, '__NULL__') 
     AND COALESCE("all".merch_lat::text, '__NULL__') = COALESCE(merchants.merch_lat::text, '__NULL__') 
     AND COALESCE("all".merch_long::text, '__NULL__') = COALESCE(merchants.merch_long::text, '__NULL__') 
    JOIN categories 
      ON COALESCE("all".category::text, '__NULL__') = COALESCE(categories.category::text, '__NULL__')
    ON CONFLICT (trans_num) DO NOTHING;




DROP TABLE "all"; 

-- Что такое? COALESCE(cc_num::text, '__NULL__'). Эта конструкция решает проблему сравнения
-- пустых значений (NULL) в SQL. Приведение ::text делает типы данных в обеих таблицах одинаковыми
-- (строковыми), а функция COALESCE подменяет пустоту (NULL) на текстовую заглушку '__NULL__'. 
--Это нужно, потому что в SQL обычное равенство NULL = NULL не работает (возвращает неизвестность), 
--из-за чего строки с пустыми значениями теряются при JOIN. Заменив NULL на заглушку, 
-- мы заставляем базу использовать быстрое обычное равенство =, которое может применять индексы, 
-- что спасает от зависаний и потери данных.

