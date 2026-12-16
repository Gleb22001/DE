DO $$
DECLARE
    v_business_date  timestamp := %(business_date)s::timestamp;
    v_generated      bigint;
    v_holders        bigint;
    v_cards          bigint;
    v_cities         bigint;
    v_merchants      bigint;
    v_categories     bigint;
    v_transactions   bigint;
    v_load_id        bigint;
BEGIN
    -- сколько строк в источнике
    SELECT COUNT(*) INTO v_generated FROM "all";

    -- 1. holders
    INSERT INTO holders (first, last, job, gender, dob, zip)
        SELECT first, last, job, gender, dob, zip FROM "all"
        ON CONFLICT (first, last, job, gender, dob, zip) DO NOTHING;
    GET DIAGNOSTICS v_holders = ROW_COUNT;

    -- 2. cards
    INSERT INTO cards (cc_num, holder_id)
        SELECT "all".cc_num, holders.id FROM "all"
        JOIN holders
          ON COALESCE("all".first::text,'__NULL__')  = COALESCE(holders.first::text,'__NULL__')
         AND COALESCE("all".last::text,'__NULL__')   = COALESCE(holders.last::text,'__NULL__')
         AND COALESCE("all".job::text,'__NULL__')    = COALESCE(holders.job::text,'__NULL__')
         AND COALESCE("all".dob::text,'1900-01-01')  = COALESCE(holders.dob::text,'1900-01-01')
         AND COALESCE("all".gender::text,'__NULL__') = COALESCE(holders.gender::text,'__NULL__')
         AND COALESCE("all".zip::text,'__NULL__')    = COALESCE(holders.zip::text,'__NULL__')
        ON CONFLICT (cc_num) DO NOTHING;
    GET DIAGNOSTICS v_cards = ROW_COUNT;

    -- 3. cities
    INSERT INTO cities(city, state, city_pop)
        SELECT city, state, city_pop FROM "all"
        ON CONFLICT (city, state) DO NOTHING;
    GET DIAGNOSTICS v_cities = ROW_COUNT;

    -- 4. merchants
    INSERT INTO merchants(street, merchant, city_id, merch_lat, merch_long, merch_zipcode)
        SELECT "all".street, "all".merchant, cities.id,
               "all".merch_lat, "all".merch_long, "all".merch_zipcode
        FROM "all" JOIN cities
          ON COALESCE("all".city::text,'__NULL__')     = COALESCE(cities.city::text,'__NULL__')
         AND COALESCE("all".state::text,'__NULL__')    = COALESCE(cities.state::text,'__NULL__')
         AND COALESCE("all".city_pop::text,'__NULL__') = COALESCE(cities.city_pop::text,'__NULL__')
        ON CONFLICT (merchant, merch_lat, merch_long) DO NOTHING;
    GET DIAGNOSTICS v_merchants = ROW_COUNT;

    -- 5. categories
    INSERT INTO categories(category)
        SELECT category FROM "all"
        ON CONFLICT (category) DO NOTHING;
    GET DIAGNOSTICS v_categories = ROW_COUNT;

    -- 6. transactions
    INSERT INTO transactions(amt, trans_num, unix_time, is_fraud, lat, long,
                             card_id, merchant_id, category_id,
                             trans_year, trans_month, trans_day, trans_time, part_day)
        SELECT "all".amt, "all".trans_num, "all".unix_time, "all".is_fraud,
               "all".lat, "all".long,
               cards.id, merchants.id, categories.id,
               "all".trans_year, "all".trans_month, "all".trans_day,
               "all".trans_time, "all".part_day
        FROM "all"
        JOIN cards
          ON COALESCE("all".cc_num::text,'__NULL__') = COALESCE(cards.cc_num::text,'__NULL__')
        JOIN merchants
          ON COALESCE("all".merchant::text,'__NULL__')   = COALESCE(merchants.merchant::text,'__NULL__')
         AND COALESCE("all".merch_lat::text,'__NULL__')  = COALESCE(merchants.merch_lat::text,'__NULL__')
         AND COALESCE("all".merch_long::text,'__NULL__') = COALESCE(merchants.merch_long::text,'__NULL__')
        JOIN categories
          ON COALESCE("all".category::text,'__NULL__') = COALESCE(categories.category::text,'__NULL__')
        ON CONFLICT (trans_num) DO NOTHING;
    GET DIAGNOSTICS v_transactions = ROW_COUNT;

    -- 7. лог батча — одна строка, все счётчики сразу
    INSERT INTO load_log (business_date, rows_generated,
                          holders_inserted, cards_inserted, cities_inserted,
                          merchants_inserted, categories_inserted, trans_inserted)
    VALUES (v_business_date, v_generated,
            v_holders, v_cards, v_cities,
            v_merchants, v_categories, v_transactions)
    ON CONFLICT (business_date) DO NOTHING
    RETURNING id INTO v_load_id;

    -- если батч уже был — достаём существующий id
    IF v_load_id IS NULL THEN
        SELECT id INTO v_load_id
        FROM load_log
        WHERE business_date = v_business_date;
    END IF;

    -- 8. проставляем load_id только тем, у кого ещё нет
    UPDATE transactions t
    SET load_id = v_load_id
    WHERE t.trans_num IN (SELECT trans_num FROM "all")
      AND t.load_id IS NULL;

    RAISE NOTICE 'batch %: generated=%, holders=%, cards=%, cities=%, merchants=%, categories=%, transactions=%',
        v_business_date, v_generated, v_holders, v_cards, v_cities,
        v_merchants, v_categories, v_transactions;
END $$;

DROP TABLE "all";