-- 1) батч в load_log
INSERT INTO load_log (business_date, rows_generated, rows_inserted)
VALUES (%(business_date)s::timestamp, (SELECT COUNT(*) FROM "all"),   (SELECT COUNT(DISTINCT trans_num) FROM "all"))
ON CONFLICT (business_date) DO NOTHING;
--%(business_date)s - это синтаксис psycopg2
-- 2) проставляем load_id в уже вставленные transactions
UPDATE transactions t
SET load_id = (SELECT id FROM load_log WHERE business_date = %(business_date)s::timestamp)
WHERE t.trans_num IN (SELECT trans_num FROM "all");

DROP TABLE "all"; 