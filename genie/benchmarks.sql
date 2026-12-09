-- =====================================================================
-- Genie benchmark questions with ground-truth SQL and expected results
-- Written BEFORE evaluating Genie. Results from the gold layer on
-- 2026-12-09 (after the day 9 end-to-end test).
-- =====================================================================

-- Q1. How many orders were placed in 2017?
-- Expected: 45,101
SELECT count(*) AS orders
FROM olist.gold.fct_orders o
JOIN olist.gold.dim_date d ON o.order_date_key = d.date_key
WHERE d.year = 2017;

-- Q2. What was the monthly revenue in 2018?
--     (revenue = item price excl. freight, excluding canceled and unavailable orders)
-- Expected (BRL):
--   2018-01  945,456.29
--   2018-02  837,895.43
--   2018-03  981,051.06
--   2018-04  993,592.98
--   2018-05  992,871.75
--   2018-06  863,265.53
--   2018-07  878,044.27
--   2018-08  848,860.10
--   2018-09      145.00   (incomplete month: the dataset ends)
SELECT d.year_month, round(sum(i.price), 2) AS revenue
FROM olist.gold.fct_order_items i
JOIN olist.gold.dim_date d ON i.order_date_key = d.date_key
WHERE d.year = 2018
  AND i.order_status NOT IN ('canceled', 'unavailable')
GROUP BY d.year_month
ORDER BY d.year_month;

-- Q3. What are the top 5 product categories by revenue?
-- Expected (BRL):
--   health_beauty          1,276,177.28
--   watches_gifts          1,212,908.46
--   bed_bath_table         1,055,322.94
--   sports_leisure           998,702.80
--   computers_accessories    919,371.30
SELECT p.category_en, round(sum(i.price), 2) AS revenue
FROM olist.gold.fct_order_items i
JOIN olist.gold.dim_product p ON i.product_id = p.product_id
WHERE i.order_status NOT IN ('canceled', 'unavailable')
GROUP BY p.category_en
ORDER BY revenue DESC
LIMIT 5;

-- Q4. Which 5 customer states have the highest late-delivery rate
--     (states with at least 500 delivered orders)?
-- Expected:
--   MA  19.7%   (717 delivered orders)
--   CE  15.3%   (1,279)
--   BA  14.0%   (3,256)
--   RJ  13.5%   (12,350)
--   PA  12.4%   (946)
SELECT c.customer_state,
       round(100 * avg(CASE WHEN o.is_late THEN 1 ELSE 0 END), 1) AS late_pct,
       count(*) AS delivered_orders
FROM olist.gold.fct_orders o
JOIN olist.gold.dim_customer c ON o.customer_sk = c.customer_sk
WHERE o.order_status = 'delivered' AND o.is_late IS NOT NULL
GROUP BY c.customer_state
HAVING count(*) >= 500
ORDER BY late_pct DESC
LIMIT 5;

-- Q5. What is the average review score for late vs on-time deliveries?
-- Expected:
--   late     2.57  (7,734 reviews)
--   on time  4.29  (88,767 reviews)
SELECT o.is_late, round(avg(r.review_score), 2) AS avg_score, count(*) AS reviews
FROM olist.gold.fct_reviews r
JOIN olist.gold.fct_orders o ON r.order_id = o.order_id
WHERE o.order_status = 'delivered' AND o.is_late IS NOT NULL
GROUP BY o.is_late;

-- Q6. What are the most common complaint topics in negative reviews?
-- Expected:
--   missing_item          3,659
--   late_delivery         3,391
--   product_quality       2,228
--   wrong_item            2,168
--   damaged_item            811
--   seller_communication    448
--   other                   418
--   refund_or_return        349
SELECT complaint_topic, count(*) AS reviews
FROM olist.gold.fct_reviews
WHERE sentiment = 'negative' AND complaint_topic <> 'none'
GROUP BY complaint_topic
ORDER BY reviews DESC;

-- Q7. Which 5 sellers had the most late-delivered orders?
-- Expected:
--   4a3ca9315b744ce9f8e9374361493884  195
--   1f50f920176fa81dab994f9023523100  148
--   4869f7a5dfa277a7dca6462dcf3b52b2  130
--   ea8482cd71df3c1969d7b9473ff13abc  118
--   6560211a19b47992c3666cc44a7e94c0  117
SELECT i.seller_id, count(DISTINCT o.order_id) AS late_orders
FROM olist.gold.fct_orders o
JOIN olist.gold.fct_order_items i ON o.order_id = i.order_id
WHERE o.is_late
GROUP BY i.seller_id
ORDER BY late_orders DESC
LIMIT 5;

-- Q8. What share of orders was paid in installments?
-- Expected: 51.4%
SELECT round(100 * avg(CASE WHEN max_installments > 1 THEN 1 ELSE 0 END), 1) AS pct_installments
FROM olist.gold.fct_orders
WHERE max_installments IS NOT NULL;

-- Q9. What was the average delivery time in days per month in 2018?
-- Expected (days):
--   2018-01  14.0
--   2018-02  16.9
--   2018-03  16.2
--   2018-04  11.4
--   2018-05  11.3
--   2018-06   9.2
--   2018-07   8.9
--   2018-08   7.7
SELECT d.year_month, round(avg(o.delivery_days), 1) AS avg_delivery_days
FROM olist.gold.fct_orders o
JOIN olist.gold.dim_date d ON o.order_date_key = d.date_key
WHERE d.year = 2018 AND o.delivery_days IS NOT NULL
GROUP BY d.year_month
ORDER BY d.year_month;

-- Q10. How many customers have changed their address?
-- Expected: 3 (the customers moved to Campinas/SP in the day 7 SCD2 test)
SELECT count(*) AS customers_with_address_change
FROM (SELECT customer_id FROM olist.gold.dim_customer
      GROUP BY customer_id HAVING count(*) > 1);


-- =====================================================================
-- BASELINE: tables + dbt column docs only (no instructions, joins or examples)
-- Date: 2026-12-09
-- Correct (honest, ignoring rounding/extra columns): 7 / 10
--   Correct: Q1, Q4, Q5, Q7, Q8, Q9, Q10
--   Wrong:
--     Q2 monthly revenue   : used payment_value (incl. freight and installment interest) as revenue
--     Q3 top categories    : did not exclude canceled/unavailable orders
--     Q6 complaint topics  : listed 'none' (= no complaint) as a complaint topic
-- Genie's own judge was stricter: it also marked correct answers as Bad or Needs review
-- because of rounding and extra columns (Q4, Q5, Q8, Q9).
-- =====================================================================

-- TUNED v1: + instructions, joins, 4 example queries
-- Correct: 8 / 10
--   Fixed:     Q2 (revenue = item price), Q3 (canceled excluded), Q6 ('none' excluded)
--   Regressed: Q1 (44,379 vs 45,101), Q8 (51.5% vs 51.4%)
--   Cause: the instruction "revenue AND order counts exclude canceled/unavailable"
--          was too broad; Genie applied it to all order counts.
--   Q5 marked Bad by the judge but identical (2.57 / 4.29), so counted as correct.
--
-- TUNED v2: revenue exclusion scoped to revenue only; order counts include all statuses
-- Correct: 10 / 10 (honest)
--   Q1 and Q8 back to the ground truth (45,101 and 51.4%).
--   Q2, Q3, Q6 still fixed.
--   Genie's judge: 9 Good, 1 Bad (Q5). Q5 is identical (4.29 / 2.57, same review counts);
--   the judge penalises relabelled booleans ('Late'/'On time') and extra columns.
--
-- SUMMARY
--   Baseline (tables + dbt docs):          7 / 10
--   + instructions, joins, examples (v1):  8 / 10  (3 fixed, 2 regressed)
--   + definition scoped to revenue (v2):  10 / 10
