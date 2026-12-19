-- Lead times use matched VINs with a positive sale and no returns.
-- Unsold aging is a proxy based on the latest production/sales transaction date.
WITH sales AS (
  SELECT vin, MIN(CASE WHEN units_sold > 0 THEN invoice_date END) AS first_sale_date
  FROM main.car_company_gold.Fact_Sales
  GROUP BY vin
  HAVING SUM(CASE WHEN units_sold < 0 THEN 1 ELSE 0 END) = 0
), matched AS (
  SELECT s.vin, s.first_sale_date, MAX(p.completion_date) AS completion_date
  FROM sales s JOIN main.car_company_gold.Fact_Production p
    ON s.vin = p.vin AND p.completion_date <= s.first_sale_date
  GROUP BY s.vin, s.first_sale_date
), snapshot_date AS (
  SELECT MAX(event_date) AS as_of_date FROM (
    SELECT completion_date AS event_date FROM main.car_company_gold.Fact_Production
    UNION ALL
    SELECT invoice_date AS event_date FROM main.car_company_gold.Fact_Sales
  ) events
), completed AS (
  SELECT vin, MAX(completion_date) AS completion_date
  FROM main.car_company_gold.Fact_Production GROUP BY vin
), sold AS (
  SELECT vin, SUM(units_sold) AS sold_units FROM main.car_company_gold.Fact_Sales GROUP BY vin
), unsold AS (
  SELECT c.vin, DATEDIFF(a.as_of_date,c.completion_date) AS age_days
  FROM completed c CROSS JOIN snapshot_date a LEFT JOIN sold s ON c.vin = s.vin
  WHERE COALESCE(s.sold_units,0) <= 0 AND c.completion_date <= a.as_of_date
), lead_metrics AS (
  SELECT ROUND(AVG(DATEDIFF(first_sale_date,completion_date)),2) AS avg_lead_days,
         COUNT(*) AS matched_vins
  FROM matched
), inventory AS (
  SELECT COUNT(*) AS unsold_vins, ROUND(AVG(age_days),2) AS avg_unsold_age_days FROM unsold
)
SELECT lead_metrics.*,inventory.* FROM lead_metrics CROSS JOIN inventory;
