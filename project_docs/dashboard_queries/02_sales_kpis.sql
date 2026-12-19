-- Replace main with the approved catalog in all qualified table names.
-- One read-only query per dashboard dataset.
SELECT currency, COUNT(*) AS active_sales_lines,
       SUM(units_sold) AS units_sold, SUM(gross_amount) AS gross_revenue,
       SUM(discount_amount) AS total_discount, SUM(net_sales_amount) AS net_revenue,
       ROUND(TRY_DIVIDE(SUM(CASE WHEN units_sold>0 THEN net_sales_amount ELSE 0 END),
             SUM(CASE WHEN units_sold>0 THEN units_sold ELSE 0 END)),2) AS avg_selling_price,
       ROUND(100*TRY_DIVIDE(SUM(discount_amount),SUM(gross_amount)),2) AS discount_rate_pct,
       ROUND(100*TRY_DIVIDE(SUM(net_sales_amount),SUM(gross_amount)),2) AS sales_realization_pct
FROM main.car_company_gold.Fact_Sales
GROUP BY currency;
