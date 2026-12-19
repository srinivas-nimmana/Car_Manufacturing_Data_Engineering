-- Replace main with the approved catalog in all qualified table names.
-- One read-only query per dashboard dataset.
SELECT f.invoice_date, v.model_name, d.dealer_name, d.region, f.currency,
       COUNT(*) AS active_sales_lines, SUM(f.units_sold) AS units_sold,
       SUM(f.gross_amount) AS gross_revenue, SUM(f.discount_amount) AS total_discount,
       SUM(f.net_sales_amount) AS net_revenue
FROM main.car_company_gold.Fact_Sales f
JOIN main.car_company_gold.Dim_Vehicle v ON f.vehicle_key=v.vehicle_key
JOIN main.car_company_gold.Dim_Dealer d ON f.dealer_key=d.dealer_key
GROUP BY f.invoice_date,v.model_name,d.dealer_name,d.region,f.currency;
