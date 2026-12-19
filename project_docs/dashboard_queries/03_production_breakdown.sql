-- Replace main with the approved catalog in all qualified table names.
-- One read-only query per dashboard dataset.
SELECT f.completion_date AS production_date, p.plant_name, v.model_name,
       COUNT(*) AS completed_orders, SUM(f.units_produced) AS production_units,
       SUM(f.actual_hours) AS total_actual_hours,
       SUM(f.inspected_flag) AS quality_known_orders,
       SUM(f.first_pass_flag) AS first_pass_count_known,
       SUM(f.defect_count) AS known_defect_count,
       SUM(f.rework_hours) AS known_rework_hours
FROM main.car_company_gold.Fact_Production f
JOIN main.car_company_gold.Dim_Plant p ON f.plant_key=p.plant_key
JOIN main.car_company_gold.Dim_Vehicle v ON f.vehicle_key=v.vehicle_key
GROUP BY f.completion_date,p.plant_name,v.model_name;
