-- Replace main with the approved catalog in all qualified table names.
-- One read-only query per dashboard dataset.
SELECT COUNT(*) AS completed_orders,
       COALESCE(SUM(units_produced),0) AS production_units,
       ROUND(TRY_DIVIDE(SUM(actual_hours),SUM(units_produced)),2) AS avg_hours_per_unit,
       COALESCE(SUM(inspected_flag),0) AS quality_known_orders,
       ROUND(100*TRY_DIVIDE(SUM(inspected_flag),COUNT(*)),2) AS quality_coverage_pct,
       ROUND(100*TRY_DIVIDE(SUM(first_pass_flag),SUM(inspected_flag)),2) AS first_pass_yield_pct_known,
       SUM(defect_count) AS known_defects,
       SUM(rework_hours) AS known_rework_hours
FROM main.car_company_gold.Fact_Production;
