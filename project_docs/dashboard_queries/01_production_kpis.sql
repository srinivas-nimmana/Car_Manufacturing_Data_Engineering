-- Replace main with the approved catalog in all qualified table names.
-- One read-only query per dashboard dataset.
SELECT COUNT(*) AS completed_orders,
       COALESCE(SUM(units_produced),0) AS production_units,
       ROUND(TRY_DIVIDE(SUM(actual_hours),SUM(units_produced)),2) AS avg_hours_per_unit,
       COALESCE(SUM(inspected_flag),0) AS quality_known_orders,
       ROUND(100*TRY_DIVIDE(SUM(inspected_flag),COUNT(*)),2) AS quality_coverage_pct,
       ROUND(100*TRY_DIVIDE(SUM(first_pass_flag),SUM(inspected_flag)),2) AS first_pass_yield_pct_known,
       SUM(defect_count) AS known_defects,
       SUM(rework_hours) AS known_rework_hours,
       ROUND(AVG(cycle_hours),2) AS avg_cycle_hours_known,
       COUNT(cycle_hours) AS cycle_hours_coverage_count,
       CASE WHEN SUM(inspected_flag)=COUNT(*)
            THEN ROUND(100*TRY_DIVIDE(SUM(defect_count),SUM(units_produced)),2) END AS defects_per_100_all,
       CASE WHEN SUM(inspected_flag)=COUNT(*)
            THEN ROUND(TRY_DIVIDE(SUM(rework_hours),SUM(units_produced)),2) END AS rework_per_vehicle_all,
       ROUND(100*TRY_DIVIDE(SUM(defect_count),SUM(CASE WHEN inspected_flag=1 THEN units_produced ELSE 0 END)),2) AS defects_per_100_inspected,
       ROUND(TRY_DIVIDE(SUM(rework_hours),SUM(CASE WHEN inspected_flag=1 THEN units_produced ELSE 0 END)),2) AS rework_per_inspected_vehicle
FROM main.car_company_gold.Fact_Production;
