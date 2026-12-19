-- Replace main with the approved catalog in all qualified table names.
-- One read-only query per dashboard dataset.
-- Quality not supplied is distinct from a missing reference key.
SELECT fact_table,reason,field,COUNT(*) AS unresolved_references
FROM main.car_company_control.unresolved_fact_refs
GROUP BY fact_table,reason,field
ORDER BY reason,fact_table,field;
