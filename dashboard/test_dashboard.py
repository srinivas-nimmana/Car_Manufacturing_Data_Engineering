"""Local regression tests. The live warehouse is not required."""
import unittest
from pathlib import Path
from unittest.mock import patch

from data_access import ALL_QUERIES, QUERY_DIR, ROOT, preview_results, query_text


class DashboardTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.first = preview_results(ALL_QUERIES)
        cls.replay = preview_results(ALL_QUERIES, replay=True)

    def test_all_queries(self):
        self.assertEqual(set(self.first), set(ALL_QUERIES))
        self.assertEqual(set(self.replay), set(ALL_QUERIES))
        for name in ALL_QUERIES:
            self.assertGreater(len(self.first[name].columns), 0)

    def test_reference_totals(self):
        p = self.first["01_production_kpis"].iloc[0]
        s = self.first["02_sales_kpis"].iloc[0]
        self.assertEqual(p.completed_orders, 19)
        self.assertEqual(p.production_units, 19)
        self.assertAlmostEqual(p.quality_coverage_pct, 21.05)
        self.assertAlmostEqual(p.first_pass_yield_pct_known, 25.0)
        self.assertEqual(s.active_sales_lines, 15)
        self.assertEqual(s.net_revenue, 22059000)
        self.assertEqual(self.first["10_quarantine_summary"].iloc[0].quarantined_rows, 0)

    def test_additional_kpis(self):
        p = self.first["01_production_kpis"].iloc[0]
        s = self.first["02_sales_kpis"].iloc[0]
        o = self.first["15_operational_kpis"].iloc[0]
        self.assertEqual(p.known_defects, 5)
        self.assertEqual(p.known_rework_hours, 7.5)
        self.assertAlmostEqual(p.avg_cycle_hours_known, 62.06)
        self.assertEqual(p.cycle_hours_coverage_count, 17)
        self.assertIsNone(p.defects_per_100_all)
        self.assertIsNone(p.rework_per_vehicle_all)
        self.assertEqual(s.gross_revenue, 22750000)
        self.assertEqual(s.total_discount, 691000)
        self.assertAlmostEqual(s.discount_rate_pct, 3.04)
        self.assertAlmostEqual(o.avg_lead_days, 9.67)
        self.assertEqual(o.matched_vins, 15)
        self.assertEqual(o.unsold_vins, 4)
        self.assertAlmostEqual(o.avg_unsold_age_days, 19.25)
        self.assertTrue(self.first["15_operational_kpis"].equals(self.replay["15_operational_kpis"]))

    def test_historical_snapshots(self):
        h = self.replay["05_batch_progress"]
        self.assertEqual(h.completed_orders.tolist(), [18, 20, 19])
        self.assertEqual(h.active_sales_lines.tolist(), [13, 14, 15])
        self.assertEqual(h.net_revenue.tolist(), [18478500, 20376000, 22059000])

    def test_replay_does_not_change_business_totals(self):
        for name in ("01_production_kpis","02_sales_kpis","05_batch_progress","07_cdc_operations"):
            self.assertTrue(self.first[name].equals(self.replay[name]), name)
        status = self.replay["06_latest_attempt_status"].iloc[0]
        self.assertEqual(status.batch_id, "day2")
        self.assertEqual(status.state_as_of, "day1,day2,day3")
        self.assertEqual(status.checkpoint_status, "SUCCESS")
        audit = self.replay["11_audit_attempts"]
        self.assertEqual(audit[audit.run_id == "preview-run-4"].skipped.sum(), 7)

    def test_reconciliation(self):
        p = self.replay["08_latest_production_reconciliation"].iloc[0]
        self.assertEqual(p.source_orders, p.silver_orders)
        self.assertEqual(p.gold_orders, 19)
        self.assertEqual(p.status, "PASS")
        s = self.replay["09_latest_sales_reconciliation"]
        self.assertEqual(s.gold_lines.sum(), 15)
        for measure in ("lines","gross","discount","net"):
            self.assertTrue((s["source_"+measure] == s["silver_"+measure]).all())
            self.assertTrue((s["silver_"+measure] == s["gold_"+measure]).all())
        cdc = self.first["07_cdc_operations"]
        self.assertTrue((cdc.received == cdc.accounted).all())
        self.assertTrue((cdc.status == "PASS").all())

    def test_preview_does_not_fabricate_cloud_records(self):
        self.assertTrue(self.replay["13_dimension_backfills"].empty)
        self.assertTrue(self.replay["14_cleaning_audit"].empty)

    def test_query_guard(self):
        self.assertIn("approved_catalog.car_company_gold.", query_text("01_production_kpis", "approved_catalog"))
        with self.assertRaises(ValueError):
            query_text("../notebooks/logic")
        with self.assertRaises(ValueError):
            query_text("01_production_kpis", "main; DROP TABLE")


if __name__ == "__main__":
    unittest.main()
