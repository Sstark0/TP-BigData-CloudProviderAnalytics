"""Pruebas de soporte: Silver de tickets y mart tickets_by_org_date (entrega final, D-23).

Ejecutar: python -m unittest tests.test_support -v
Usan tickets armados a mano; NO usan el dataset real.
"""
import datetime as dt
import tempfile
import unittest
from pathlib import Path

from src.batch.silver_tickets import apply_rules, build_tickets, conform
from src.common.runlog import RunLog
from src.common.spark import get_spark
from src.gold.support import build_support, tickets_by_org_date

BRONZE = ("ticket_id string, org_id string, category string, severity string, created_at date, resolved_at date, "
          "csat double, sla_breached boolean, source_file string, ingest_date date")
D1, D2, D5 = dt.date(2025, 8, 1), dt.date(2025, 8, 2), dt.date(2025, 8, 5)
LOAD = dt.date(2026, 11, 28)
ORGS = ("org_id string, org_name string, plan_tier string", [("org_1", "Org Uno", "pro")])


def tk(i, org="org_1", sev="high", created=D1, resolved=D5, csat=4.0, sla=False):
    return (i, org, "billing", sev, created, resolved, csat, sla, "support_tickets.csv", LOAD)


class SupportTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = get_spark("tests-support")
        cls.orgs = cls.spark.createDataFrame(ORGS[1], ORGS[0])

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def conformed(self, rows):
        checked = apply_rules(self.spark.createDataFrame(rows, BRONZE))
        return conform(checked.where("_rule IS NULL"), "t")

    def test_invalid_tickets_are_rejected(self):
        checked = apply_rules(self.spark.createDataFrame(
            [tk("ok"), tk(None), tk("sev", sev="urgent"), tk("dates", created=D5, resolved=D1), tk("up", sev=" HIGH ")],
            BRONZE))
        self.assertEqual({r.ticket_id: r._rule for r in checked.collect()},
                         {"ok": None, None: "key_null", "sev": "severity_unknown",
                          "dates": "resolved_before_created", "up": None})        # mayúsculas y espacios se normalizan

    def test_first_failing_rule_is_the_one_recorded(self):
        checked = apply_rules(self.spark.createDataFrame([tk(None, sev="urgent", created=D5, resolved=D1)], BRONZE))
        self.assertEqual(checked.collect()[0]._rule, "key_null")                     # el orden de REJECT_RULES

    def test_conformed_ticket_keeps_its_attributes(self):
        r = self.conformed([tk("a", sev=" HIGH ", sla=True)]).collect()[0]
        self.assertEqual((r.org_id, r.category, r.severity, r.created_at, r.resolved_at, r.sla_breached),
                         ("org_1", "billing", "high", D1, D5, True))

    def test_missing_sla_stays_null_and_is_left_out_of_the_rate(self):
        tickets = self.conformed([tk("a", sla=True), tk("b", sla=None)])
        self.assertEqual(sorted((r.ticket_id, r.sla_breached) for r in tickets.collect()), [("a", True), ("b", None)])
        r = tickets_by_org_date(tickets, self.orgs, "t").collect()[0]
        self.assertEqual((r.tickets, r.tickets_sla_breached, r.sla_breach_rate), (2, 1, 1.0))   # 1 de 1 informado

    def test_csat_of_open_tickets_counts_in_the_average_and_is_reported(self):
        tickets = self.conformed([tk("a", csat=4.0), tk("b", resolved=None, csat=2.0)])
        r = tickets_by_org_date(tickets, self.orgs, "t").collect()[0]
        self.assertEqual((r.org_id, r.severity, r.plan_tier), ("org_1", "high", "pro"))
        self.assertEqual((r.csat_avg, r.csat_responses, r.csat_open_responses), (3.0, 2, 1))

    def test_out_of_range_csat_is_kept_but_left_out_of_the_average(self):
        rows = {r.ticket_id: r for r in self.conformed([tk("zero", csat=0.0), tk("six", csat=6.0), tk("ok", csat=5.0),
                                                         tk("none", csat=None)]).collect()}
        self.assertEqual((rows["zero"].csat, rows["zero"].csat_original, rows["zero"].csat_out_of_range), (None, 0.0, True))
        self.assertEqual((rows["six"].csat, rows["six"].csat_out_of_range), (None, True))
        self.assertEqual((rows["ok"].csat, rows["ok"].csat_out_of_range), (5.0, False))
        self.assertEqual((rows["none"].csat, rows["none"].csat_out_of_range), (None, False))

    def test_open_tickets_have_no_resolution_days_and_their_csat_is_flagged(self):
        r = self.conformed([tk("open", resolved=None, csat=3.0)]).collect()[0]
        self.assertEqual((r.is_resolved, r.resolution_days, r.csat, r.csat_without_resolution), (False, None, 3.0, True))
        r = self.conformed([tk("closed")]).collect()[0]
        self.assertEqual((r.is_resolved, r.resolution_days, r.csat_without_resolution), (True, 4, False))

    def test_mart_counts_rates_and_averages_per_org_day_and_severity(self):
        tickets = self.conformed([tk("a", sla=True, csat=4.0), tk("b", csat=2.0), tk("c", csat=7.0, resolved=D2),
                                  tk("d", resolved=None, csat=None), tk("e", sev="critical"), tk("f", org="org_x")])
        rows = {(r.org_id, r.severity): r for r in tickets_by_org_date(tickets, self.orgs, "t").collect()}
        self.assertEqual(len(rows), 3)
        h = rows[("org_1", "high")]
        self.assertEqual((h.tickets, h.tickets_resolved, h.tickets_open, h.tickets_sla_breached), (4, 3, 1, 1))
        self.assertEqual(h.sla_breach_rate, 0.25)
        self.assertEqual((h.csat_avg, h.csat_responses, h.csat_excluded), (3.0, 2, 1))   # el 7 queda afuera
        self.assertEqual(h.avg_resolution_days, 3.0)                                       # (4 + 4 + 1) / 3
        self.assertEqual((h.ticket_date, h.org_name), (D1, "Org Uno"))
        self.assertIsNone(rows[("org_x", "high")].org_name)                               # sin maestro: se conserva

    def test_build_reconciles_and_logs_each_rule(self):
        bronze = self.tmp / "bronze" / "support_tickets" / f"ingest_date={LOAD}"
        self.spark.createDataFrame([tk("a", csat=0.0), tk("b", resolved=None, csat=3.0, sla=True),
                                    tk("c", created=D2), tk("bad", sev="urgent")],
                                   BRONZE).drop("ingest_date").write.parquet(str(bronze))
        with RunLog("t_b5", runs_dir=self.tmp / "_runs") as run:
            tickets = build_tickets(self.spark, run, bronze.parent, self.tmp / "silver", self.tmp / "q")
        c = run.data["counts"]
        self.assertEqual((c["silver_tickets"], c["rechazados"], c["calidad.csat_out_of_range"],
                          c["calidad.csat_without_resolution"]), (3, 1, 1, 1))
        self.assertTrue(all(b["ok"] for b in run.data["balances"]))
        with RunLog("t_g5", runs_dir=self.tmp / "_runs") as run:
            gold = build_support(self.spark, run, tickets, self.orgs, self.tmp / "gold")
        self.assertEqual(gold.count(), 2)                                                  # a y b el 01/08, c el 02/08
        self.assertEqual((run.data["counts"]["gold_tickets"], run.data["counts"]["gold_csat_respuestas"]), (3, 2))
        self.assertTrue(all(b["ok"] for b in run.data["balances"]))


if __name__ == "__main__":
    unittest.main()
