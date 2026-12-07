"""Pruebas del mart de Producto genai_tokens_by_org_date (entrega final, D-24).

Ejecutar: python -m unittest tests.test_genai -v
Usan eventos armados a mano; NO usan el dataset real.
"""
import datetime as dt
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

from src.common.runlog import RunLog
from src.common.spark import get_spark
from src.gold.finops import org_daily_usage_by_service
from src.gold.genai import build_genai, genai_tokens_by_org_date

ENRICHED = ("event_id string, org_id string, resource_id string, service string, schema_version int, "
            "cost_usd decimal(18,6), requests double, cpu_hours double, storage_gb_hours double, genai_tokens long, "
            "carbon_kg double, cost_negative boolean, unit_inferred boolean, arrival_path string, org_name string, "
            "plan_tier string, industry string, event_date date")
V1, V2 = dt.date(2025, 7, 17), dt.date(2025, 7, 18)


def ev(i, org="org_1", service="genai", day=V2, cost="1.50", tokens=100, neg=False):
    version = 1 if day < V2 else 2
    return (i, org, "r1", service, version, Decimal(cost), None, None, None, tokens if version == 2 else None,
            None, neg, False, "a_tiempo", "Org Uno" if org == "org_1" else None, "pro", "Retail", day)


class GenaiTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = get_spark("tests-genai")

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def enriched(self, rows):
        return self.spark.createDataFrame(rows, ENRICHED)

    def test_one_row_per_org_and_day_with_only_genai_usage(self):
        rows = genai_tokens_by_org_date(self.enriched(
            [ev("a"), ev("b", tokens=250, cost="2.00"), ev("c", service="compute", cost="9.00"),
             ev("d", org="org_2")]), "t").collect()
        got = {r.org_id: r for r in rows}
        self.assertEqual(len(rows), 2)                                             # compute no entra
        self.assertEqual((got["org_1"].org_id, got["org_1"].usage_date, got["org_1"].org_name, got["org_1"].plan_tier,
                          got["org_1"].industry), ("org_1", V2, "Org Uno", "pro", "Retail"))
        self.assertEqual((got["org_1"].genai_tokens, got["org_1"].genai_cost_usd, got["org_1"].events),
                         (350, Decimal("3.500000"), 2))

    def test_days_without_measured_tokens_keep_null_not_zero(self):
        r = genai_tokens_by_org_date(self.enriched([ev("old", day=V1, cost="4.00")]), "t").collect()[0]
        self.assertIsNone(r.genai_tokens)                                          # v1: sin medición, no 0 tokens
        self.assertEqual((r.genai_cost_usd, r.token_events, r.tokens_coverage), (Decimal("4.000000"), 0, 0.0))

    def test_zero_tokens_is_a_measurement(self):
        r = genai_tokens_by_org_date(self.enriched([ev("z", tokens=0)]), "t").collect()[0]
        self.assertEqual((r.genai_tokens, r.token_events, r.tokens_coverage), (0, 1, 1.0))

    def test_negative_costs_are_counted_and_included(self):
        r = genai_tokens_by_org_date(self.enriched([ev("a", cost="5.00"), ev("n", cost="-2.00", neg=True)]),
                                     "t").collect()[0]
        self.assertEqual((r.genai_cost_usd, r.negative_cost_events, r.negative_cost_usd),
                         (Decimal("3.000000"), 1, Decimal("-2.000000")))

    def test_build_reconciles_with_silver_and_the_finops_mart(self):
        enriched = self.enriched([ev("a"), ev("b", day=V1), ev("c", service="compute"), ev("d", org="org_2")])
        finops = org_daily_usage_by_service(enriched, "t")
        with RunLog("t_g6", runs_dir=self.tmp / "_runs") as run:
            gold = build_genai(self.spark, run, enriched, finops, self.tmp / "gold")
        c = run.data["counts"]
        self.assertEqual((gold.count(), c["gold_tokens"], c["gold_dias_sin_tokens"], c["gold_sin_organizacion"]),
                         (3, 200, 1, 1))
        self.assertTrue(all(b["ok"] for b in run.data["balances"]))

    def test_build_fails_if_finops_disagrees(self):
        enriched = self.enriched([ev("a"), ev("b")])
        finops = org_daily_usage_by_service(self.enriched([ev("a")]), "t")          # al mart FinOps le falta "b"
        with self.assertRaises(RuntimeError):
            with RunLog("t_g6", runs_dir=self.tmp / "_runs") as run:
                build_genai(self.spark, run, enriched, finops, self.tmp / "gold")


if __name__ == "__main__":
    unittest.main()
