"""Pruebas de las vistas de serving de las consultas 3, 4 y 5 (entrega final, D-25).

Ejecutar: python -m unittest tests.test_serving_views -v
Usan filas de Gold armadas a mano; NO usan el dataset real.
"""
import datetime as dt
import re
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

from src.common.config import REPO_ROOT
from src.common.runlog import RunLog
from src.common.spark import get_spark
from src.gold.serving_views import ALL, QUERIES, build_view, genai_daily_by_scope, revenue_by_scope_month, \
    support_daily_by_scope
from src.serving.cassandra import cql_statements

D1, D2 = dt.date(2025, 8, 30), dt.date(2025, 8, 31)
TICKETS = ("org_id string, org_name string, ticket_date date, severity string, tickets long, "
           "tickets_sla_breached long")
REVENUE = ("org_id string, org_name string, month date, invoices long, subtotal_usd decimal(18,6), "
           "credits_usd decimal(18,6), taxes_usd decimal(18,6), revenue_usd decimal(18,6)")
GENAI = ("org_id string, org_name string, usage_date date, genai_tokens long, genai_cost_usd decimal(18,6), "
         "events long, token_events long")


class ServingViewsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = get_spark("tests-serving-views")

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def rows(self, df, day):
        return {(r.scope, r[day]): r for r in df.collect()}

    def tickets(self):
        return self.spark.createDataFrame([
            ("org_1", "Uno", D2, "critical", 1, 1), ("org_1", "Uno", D2, "low", 1, 0),
            ("org_2", "Dos", D2, "high", 18, 0), ("org_2", "Dos", D1, "low", 4, 1)], TICKETS)

    def test_support_has_total_and_per_org_rows_with_rates_from_counts(self):
        rows = self.rows(support_daily_by_scope(self.tickets(), "t"), "ticket_date")
        self.assertEqual(set(rows), {(ALL, D2), (ALL, D1), ("org_1", D2), ("org_2", D2), ("org_2", D1)})
        total = rows[(ALL, D2)]
        self.assertEqual((total.scope, total.ticket_date), (ALL, D2))
        self.assertEqual((total.tickets, total.critical_tickets, total.tickets_sla_breached,
                          total.critical_sla_breached), (20, 1, 1, 1))
        self.assertEqual(total.sla_breach_rate, 0.05)          # 1 / 20, no el promedio de 0,5 y 0 de cada org
        self.assertEqual(total.critical_sla_breach_rate, 1.0)
        self.assertEqual(total.scope_name, "Todas las organizaciones")
        self.assertEqual(rows[("org_1", D2)].scope_name, "Uno")

    def test_critical_rate_is_null_on_days_without_critical_tickets(self):
        r = self.rows(support_daily_by_scope(self.tickets(), "t"), "ticket_date")[(ALL, D1)]
        self.assertEqual((r.critical_tickets, r.critical_sla_breach_rate), (0, None))

    def test_revenue_total_adds_orgs_and_keeps_exact_decimals(self):
        m = dt.date(2025, 8, 1)
        df = self.spark.createDataFrame([("org_1", "Uno", m, 1, Decimal("100.10"), Decimal("1.00"), Decimal("21.00"),
                                          Decimal("120.10")),
                                         ("org_2", "Dos", m, 1, Decimal("0.20"), Decimal("0"), Decimal("0.04"),
                                          Decimal("0.24"))], REVENUE)
        total = self.rows(revenue_by_scope_month(df, "t"), "month")[(ALL, m)]
        self.assertEqual((total.scope, total.month, total.invoices, total.organizations), (ALL, m, 2, 2))
        self.assertEqual((total.subtotal_usd, total.credits_usd, total.taxes_usd, total.revenue_usd),
                         (Decimal("100.30"), Decimal("1.00"), Decimal("21.04"), Decimal("120.34")))

    def test_genai_tokens_stay_null_when_nobody_measured_them(self):
        df = self.spark.createDataFrame([("org_1", "Uno", D1, None, Decimal("4"), 2, 0),
                                         ("org_2", "Dos", D1, None, Decimal("1"), 1, 0),
                                         ("org_1", "Uno", D2, 300, Decimal("2"), 1, 1)], GENAI)
        rows = self.rows(genai_daily_by_scope(df, "t"), "usage_date")
        self.assertEqual((rows[(ALL, D1)].genai_tokens, rows[(ALL, D1)].genai_cost_usd, rows[(ALL, D1)].organizations),
                         (None, Decimal("5.000000"), 2))
        self.assertEqual((rows[(ALL, D2)].genai_tokens, rows[(ALL, D2)].tokens_coverage), (300, 1.0))
        r = rows[(ALL, D1)]
        self.assertEqual((r.scope, r.usage_date, r.events, r.token_events), (ALL, D1, 3, 0))

    def test_build_reconciles_total_and_orgs_with_gold(self):
        with RunLog("t_g7", runs_dir=self.tmp / "_runs") as run:
            view = build_view(self.spark, run, "support_daily_by_scope", self.tickets(), self.tmp / "v")
        self.assertEqual(view.count(), 5)
        self.assertTrue(all(b["ok"] for b in run.data["balances"]))

    def test_reference_queries_match_the_cql_file(self):
        """La consulta de Spark y la de CQL tienen que pedir lo mismo: misma tabla, mismo filtro, mismas columnas."""
        cql = cql_statements(REPO_ROOT / "cql" / "02_queries.cql")[2:]
        for statement, (view, where, columns, _) in zip(cql, QUERIES.values()):
            text = " ".join(statement.split())
            self.assertIn(f"FROM cloud_analytics.{view} WHERE {where}", text)
            self.assertEqual(re.search(r"SELECT (.*) FROM", text).group(1).split(", "), columns)


if __name__ == "__main__":
    unittest.main()
