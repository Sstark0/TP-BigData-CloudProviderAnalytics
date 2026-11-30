"""Pruebas de facturación y revenue (entrega final, D-22).

Ejecutar: python -m unittest tests.test_revenue -v
Usan facturas armadas a mano; NO usan el dataset real.
"""
import datetime as dt
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

from src.batch.silver_billing import apply_rules, build_billing, conform
from src.common.runlog import RunLog
from src.common.spark import get_spark
from src.gold.revenue import build_revenue, policy_impact, revenue_by_org_month

BRONZE = ("invoice_id string, org_id string, month date, subtotal decimal(12,2), credits decimal(12,2), "
          "taxes decimal(12,2), currency string, exchange_rate_to_usd decimal(12,6), source_file string, "
          "ingest_date date")
JUN, JUL = dt.date(2025, 6, 1), dt.date(2025, 7, 1)
LOAD = dt.date(2026, 11, 27)


def inv(i, org="org_1", month=JUN, sub="100.00", cred="10.00", tax="21.00", cur="USD", fx="1.000000"):
    d = lambda v: None if v is None else Decimal(v)  # noqa: E731
    return (i, org, month, d(sub), d(cred), d(tax), cur, d(fx), "billing_monthly.csv", LOAD)


class RevenueTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = get_spark("tests-revenue")

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def conformed(self, rows):
        checked = apply_rules(self.spark.createDataFrame(rows, BRONZE))
        return {r.invoice_id: r for r in conform(checked.where("_rule IS NULL"), "t").collect()}

    def test_policy_b_forces_1_for_usd_and_applies_the_rate_otherwise(self):
        rows = self.conformed([inv("u", fx="0.900000"), inv("e", cur="EUR", fx="1.100000")])
        self.assertEqual((rows["u"].fx_applied, rows["u"].fx_usd_rate_forced), (Decimal("1.000000"), True))
        self.assertEqual(rows["u"].revenue_usd, Decimal("111.000000"))            # 100 − 10 + 21
        self.assertEqual(rows["e"].revenue_usd, Decimal("122.100000"))            # 111 × 1,1
        self.assertFalse(rows["e"].fx_usd_rate_forced)
        self.assertEqual(rows["u"].revenue_usd_fx_reported, Decimal("99.900000"))  # política A, solo para comparar
        self.assertEqual(rows["e"].revenue_usd_no_fx, Decimal("111.000000"))      # política C, solo para comparar

    def test_original_amounts_are_kept_and_null_credits_count_as_zero(self):
        r = self.conformed([inv("x", cred=None)])["x"]
        self.assertIsNone(r.credits_original)
        self.assertEqual((r.credits_usd, r.credits_imputed), (Decimal("0E-6"), True))
        self.assertEqual(r.revenue_usd, Decimal("121.000000"))

    def test_negative_subtotal_and_tax_sign_are_flagged_not_changed(self):
        r = self.conformed([inv("n", sub="-200.00", cred=None, tax="42.00")])["n"]
        self.assertEqual((r.subtotal_negative, r.tax_sign_inconsistent), (True, True))
        self.assertEqual(r.revenue_usd, Decimal("-158.000000"))                    # −200 − 0 + 42, sin corregir signos

    def test_currency_change_within_an_org_is_flagged(self):
        rows = self.conformed([inv("a", month=JUN, cur="USD"), inv("b", month=JUL, cur="ARS", fx="0.001500"),
                               inv("c", org="org_2")])
        self.assertTrue(rows["a"].org_currency_changes and rows["b"].org_currency_changes)
        self.assertFalse(rows["c"].org_currency_changes)

    def test_invalid_invoices_are_rejected(self):
        checked = apply_rules(self.spark.createDataFrame(
            [inv("ok"), inv("cur", cur="BRL"), inv("fx", cur="ARS", fx=None), inv(None), inv("amt", tax=None)], BRONZE))
        rules = {r.invoice_id: r._rule for r in checked.collect()}
        self.assertEqual(rules, {"ok": None, "cur": "currency_unknown", "fx": "fx_invalid", None: "key_null",
                                 "amt": "amount_null"})

    def test_original_and_usd_amounts_of_each_component(self):
        r = self.conformed([inv("e", cur="EUR", fx="1.100000")])["e"]
        self.assertEqual((r.invoice_id, r.currency, r.fx_reported, r.fx_applied),
                         ("e", "EUR", Decimal("1.1"), Decimal("1.1")))
        self.assertEqual((r.subtotal_original, r.taxes_original, r.revenue_original),
                         (Decimal("100.00"), Decimal("21.00"), Decimal("111.00")))     # en la moneda de la factura
        self.assertEqual((r.subtotal_usd, r.credits_usd, r.taxes_usd, r.revenue_usd),
                         (Decimal("110"), Decimal("11"), Decimal("23.1"), Decimal("122.1")))
        self.assertEqual(r.revenue_usd, r.subtotal_usd - r.credits_usd + r.taxes_usd)  # cada componente se convierte

    def test_first_failing_rule_is_the_one_recorded(self):
        checked = apply_rules(self.spark.createDataFrame([inv(None, cur="BRL", tax=None)], BRONZE)).collect()
        self.assertEqual(checked[0]._rule, "key_null")                               # el orden de REJECT_RULES

    def test_policy_impact_totals_the_three_fx_policies(self):
        checked = apply_rules(self.spark.createDataFrame([inv("u", fx="0.900000"), inv("e", cur="EUR", fx="1.100000")],
                                                         BRONZE))
        self.assertEqual(policy_impact(conform(checked, "t")),                      # 111 por factura
                         {"A_tasa_informada": "222.00", "B_tasa_informada_usd_1 (aplicada)": "233.10",
                          "C_sin_conversion": "222.00"})

    def test_mart_adds_each_component_and_keeps_currency_and_fx(self):
        billing = conform(apply_rules(self.spark.createDataFrame(
            [inv("a", cur="EUR", fx="1.100000"), inv("b", cur="EUR", fx="1.100000", sub="50.00", cred="0.00",
                                                     tax="10.50")], BRONZE)), "t")
        orgs = self.spark.createDataFrame([("org_1", "Uno", "pro", "Retail")],
                                          "org_id string, org_name string, plan_tier string, industry string")
        r = revenue_by_org_month(billing, orgs, "t").collect()[0]
        self.assertEqual((r.currency, r.fx_reported, r.fx_applied, r.plan_tier, r.industry),
                         ("EUR", Decimal("1.1"), Decimal("1.1"), "pro", "Retail"))
        self.assertEqual((r.subtotal_usd, r.credits_usd, r.taxes_usd, r.revenue_usd, r.revenue_usd_no_fx),
                         (Decimal("165"), Decimal("11"), Decimal("34.65"), Decimal("188.65"), Decimal("171.5")))

    def test_build_reconciles_and_logs_each_rule(self):
        bronze = self.tmp / "bronze" / "billing_monthly" / f"ingest_date={LOAD}"
        self.spark.createDataFrame([inv("a", fx="0.9"), inv("b", cred=None), inv("bad", cur="BRL")],
                                   BRONZE).drop("ingest_date").write.parquet(str(bronze))
        with RunLog("t_b4", runs_dir=self.tmp / "_runs") as run:
            billing = build_billing(self.spark, run, bronze.parent, self.tmp / "silver", self.tmp / "q")
        c = run.data["counts"]
        self.assertEqual((c["silver_facturas"], c["rechazados"], c["calidad.credits_null"],
                          c["calidad.fx_usd_rate_not_1"]), (2, 1, 1, 1))     # solo "a" trae tasa ≠ 1
        self.assertTrue(all(b["ok"] for b in run.data["balances"]))

        orgs = self.spark.createDataFrame([("org_1", "Org Uno", "pro", "Retail")],
                                          "org_id string, org_name string, plan_tier string, industry string")
        with RunLog("t_g4", runs_dir=self.tmp / "_runs") as run:
            gold = build_revenue(self.spark, run, billing, orgs, self.tmp / "gold")
        row = gold.collect()[0]                                                     # a y b son de org_1 en junio
        self.assertEqual((row.invoices, row.revenue_usd, row.org_name), (2, Decimal("232.000000"), "Org Uno"))
        self.assertTrue(row.credits_imputed and row.fx_usd_rate_forced)
        self.assertTrue(all(b["ok"] for b in run.data["balances"]))

    def test_one_row_per_org_and_month(self):
        billing = self.spark.createDataFrame([inv("a"), inv("b", month=JUL), inv("c", org="org_2")], BRONZE)
        checked = conform(apply_rules(billing), "t")
        orgs = self.spark.createDataFrame([("org_1", "Uno", "pro", "R")],
                                          "org_id string, org_name string, plan_tier string, industry string")
        gold = revenue_by_org_month(checked, orgs, "t").collect()
        self.assertEqual(sorted((r.org_id, str(r.month)) for r in gold),
                         [("org_1", "2025-06-01"), ("org_1", "2025-07-01"), ("org_2", "2025-06-01")])


if __name__ == "__main__":
    unittest.main()
