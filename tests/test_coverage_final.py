"""Cobertura de las pruebas de la entrega final (F-06, B-08): una prueba por regla y por cálculo de cada mart.

Ejecutar: python -m unittest tests.test_coverage_final -v

No prueba datos: prueba las pruebas. Falla si se agrega una regla de calidad o una columna a un mart de la final y
ninguna prueba la verifica.
    Reglas     cada rule_id de silver_billing y silver_tickets aparece en una aserción de su archivo de pruebas.
    Columnas   cada columna de negocio de las tablas nuevas aparece en una aserción de su archivo de pruebas.
               Las columnas salen de ejecutar las funciones reales sobre DataFrames vacíos: si el código agrega una
               columna, esta prueba la ve sin que nadie actualice una lista.
"Aparece en una aserción" = el nombre está dentro de una llamada self.assert...(...): no alcanza con que figure en el
esquema de los datos de prueba.
"""
import ast
import re
import unittest
from pathlib import Path

from src.batch import silver_billing, silver_tickets
from src.common.catalog import is_technical
from src.common.spark import get_spark
from src.gold.genai import genai_tokens_by_org_date
from src.gold.revenue import revenue_by_org_month
from src.gold.serving_views import genai_daily_by_scope, revenue_by_scope_month, support_daily_by_scope
from src.gold.support import tickets_by_org_date
from tests import test_genai, test_revenue, test_support

TESTS = Path(__file__).resolve().parent
ORGS = "org_id string, org_name string, plan_tier string, industry string"


def asserted_text(test_file: str) -> str:
    """Texto de todas las aserciones (self.assertX(...)) de un archivo de pruebas."""
    source = (TESTS / test_file).read_text(encoding="utf-8")
    calls = [n for n in ast.walk(ast.parse(source)) if isinstance(n, ast.Call)
             and isinstance(n.func, ast.Attribute) and n.func.attr.startswith("assert")]
    return "\n".join(ast.get_source_segment(source, c) for c in calls)


class FinalCoverageTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        spark = get_spark("tests-coverage")
        empty = lambda schema: spark.createDataFrame([], schema)  # noqa: E731
        orgs = empty(ORGS)
        billing = silver_billing.conform(silver_billing.apply_rules(empty(test_revenue.BRONZE)), "t")
        tickets = silver_tickets.conform(silver_tickets.apply_rules(empty(test_support.BRONZE)), "t")
        tickets_mart = tickets_by_org_date(tickets, orgs, "t")
        revenue_mart = revenue_by_org_month(billing, orgs, "t")
        genai_mart = genai_tokens_by_org_date(empty(test_genai.ENRICHED), "t")
        cls.tables = {                                          # tabla → (columnas reales, archivo de pruebas)
            "silver/billing_monthly": (billing.columns, "test_revenue.py"),
            "gold/revenue_by_org_month": (revenue_mart.columns, "test_revenue.py"),
            "silver/support_tickets": (tickets.columns, "test_support.py"),
            "gold/tickets_by_org_date": (tickets_mart.columns, "test_support.py"),
            "gold/genai_tokens_by_org_date": (genai_mart.columns, "test_genai.py"),
            "gold/support_daily_by_scope": (support_daily_by_scope(tickets_mart, "t").columns,
                                            "test_serving_views.py"),
            "gold/revenue_by_scope_month": (revenue_by_scope_month(revenue_mart, "t").columns,
                                            "test_serving_views.py"),
            "gold/genai_daily_by_scope": (genai_daily_by_scope(genai_mart, "t").columns, "test_serving_views.py"),
        }

    def test_every_quality_rule_has_a_test(self):
        for module, test_file in ((silver_billing, "test_revenue.py"), (silver_tickets, "test_support.py")):
            asserted = asserted_text(test_file)
            for rule_id, *_ in module.REJECT_RULES + module.FIX_RULES:
                with self.subTest(regla=rule_id):
                    self.assertRegex(asserted, rf"\b{rule_id}\b", f"{rule_id} no aparece en ninguna aserción")

    def test_every_business_column_of_the_new_tables_has_a_test(self):
        for table, (columns, test_file) in self.tables.items():
            asserted = asserted_text(test_file)
            for column in (c for c in columns if not is_technical(c)):
                with self.subTest(tabla=table, columna=column):
                    self.assertTrue(re.search(rf"\b{column}\b", asserted),
                                    f"{table}.{column} no aparece en ninguna aserción de {test_file}")


if __name__ == "__main__":
    unittest.main()
