"""Pruebas de la normalización de servicios y regiones (entrega final, F-06, D-26).

Ejecutar: python -m unittest tests.test_normalization -v
Usan filas armadas a mano; NO usan el dataset real.
"""
import datetime as dt
import tempfile
import unittest

from pyspark.sql import functions as F

from scripts.check_normalization import profile, resource_mismatches
from src.batch.silver_events import apply_fixes, apply_rules, deduplicate, to_silver
from src.batch.silver_masters import conform_customers_orgs, conform_resources
from src.common.normalize import REGIONS, SERVICES, code
from src.common.schemas import BRONZE_EVENTS_SCHEMA
from src.common.spark import get_spark
from src.streaming.silver_events_live import live_events

TS = dt.datetime(2025, 8, 31, 10, 0)
D = dt.date(2025, 8, 31)


def event(i, service, region):
    return (i, TS, D, "org_1", "res_1", service, region, "requests", 10.0, "count", 1.0, 2, 0.0, None,
            "f.jsonl", TS, TS, "r1", D, 1)


class NormalizationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = get_spark("tests-normalization")

    def codes(self, values):
        df = self.spark.createDataFrame([(v,) for v in values], "c string")
        return [r[0] for r in df.select(code("c")).collect()]

    def test_code_lowercases_and_trims_and_keeps_null(self):
        self.assertEqual(self.codes([" Compute ", "US-EAST", "genai", None]), ["compute", "us-east", "genai", None])

    def test_service_domain_is_the_one_in_the_assignment(self):
        self.assertEqual(set(SERVICES), {"compute", "storage", "database", "networking", "analytics", "genai"})
        self.assertEqual(len(REGIONS), 7)

    def test_silver_events_write_normalized_service_and_region(self):
        bronze = self.spark.createDataFrame([event("e1", " Compute", "US-East ")], BRONZE_EVENTS_SCHEMA)
        ranked = deduplicate(apply_rules(bronze).where(F.col("_rule").isNull()))
        row = to_silver(apply_fixes(ranked.where("_rank = 1")), self.spark.createDataFrame([], "event_id string"),
                        "t").collect()[0]
        self.assertEqual((row.service, row.region), ("compute", "us-east"))

    def test_live_stream_writes_normalized_service_and_region(self):
        with tempfile.TemporaryDirectory() as tmp:            # dropDuplicatesWithinWatermark exige un stream
            rows = self.spark.createDataFrame([event("e1", "GenAI", " sa-east")], BRONZE_EVENTS_SCHEMA)
            rows.write.parquet(tmp + "/b")
            stream = self.spark.readStream.schema(BRONZE_EVENTS_SCHEMA).parquet(tmp + "/b")
            query = (live_events(stream, "24 hours").writeStream.format("memory").queryName("live_normalization")
                     .option("checkpointLocation", tmp + "/chk").trigger(availableNow=True).start())
            query.awaitTermination()
            row = self.spark.table("live_normalization").collect()[0]
        self.assertEqual((row.service, row.region), ("genai", "sa-east"))

    def test_masters_write_normalized_codes_and_keep_column_order(self):
        res = self.spark.createDataFrame([("res_1", "org_1", "Storage ", " EU-WEST", D, "running", None, "r.csv", D)],
                                         "resource_id string, org_id string, service string, region string, "
                                         "created_at date, state string, tags_json string, source_file string, "
                                         "ingest_date date")
        r = conform_resources(res, "t").collect()[0]
        self.assertEqual((r.service, r.region), ("storage", "eu-west"))
        orgs = self.spark.createDataFrame([("org_1", "Uno", "Retail", " AP-South", "pro", False, D, "rep", "active",
                                            "event", 9.0, "o.csv", D)],
                                          "org_id string, org_name string, industry string, hq_region string, "
                                          "plan_tier string, is_enterprise boolean, signup_date date, "
                                          "sales_rep string, "
                                          "lifecycle_stage string, marketing_source string, nps_score double, "
                                          "source_file string, ingest_date date")
        conformed = conform_customers_orgs(orgs, "t")
        self.assertEqual(conformed.collect()[0].hq_region, "ap-south")
        self.assertEqual(conformed.columns[:5], ["org_id", "org_name", "industry", "hq_region", "plan_tier"])

    def test_profile_reports_variants_and_values_outside_the_domain(self):
        bronze = self.spark.createDataFrame([("compute",), ("Compute ",), ("us-east-1",)], "region string")
        silver = bronze.select(code("region").alias("region"))
        p = profile(bronze, silver, "region", REGIONS)
        self.assertEqual(p["variantes_normalizadas"], [{"original": "Compute ", "normalizado": "compute", "filas": 1}])
        self.assertEqual(p["fuera_del_dominio"], {"compute": 2, "us-east-1": 1})      # no son regiones

    def test_events_are_checked_against_their_resource(self):
        events = self.spark.createDataFrame([("res_1", "compute", "us-east"), ("res_1", "storage", "us-east"),
                                             ("res_9", "compute", "us-east")], "resource_id string, service string, "
                                                                               "region string")
        resources = self.spark.createDataFrame([("res_1", "compute", "us-east")],
                                               "resource_id string, service string, region string")
        self.assertEqual(resource_mismatches(events, resources),
                         {"eventos": 3, "sin_recurso": 1, "servicio_distinto": 1, "region_distinta": 0})


if __name__ == "__main__":
    unittest.main()
