"""Pruebas del orquestador scripts/run_pipeline.py (E2-12): limpieza segura y lectura de registros.

Ejecutar: python -m unittest tests.test_pipeline -v
No ejecutan el pipeline: prueban las dos funciones que pueden hacer daño o mentir si fallan.
"""
import importlib.util
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from src.common.config import REPO_ROOT

spec = importlib.util.spec_from_file_location("run_pipeline", REPO_ROOT / "scripts" / "run_pipeline.py")
pipeline = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pipeline)


class PipelineTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.lake = Path(self._tmp.name) / "datalake"
        self.zones = [self.lake / z for z in ("bronze", "silver", "_checkpoints")]
        for z in self.zones:
            (z / "tabla" / "parte").mkdir(parents=True)
            (z / "tabla" / "parte" / "x.parquet").write_text("datos")
            (z / ".gitkeep").write_text("")
        self.landing = self.lake / "landing"
        self.landing.mkdir()
        (self.landing / "users.csv").write_text("a,b")

    def tearDown(self):
        self._tmp.cleanup()

    def test_clean_empties_derived_zones_but_keeps_gitkeep_and_landing(self):
        with mock.patch.object(pipeline, "DERIVED", self.zones), mock.patch.object(pipeline, "LANDING", self.landing):
            removed = pipeline.clean()
        self.assertEqual(sorted(removed), ["_checkpoints/tabla", "bronze/tabla", "silver/tabla"])
        for z in self.zones:
            self.assertEqual([p.name for p in z.iterdir()], [".gitkeep"])
        self.assertTrue((self.landing / "users.csv").exists())

    def test_clean_refuses_a_folder_that_contains_landing(self):
        with mock.patch.object(pipeline, "DERIVED", [self.lake]), mock.patch.object(pipeline, "LANDING", self.landing):
            with self.assertRaises(RuntimeError):
                pipeline.clean()
        self.assertTrue((self.landing / "users.csv").exists())

    def test_summarize_ignores_runs_older_than_this_pipeline(self):
        runs = Path(self._tmp.name) / "_runs" / "g1_gold_finops"
        runs.mkdir(parents=True)
        old = {"run_id": "20261101T000000Z-aaaa", "status": "ok", "counts": {"x": 1}, "balances": [{"ok": True}]}
        (runs / f"{old['run_id']}.json").write_text(json.dumps(old))
        with mock.patch("src.common.runlog.RUNS", runs.parent):
            self.assertIsNone(pipeline.summarize("g1_gold_finops", since="20261115T000000Z-bbbb"))
            new = dict(old, run_id="20261115T010000Z-cccc", balances=[{"ok": False}])
            (runs / f"{new['run_id']}.json").write_text(json.dumps(new))
            got = pipeline.summarize("g1_gold_finops", since="20261115T000000Z-bbbb")
        self.assertEqual((got["run_id"], got["balances_ok"]), ("20261115T010000Z-cccc", False))

    def test_sample_mode_relaunches_on_the_sample_landing_and_its_own_lake(self):
        sample_lake = Path(self._tmp.name) / "datalake" / "_muestra"
        with mock.patch.object(pipeline, "SAMPLE_LAKE", sample_lake), \
                mock.patch.object(pipeline.subprocess, "run", return_value=mock.Mock(returncode=0)) as run:
            self.assertEqual(pipeline.relaunch_with_sample(), 0)
        env = run.call_args.kwargs["env"]
        self.assertEqual((env["PIPELINE_MUESTRA"], env["DATALAKE_ROOT"], env["LANDING_PATH"]),
                         ("1", str(sample_lake), str(REPO_ROOT / "data" / "sample")))

    def test_sample_lake_is_not_a_zone_that_clean_empties(self):
        self.assertTrue(pipeline.SAMPLE_LAKE.is_relative_to(REPO_ROOT / "datalake"))   # ignorado por git
        self.assertNotIn(pipeline.SAMPLE_LAKE, pipeline.DERIVED)

    def test_sample_mode_never_loads_astra_even_with_credentials(self):
        env = {"PIPELINE_MUESTRA": "1", "ASTRA_DB_APPLICATION_TOKEN": "x", "ASTRA_SECURE_BUNDLE_PATH": "y"}
        out = Path(self._tmp.name) / "evidence"
        with mock.patch.dict(pipeline.os.environ, env), \
                mock.patch.object(pipeline.sys, "argv", ["run_pipeline.py", "--muestra", "--desde", "serving_astra"]), \
                mock.patch.object(pipeline, "RUNS", Path(self._tmp.name) / "_runs"), \
                mock.patch.object(pipeline, "EVIDENCE_DIR", out), \
                mock.patch.object(pipeline, "environment", return_value={}), \
                mock.patch.object(pipeline.subprocess, "run") as run:
            self.assertEqual(pipeline.main(), 0)
        run.assert_not_called()                                    # ningún script, y menos run_serving_astra.py
        record = json.loads((out / "final" / "f_pipeline_muestra.json").read_text())
        self.assertEqual(record["etapas"][0]["estado"], "omitida")
        self.assertIn("--muestra", record["etapas"][0]["motivo"])


if __name__ == "__main__":
    unittest.main()
