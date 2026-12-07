"""Pruebas del chequeo de Landing (check_common.py): orden de llegada de los eventos (entrega final, D-27).

Ejecutar: python -m unittest tests.test_landing_check -v
"""
import importlib.util
import os
import tempfile
import unittest
from pathlib import Path

from src.common.config import REPO_ROOT

spec = importlib.util.spec_from_file_location("check_common", REPO_ROOT / "scripts" / "check_common.py")
check_common = importlib.util.module_from_spec(spec)
spec.loader.exec_module(check_common)


class ArrivalOrderTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def files(self, seconds):
        """Un archivo por valor, con esa fecha de modificación (en segundos desde una base fija)."""
        for i, s in enumerate(seconds):
            f = self.dir / f"events_part_{i:04d}.jsonl"
            f.write_text("{}")
            os.utime(f, (1_750_000_000 + s, 1_750_000_000 + s))
        return check_common.arrival_order(self.dir)

    def test_dates_in_name_order(self):
        order = self.files([0, 60, 120])
        self.assertEqual((order["fechas_distintas_al_ms"], order["orden_por_fecha_igual_al_de_los_nombres"]), (3, True))

    def test_ties_leave_the_order_undefined(self):
        order = self.files([0, 0, 0])                               # p. ej. archivos copiados en el mismo instante
        self.assertEqual((order["fechas_distintas_al_ms"], order["orden_por_fecha_igual_al_de_los_nombres"]),
                         (1, False))

    def test_dates_out_of_name_order(self):
        order = self.files([120, 60, 0])
        self.assertFalse(order["orden_por_fecha_igual_al_de_los_nombres"])
        self.assertEqual(order["primeros_por_fecha"][0], "events_part_0002.jsonl")


if __name__ == "__main__":
    unittest.main()
