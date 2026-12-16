"""Pruebas de configuración operativa de OSai."""

import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ingress"))

from config import ConfiguracionInvalida, cargar_handoff_ttl  # noqa: E402


class PruebasConfiguracionHandoff(unittest.TestCase):
    def _cargar(self, contenido: str) -> int:
        with tempfile.TemporaryDirectory() as temporal:
            ruta = Path(temporal) / "osai-config.yaml"
            ruta.write_text(contenido, encoding="utf-8")
            return cargar_handoff_ttl(ruta)

    def test_convierte_minutos_configurados_a_segundos(self):
        ttl = self._cargar(
            """
handoff:
  minutos_sin_respuesta_humana: 90
"""
        )
        self.assertEqual(ttl, 5400)

    def test_rechaza_un_plazo_no_positivo(self):
        with self.assertRaises(ConfiguracionInvalida):
            self._cargar(
                """
handoff:
  minutos_sin_respuesta_humana: 0
"""
            )

    def test_rechaza_handoff_ausente_o_mal_formado(self):
        for contenido in ("presentacion: {}\n", "handoff: [120]\n"):
            with self.subTest(contenido=contenido):
                with self.assertRaises(ConfiguracionInvalida):
                    self._cargar(contenido)

    def test_falla_si_no_existe_el_archivo(self):
        with tempfile.TemporaryDirectory() as temporal:
            ruta = Path(temporal) / "no-existe.yaml"
            with self.assertRaises(ConfiguracionInvalida):
                cargar_handoff_ttl(ruta)


if __name__ == "__main__":
    unittest.main()
