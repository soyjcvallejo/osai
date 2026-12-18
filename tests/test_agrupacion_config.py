"""La agrupación solo se activa con ajustes explícitos del YAML OSai."""
import os
import sys
import tempfile
import unittest
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ingress"))
import config

class PruebasConfiguracionAgrupacion(unittest.TestCase):
    def cargar(self, texto):
        with tempfile.TemporaryDirectory() as carpeta:
            ruta = Path(carpeta) / "osai-config.yaml"
            ruta.write_text(texto)
            return config.cargar_agrupacion(ruta)

    def test_rechaza_tipos_plazos_y_maximo_menor(self):
        for texto in ("agrupacion: null", "agrupacion: []", "agrupacion: {habilitado: 1}",
                      "agrupacion: {segundos_silencio: true}", "agrupacion: {segundos_silencio: 0}",
                      "agrupacion: {segundos_maximos: .inf}", "agrupacion: {segundos_maximos: .nan}",
                      "agrupacion: {segundos_maximos: 61}", "agrupacion: {segundos_maximos: 1}",
                      "agrupacion: {segundos_silencio: '2'}"):
            with self.subTest(texto=texto), self.assertRaises(config.ConfiguracionInvalida):
                self.cargar(texto)

    def test_activacion_y_tiempos_propios(self):
        self.assertEqual(self.cargar("agrupacion: {habilitado: true, segundos_silencio: 1.5, segundos_maximos: 3}"),
                         {"habilitado": True, "segundos_silencio": 1.5, "segundos_maximos": 3.0})

    def test_entero_desmesurado_da_error_legible_de_configuracion(self):
        try:
            self.cargar("agrupacion: {segundos_maximos: " + "9" * 1000 + "}")
        except Exception as error:
            self.assertIsInstance(error, config.ConfiguracionInvalida)
        else:
            self.fail("no debe admitir un plazo desmesurado")

    def test_ausente_no_cambia_instalaciones_existentes(self):
        self.assertTrue(hasattr(config, "cargar_agrupacion"), "falta cargar_agrupacion")
        self.assertEqual(self.cargar("handoff: {}"), {
            "habilitado": False, "segundos_silencio": 2.0, "segundos_maximos": 10.0})
