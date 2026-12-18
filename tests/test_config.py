"""Pruebas de configuración operativa de OSai."""

import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ingress"))

from config import ConfiguracionInvalida, cargar_handoff_ttl, cargar_presentacion  # noqa: E402


class PruebasConfiguracionHandoff(unittest.TestCase):
    def _cargar(self, contenido: str) -> int:
        with tempfile.TemporaryDirectory() as temporal:
            ruta = Path(temporal) / "osai-config.yaml"
            ruta.write_text(contenido, encoding="utf-8")
            return cargar_handoff_ttl(ruta)

    def test_carga_presentacion_cliente_resuelve_variables(self):
        contenido = (
            "presentacion:\n"
            "  perfil_inicial: cliente\n"
            "  url_inicial: https://www.opensupport.com.bo/r/OSai\n"
            "  dias_inactividad_para_saludar: 14\n"
            "  firma: \"-OSai✨\"\n"
            "  nombre_agente: OSai\n"
            "  empresa_cliente: \"Tecnología Andina\"\n"
            "  empresa_desarrolladora: \"Open Support\"\n"
            "  mensaje_inicial_cliente: \"Hola, soy $nombre_agente, el agente autónomo de $empresa_cliente, desarrollado por $empresa_desarrolladora.\"\n"
            "  mensaje_inicial_open_support: \"Hola, soy $nombre_agente, el agente autónomo de $empresa_desarrolladora.\"\n"
        )
        with tempfile.TemporaryDirectory() as temporal:
            ruta = Path(temporal) / "osai-config.yaml"
            ruta.write_text(contenido, encoding="utf-8")
            resultado = cargar_presentacion(ruta)
        self.assertEqual(resultado["url"], "https://www.opensupport.com.bo/r/OSai")
        self.assertEqual(resultado["dias_inactividad_para_saludar"], 14)
        self.assertEqual(resultado["firma"], "-OSai✨")
        self.assertEqual(resultado["nombre_agente"], "OSai")
        self.assertEqual(
            resultado["mensaje_inicial"],
            "Hola, soy OSai, el agente autónomo de Tecnología Andina, desarrollado por Open Support.",
        )

    def _cargar_presentacion_ejemplo(self, cambios: dict[str, str]):
        ruta_ejemplo = Path(__file__).resolve().parents[1] / "data" / "osai-config.yaml.example"
        contenido = ruta_ejemplo.read_text(encoding="utf-8")
        for anterior, nuevo in cambios.items():
            self.assertEqual(contenido.count(anterior), 1)
            contenido = contenido.replace(anterior, nuevo, 1)
        with tempfile.TemporaryDirectory() as temporal:
            ruta = Path(temporal) / "osai-config.yaml"
            ruta.write_text(contenido, encoding="utf-8")
            return cargar_presentacion(ruta)

    def test_carga_mensaje_inicial_de_open_support(self):
        resultado = self._cargar_presentacion_ejemplo({
            "  perfil_inicial: cliente": "  perfil_inicial: open_support",
        })
        self.assertEqual(
            resultado["mensaje_inicial"],
            "Hola, soy OSai, el agente autónomo de Open Support.",
        )

    def test_rechaza_ventana_de_recuerdo_no_positiva(self):
        with self.assertRaises(ConfiguracionInvalida):
            self._cargar_presentacion_ejemplo({
                "  dias_inactividad_para_saludar: 14": "  dias_inactividad_para_saludar: 0",
            })

    def test_rechaza_variable_desconocida_en_plantilla(self):
        with self.assertRaises(ConfiguracionInvalida):
            self._cargar_presentacion_ejemplo({"de $empresa_cliente,": "de $emprsa_cliente,"})

    def test_rechaza_sintaxis_de_variable_antigua(self):
        with self.assertRaises(ConfiguracionInvalida):
            self._cargar_presentacion_ejemplo({"de $empresa_cliente,": "de <<CLIENTE>>,"})

    def test_doble_dolar_se_convierte_en_dolar_literal(self):
        resultado = self._cargar_presentacion_ejemplo({"desarrollado por $empresa_desarrolladora.": "desarrollado por $empresa_desarrolladora. Costo $$5."})
        self.assertTrue(resultado["mensaje_inicial"].endswith("Costo $5."))

    def test_valores_con_dolar_no_se_interpretan_de_nuevo(self):
        resultado = self._cargar_presentacion_ejemplo({'empresa_cliente: "Nombre de la empresa cliente"': 'empresa_cliente: "Comercial $nombre_agente"'})
        self.assertIn("Comercial $nombre_agente", resultado["mensaje_inicial"])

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




class PruebasConfiguracionEscritura(unittest.TestCase):
    def cargar(self, text):
        from config import cargar_escritura
        with tempfile.TemporaryDirectory() as temporal:
            ruta = Path(temporal) / "osai-config.yaml"
            ruta.write_text(text)
            return cargar_escritura(ruta)

    def test_desactivado_por_defecto_para_instalaciones_existentes(self):
        self.assertFalse(self.cargar("version: 1")['habilitado'])

    def test_carga_habilitado_y_numeros_de_prueba(self):
        p = self.cargar('escritura:\n  habilitado: true\n  numeros_prueba: ["59100000001"]\n  segundos_renovacion: 10\n')
        self.assertTrue(p['habilitado'])
        self.assertEqual(p['numeros_prueba'], ['59100000001'])
        self.assertEqual(p['segundos_renovacion'], 10)

    def test_rechaza_configuracion_invalida(self):
        for bloque in ['habilitado: "true"', 'segundos_renovacion: 0', 'segundos_renovacion: true',
                       'numeros_prueba: [59100000001]', 'numeros_prueba: ["abc"]']:
            with self.subTest(bloque=bloque), self.assertRaises(ConfiguracionInvalida):
                self.cargar('escritura:\n  '+bloque+'\n')


if __name__ == "__main__":
    unittest.main()
