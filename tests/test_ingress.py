"""
═══════════════════════════════════════════════════════════════════════════════
 PRUEBAS — comprobar que las piezas críticas siguen funcionando
═══════════════════════════════════════════════════════════════════════════════

QUÉ HACE ESTE ARCHIVO
  Comprueba automáticamente las tres partes del sistema donde un fallo tiene
  consecuencias graves: la comprobación de firmas, el manejo de turnos fallidos, y
  la protección de secretos en el registro.

  NO necesita servidor, ni Redis, ni conexión a internet. Se ejecuta en cualquier
  ordenador en un par de segundos.

CÓMO SE EJECUTAN

    cd ingress
    python3 -m unittest discover -s ../tests -v

  O si prefieres pytest:

    pytest tests/ -v

POR QUÉ ESTAS TRES Y NO OTRAS
  Porque son las que ya fallaron una vez, o las que fallarían en silencio. Un error
  en la firma deja entrar mensajes falsos; un error al manejar un turno fallido hace
  que se pierdan mensajes de clientes sin que nadie se entere; un error en la
  protección de secretos publica claves de API.
"""

import asyncio
import base64
import hashlib
import hmac
import logging
import os
import sys
import unittest

# ── Preparación del entorno ──────────────────────────────────────────────────
# El código lee la configuración de variables de entorno, así que hay que definirlas
# ANTES de importarlo. Se usan valores de mentira: estas pruebas no hablan con nadie.
_SECRETO = "unSecretoDePruebaQueNoEsReal0000"
os.environ.update({
    "ZERNIO_API_KEY": "clave-de-mentira",
    "API_SERVER_KEY": "clave-de-mentira",
    "ZERNIO_V2_SECRET": "whsec_" + base64.b64encode(b"x" * 32).decode(),
    "RUN_POLL_TIMEOUT_SECONDS": "2",     # plazos cortos: las pruebas deben ir rápido
    "RUN_POLL_INTERVAL_SECONDS": "0.05",
})

# Para poder importar main.py, hay que decirle a Python dónde está.
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "ingress"))

import httpx      # noqa: E402
import main       # noqa: E402


def _firmar(cuerpo: bytes, event_id: str, timestamp: str, secreto: str | None = None,
            clave: bytes | None = None) -> str:
    """Calcula una firma válida, igual que la calcularía Zernio.

    Sirve para construir peticiones de prueba que pasen la comprobación.
    """
    if clave is None:
        if secreto is None:
            raise ValueError("hay que pasar `secreto` o `clave`")
        clave = base64.b64decode(secreto.removeprefix("whsec_"))
    mac = hmac.new(clave, f"{event_id}.{timestamp}.".encode() + cuerpo, hashlib.sha256).digest()
    return "v1," + base64.b64encode(mac).decode()


# ═══════════════════════════════════════════════════════════════════════════════
#  PRUEBAS DE LA FIRMA — ¿dejamos entrar mensajes falsos?
# ═══════════════════════════════════════════════════════════════════════════════


class PruebasDeFirma(unittest.TestCase):
    """La firma es la única cosa que separa un mensaje real de uno inventado."""

    def setUp(self):
        self.cuerpo = b'{"hola": "mundo"}'
        self.event_id = "evt_de_prueba_123"
        self.timestamp = str(int(__import__("time").time()))

    def _cabeceras(self, firma, event_id=None, timestamp=None):
        return {
            "webhook-id": event_id or self.event_id,
            "webhook-timestamp": timestamp or self.timestamp,
            "webhook-signature": firma,
        }

    def test_firma_correcta_se_acepta(self):
        """Una firma bien calculada tiene que pasar."""
        firma = _firmar(self.cuerpo, self.event_id, self.timestamp,
                        secreto=main.ZERNIO_V2_SECRET)
        self.assertTrue(main._firma_valida(self.cuerpo, self._cabeceras(firma)))

    def test_firma_de_otro_secreto_se_rechaza(self):
        """Alguien que no conozca el secreto no puede fabricar una firma válida.

        Podría tener la dirección web y el formato, pero sin el secreto no hay forma
        de calcular el sello. Esta es la prueba de que la puerta está cerrada.
        """
        firma = _firmar(self.cuerpo, self.event_id, self.timestamp,
                        clave=b"un secreto que no es el nuestro!!!!!")
        self.assertFalse(main._firma_valida(self.cuerpo, self._cabeceras(firma)))

    def test_cuerpo_manipulado_se_rechaza(self):
        """Si alguien cambia una coma del mensaje, la firma deja de valer."""
        firma = _firmar(self.cuerpo, self.event_id, self.timestamp,
                        secreto=main.ZERNIO_V2_SECRET)
        otro_cuerpo = b'{"hola": "MUNDO"}'
        self.assertFalse(main._firma_valida(otro_cuerpo, self._cabeceras(firma)))

    def test_faltando_cabeceras_se_rechaza(self):
        """Si no vienen las cabeceras esperadas, no hay nada que validar."""
        self.assertFalse(main._firma_valida(self.cuerpo, {}))
        self.assertFalse(main._firma_valida(self.cuerpo, {"webhook-id": "x"}))
        self.assertFalse(main._firma_valida(self.cuerpo, {
            "webhook-id": "x", "webhook-timestamp": "123", "webhook-signature": ""}))

    def test_varios_sellos_basta_con_uno(self):
        """Zernio puede mandar varios sellos; con que uno cuadre, vale.

        Esto pasa durante una rotación de secreto: mandan el viejo y el nuevo a la
        vez para que no se pierda ninguna entrega.
        """
        buena = _firmar(self.cuerpo, self.event_id, self.timestamp,
                        secreto=main.ZERNIO_V2_SECRET)
        inventada = "v1,ZXN0b25vZXN1bmFmaXJtYXZhbGlkYWFhYWFhYWE="
        self.assertTrue(main._firma_valida(self.cuerpo, self._cabeceras(f"{inventada} {buena}")))

    def test_timestamp_no_numerico_se_rechaza(self):
        """Una hora que no es un número indica un mensaje malformado."""
        firma = _firmar(self.cuerpo, self.event_id, self.timestamp,
                        secreto=main.ZERNIO_V2_SECRET)
        cab = self._cabeceras(firma, timestamp="ayer")
        self.assertFalse(main._firma_valida(self.cuerpo, cab))


# ═══════════════════════════════════════════════════════════════════════════════
#  PRUEBAS DEL TURNO — ¿se pierde un mensaje si el agente no responde?
# ═══════════════════════════════════════════════════════════════════════════════


class PruebasDeTurnoFallido(unittest.TestCase):
    """El fallo que estas pruebas vigilan ya ocurrió una vez.

    Antes, cuando el agente se pasaba de tiempo, `_run_agent` devolvía una respuesta
    vacía en vez de un error. El worker lo interpretaba como «turno terminado bien»,
    lo confirmaba y el mensaje del cliente desaparecía sin que nadie se enterara.

    Ahora lanza `TurnoSinRespuesta` a propósito, y estas pruebas lo comprueban.
    """

    def _ejecutar(self, respuestas):
        """Simula las respuestas del agente, sin llamar a nadie de verdad."""
        iterador = iter(respuestas)

        def responder(_request):
            return httpx.Response(200, json=next(iterador))

        async def correr():
            transporte = httpx.MockTransport(responder)
            async with httpx.AsyncClient(transport=transporte) as cliente:
                return await main._run_agent(cliente, "hola", "wa:1", "evt-1")

        return asyncio.run(correr())

    def test_turno_normal_devuelve_la_respuesta(self):
        ses, texto = self._ejecutar([{"run_id": "r1"},
                                     {"status": "completed", "output": "Buenas tardes"}])
        self.assertEqual(texto, "Buenas tardes")

    def test_pasarse_de_tiempo_lanza_error(self):
        """EL FALLO PRINCIPAL: antes esto devolvía vacío y el mensaje se perdía."""
        with self.assertRaises(main.TurnoSinRespuesta):
            self._ejecutar([{"run_id": "r1"}] + [{"status": "running"}] * 200)

    def test_terminar_sin_texto_lanza_error(self):
        """Terminar «bien» pero sin decir nada es, para el cliente, no haber respondido."""
        with self.assertRaises(main.TurnoSinRespuesta):
            self._ejecutar([{"run_id": "r1"}, {"status": "completed", "output": "   "}])

    def test_agente_que_falla_lanza_error(self):
        """Si el agente se rinde, hay que reintentar, no darlo por bueno."""
        with self.assertRaises(main.TurnoSinRespuesta):
            self._ejecutar([{"run_id": "r1"}, {"status": "failed"}])

    def test_sin_run_id_lanza_error(self):
        with self.assertRaises(main.TurnoSinRespuesta):
            self._ejecutar([{"nada": True}])


# ═══════════════════════════════════════════════════════════════════════════════
#  PRUEBAS DE LA DERIVACIÓN — ¿llega la marca al cliente?
# ═══════════════════════════════════════════════════════════════════════════════


class PruebasDeDerivacion(unittest.TestCase):
    """La marca `[[DERIVAR]]` es interna: si llegara al cliente, es un fallo grave."""

    def test_la_marca_se_separa_del_texto(self):
        texto, deriva = main._separar_derivacion("Claro que sí. Lo confirmo.\n\n[[DERIVAR]]")
        self.assertTrue(deriva)
        self.assertNotIn("[[DERIVAR]]", texto)   # ← lo importante
        self.assertEqual(texto, "Claro que sí. Lo confirmo.")

    def test_sin_marca_no_deriva(self):
        texto, deriva = main._separar_derivacion("Sí, tenemos stock.")
        self.assertFalse(deriva)
        self.assertEqual(texto, "Sí, tenemos stock.")

    def test_texto_vacio_no_revienta(self):
        self.assertEqual(main._separar_derivacion(""), ("", False))


# ═══════════════════════════════════════════════════════════════════════════════
#  PRUEBAS DE LA PROTECCIÓN DE SECRETOS
# ═══════════════════════════════════════════════════════════════════════════════


class PruebasDeProtecciónDeSecretos(unittest.TestCase):
    """Un secreto en el registro es un secreto publicado. Ya pasó una vez."""

    def test_el_token_sale_tapado(self):
        import logutil
        logutil.configurar()

        registro = logging.getLogger("osai.prueba.secretos")
        capturado = []

        class Capturador(logging.Handler):
            def emit(self, record):
                capturado.append(self.format(record))

        manejador = Capturador()
        manejador.setFormatter(logutil.FormatoSeguro(logutil.FORMATO))
        registro.addHandler(manejador)

        try:
            valor = os.environ["ZERNIO_V2_SECRET"]
            registro.error("la clave es %s", valor)
        finally:
            registro.removeHandler(manejador)

        salida = "\n".join(capturado)
        self.assertNotIn(valor, salida)          # ← lo importante
        self.assertIn("«redactado»", salida)

    def test_el_seguimiento_por_turno_aparece(self):
        import logutil
        logutil.configurar()

        registro = logging.getLogger("osai.prueba.turno")
        capturado = []

        class Capturador(logging.Handler):
            def emit(self, record):
                capturado.append(self.format(record))

        manejador = Capturador()
        manejador.setFormatter(logutil.FormatoSeguro(logutil.FORMATO))
        registro.addHandler(manejador)

        try:
            with logutil.turno("evt_abc"):
                registro.info("dentro")
            registro.info("fuera")
        finally:
            registro.removeHandler(manejador)

        self.assertIn("[evt_abc]", capturado[0])
        self.assertIn("[-]", capturado[1])


if __name__ == "__main__":
    unittest.main(verbosity=2)
