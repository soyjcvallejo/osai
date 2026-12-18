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
import json
import logging
import os
import sys
import unittest
from unittest.mock import AsyncMock, patch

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
    "HANDOFF_TTL_SECONDS": "1800",  # valor legado: el YAML debe tener precedencia
})
os.environ["OSAI_CONFIG_PATH"] = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "..", "data", "osai-config.yaml.example")
)

# Para poder importar main.py, hay que decirle a Python dónde está.
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "ingress"))

import httpx      # noqa: E402
import main       # noqa: E402
import worker     # noqa: E402


class PruebaHandoffDesdeYAML(unittest.TestCase):
    def test_main_usa_el_tiempo_del_archivo_osai(self):
        self.assertEqual(main.HANDOFF_TTL, 120 * 60)


class TestFormatoCliente(unittest.IsolatedAsyncioTestCase):
    async def test_presentacion_firma_reintento_y_saludo_del_modelo(self):
        mensajes = []
        def recibir(req):
            self.assertEqual(req.url.path, "/v2/messages")
            mensajes.append(json.loads(req.content)["message"])
            return httpx.Response(200)
        from unittest.mock import MagicMock
        almacen = MagicMock()
        estado = {}
        almacen.get.side_effect = estado.get
        almacen.set.side_effect = lambda k, v, **kw: estado.setdefault(k, v)
        async with httpx.AsyncClient(transport=httpx.MockTransport(recibir)) as cliente:
            with patch.object(main, "_redis", almacen):
                for conversacion, evento, texto in [
                    ("chat-prueba", "uno", "Avisaremos al equipo."),
                    ("chat-prueba", "uno", "Avisaremos al equipo."),
                    ("otro-chat", "dos", "Soy OSai, el agente autónomo de Open Support. Puedo ayudarte."),
                    ("chat-prueba", "tres", "Retomo tu consulta. -OSai✨\n\n-OSai✨"),
                    ("chat-duplicado", "cuatro", "Hola, buenas tardes. Soy OSai, el agente autónomo de Open Support.\n\nSí, tenemos el equipo."),
                ]:
                    await main._send_to_zernio(cliente, conversacion, texto, evento)
        saludo = (
            "https://www.opensupport.com.bo/r/OSai\n"
            "Hola, soy OSai, el agente autónomo de Nombre de la empresa cliente, desarrollado por Open Support."
        )
        esperado = saludo + "\n\n"
        self.assertEqual(mensajes, [
            esperado + "Avisaremos al equipo.\n\n-OSai✨",
            esperado + "Avisaremos al equipo.\n\n-OSai✨",
            esperado + "Puedo ayudarte.\n\n-OSai✨",
            "Retomo tu consulta.\n\n-OSai✨",
            esperado + "Sí, tenemos el equipo.\n\n-OSai✨",
        ])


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


# ═══════════════════════════════════════════════════════════════════════════════
#  PRUEBAS DEL HANDOFF — ¿se pisan el agente y una persona?
# ═══════════════════════════════════════════════════════════════════════════════


class PruebasDeHandoff(unittest.TestCase):
    """La regla del handoff:

    Una conversación tiene UN dueño (el agente o una persona) y el agente solo
    responde mientras es suya. Estas pruebas comprueban:
      · un envío de una persona aparta al agente (sentVia null o "human")
      · un envío de la API o de una automatización NO lo aparta
      · el apartado caduca solo, pasadas HANDOFF_TTL (red de seguridad)
    """

    def setUp(self):
        # Estado compartido del módulo: se limpia para que cada prueba parta de cero.
        main._memory.clear()
        main._dueno_memoria.clear()
        if main._redis is not None:
            try:
                main._redis.delete(main.CLAVE_DUENO + "wa:15550100101")
            except Exception:  # noqa: BLE001
                pass

    def _payload_sent(self, sent_via):
        """Un `message.sent` con la forma REAL que manda Zernio (capturada en producción)."""
        return {
            "id": "evt_handoff", "type": "message.sent", "apiVersion": 2,
            "createdAt": "2026-01-01T00:00:00.000Z",
            "data": {
                "conversation": {"id": "conversation-test",
                                 "platformConversationId": "15550100101",
                                 "participantId": "15550100101",
                                 "contactId": "contact-test"},
                "object": {"id": "wamid.DE_PRUEBA", "conversationId": "conversation-test",
                           "accountId": "account-test", "platform": "whatsapp",
                           "direction": "outgoing", "message": "respuesta de prueba",
                           "sentVia": sent_via},
            },
        }

    def _cabeceras(self, event_id="evt_handoff"):
        return {"webhook-id": event_id,
                "webhook-timestamp": str(int(main.time.time())),
                "webhook-signature": "no-se-valida-aqui"}

    # ── una persona aparta al agente ──────────────────────────────────────────

    def test_respuesta_desde_la_app_aparta_al_agente(self):
        """La app y WhatsApp Web mandan sentVia=null: es una persona."""
        main._procesar_envio(self._payload_sent(None), self._cabeceras())
        self.assertTrue(main._dueno_humano("wa:15550100101"))

    def test_respuesta_desde_el_panel_aparta_al_agente(self):
        """El panel de Zernio manda sentVia=human: también es una persona."""
        main._procesar_envio(self._payload_sent("human"), self._cabeceras())
        self.assertTrue(main._dueno_humano("wa:15550100101"))

    def test_el_agente_no_se_confunde_con_una_persona(self):
        """La respuesta del propio agente llega con sentVia=api: se ignora."""
        main._procesar_envio(self._payload_sent("api"), self._cabeceras())
        self.assertFalse(main._dueno_humano("wa:15550100101"))

    def test_las_automatizaciones_no_son_personas(self):
        for via in ("broadcast", "sequence", "workflow", "comment_automation", "bulk-api"):
            main._procesar_envio(self._payload_sent(via),
                                 self._cabeceras(f"evt_handoff_{via}"))
        self.assertFalse(main._dueno_humano("wa:15550100101"))

    def test_envio_sin_conversacion_no_cambia_nada(self):
        """Sin participante conocido no hay a quién apartar: se ignora."""
        payload = self._payload_sent(None)
        payload["data"]["conversation"] = {}
        main._procesar_envio(payload, self._cabeceras())
        self.assertFalse(main._dueno_humano("wa:15550100101"))

    # ── la devolución por tiempo ──────────────────────────────────────────────

    def test_el_apartado_caduca_solo(self):
        """Pasadas HANDOFF_TTL sin más respuestas humanas, la conversación vuelve al agente."""
        main._marcar_dueno_humano("wa:15550100101", ahora=1000.0)
        self.assertTrue(main._dueno_humano("wa:15550100101", ahora=1000.0))
        self.assertTrue(main._dueno_humano("wa:15550100101", ahora=1000.0 + main.HANDOFF_TTL - 1))
        self.assertFalse(main._dueno_humano("wa:15550100101", ahora=1000.0 + main.HANDOFF_TTL + 1))

    def test_cada_respuesta_humana_reinicia_el_contador(self):
        """La persona no pierde la conversación a mitad de la atención."""
        main._marcar_dueno_humano("wa:15550100101", ahora=1000.0)
        main._marcar_dueno_humano("wa:15550100101", ahora=1000.0 + main.HANDOFF_TTL - 10)
        # justo después del vencimiento de la PRIMERA marca, la segunda sigue viva
        self.assertTrue(main._dueno_humano("wa:15550100101", ahora=1000.0 + main.HANDOFF_TTL + 5))


class PruebasDeControlHandoff(unittest.TestCase):
    """Órdenes explícitas por el contacto y por Telegram privado."""

    class RedisFalso:
        def __init__(self):
            self.valores = {}
            self.ttls = {}

        def set(self, key, value, ex=None, nx=False):
            if nx and key in self.valores:
                return False
            self.valores[key] = str(value)
            self.ttls[key] = ex if ex is not None else -1
            return True

        def get(self, key):
            return self.valores.get(key)

        def expire(self, key, seconds):
            if key not in self.valores:
                return False
            self.ttls[key] = seconds
            return True

        def ttl(self, key):
            return self.ttls.get(key, -2)

        def delete(self, *keys):
            borradas = 0
            for key in keys:
                if key in self.valores:
                    borradas += 1
                    self.valores.pop(key, None)
                    self.ttls.pop(key, None)
            return borradas

        def xadd(self, key, fields, **kwargs):
            self.valores.setdefault(key, []).append(fields)
            return str(len(self.valores[key]))

        def scan_iter(self, match=None, count=100):
            import fnmatch
            for key in list(self.valores):
                if match is None or fnmatch.fnmatch(key, match):
                    yield key


    def setUp(self):
        self.redis_anterior = main._redis
        self.allowed_anterior = os.environ.get("TELEGRAM_ALLOWED_USERS")
        self.redis_falso = self.RedisFalso()
        main._redis = self.redis_falso
        main._memory.clear()
        main._dueno_memoria.clear()
        main._handoff_meta_memoria.clear()

    def tearDown(self):
        main._redis = self.redis_anterior
        main._dueno_memoria.clear()
        main._handoff_meta_memoria.clear()
        if self.allowed_anterior is None:
            os.environ.pop("TELEGRAM_ALLOWED_USERS", None)
        else:
            os.environ["TELEGRAM_ALLOWED_USERS"] = self.allowed_anterior

    class RespuestaTelegramFalsa:
        def raise_for_status(self):
            return None

        def json(self):
            return {"ok": True}

    class ClienteTelegramFalso:
        def __init__(self):
            self.mensajes = []

        async def post(self, url, json):
            self.mensajes.append(json)
            return PruebasDeControlHandoff.RespuestaTelegramFalsa()

    async def _enviar_orden_zernio(self, texto, event_id, standby=False):
        payload = {
            "id": event_id,
            "type": "message.received",
            "data": {
                "object": {
                    "platform": "whatsapp", "direction": "incoming", "message": texto,
                    "conversationId": "conv-de-prueba", "senderId": "59100000001",
                    "senderName": "Cliente de prueba", "senderPhoneNumber": "59100000001",
                },
                "metadata": {"standby": standby},
            },
        }
        raw = json.dumps(payload, ensure_ascii=False).encode()
        timestamp = str(int(__import__("time").time()))
        headers = {
            "webhook-id": event_id,
            "webhook-timestamp": timestamp,
            "webhook-signature": _firmar(raw, event_id, timestamp,
                                          secreto=main.ZERNIO_V2_SECRET),
        }
        transporte = httpx.ASGITransport(app=main.app)
        async with httpx.AsyncClient(transport=transporte, base_url="http://test") as cliente:
            return await cliente.post("/webhooks/zernio", content=raw, headers=headers)

    def test_contacto_puede_pedir_osai_mientras_hay_handoff_y_standby(self):
        sesion = "wa:59100000001"
        main._marcar_dueno_humano(sesion)

        respuesta = asyncio.run(self._enviar_orden_zernio(
            "chatear con OSai", "evt-volver-osai", standby=True,
        ))

        self.assertEqual(respuesta.status_code, 202)
        self.assertFalse(main._dueno_humano(sesion))
        self.assertEqual(len(self.redis_falso.valores[main.COLA]), 1)

    def test_contacto_puede_pedir_humano_y_queda_encolado(self):
        sesion = "wa:59100000001"

        respuesta = asyncio.run(self._enviar_orden_zernio(
            "Quiero hablar con una persona", "evt-pedir-humano", standby=True,
        ))

        self.assertEqual(respuesta.status_code, 202)
        self.assertTrue(main._dueno_humano(sesion))
        self.assertEqual(len(self.redis_falso.valores[main.COLA]), 1)
        filas = main._listar_handoffs()
        self.assertEqual(filas[0]["nombre"], "Cliente de prueba")

    def test_pedido_osai_se_confirma_sin_llamar_al_modelo(self):
        evt = main.Evento(
            event_id="evt-control-osai", tipo="message.received", plataforma="whatsapp",
            direccion="incoming", text="chatear con OSai", conversation_id="conv-1",
            identidad="59100000001", nombre="Usuario de prueba", telefono="59100000001", standby=False,
        )
        main._marcar_dueno_humano(evt.session_key)
        enviar = AsyncMock()

        with patch.object(main, "_send_to_zernio", enviar):
            with patch.object(main, "enviar_telegram", AsyncMock()):
                asyncio.run(main._procesar_orden_del_contacto(evt, "osai"))

        self.assertFalse(main._dueno_humano(evt.session_key))
        self.assertEqual(enviar.await_args.args[1:], (
            "conv-1", "Listo, OSai retoma la conversación. ¿En qué puedo ayudarte?",
            "reply:evt-control-osai",
        ))

    def test_pedido_humano_se_confirma_y_escala_sin_llamar_al_modelo(self):
        evt = main.Evento(
            event_id="evt-control-humano", tipo="message.received", plataforma="whatsapp",
            direccion="incoming", text="chatear con humano", conversation_id="conv-1",
            identidad="59100000001", nombre="Usuario de prueba", telefono="59100000001", standby=False,
        )
        enviar = AsyncMock()
        notificar = AsyncMock(return_value=True)

        with patch.object(main, "_send_to_zernio", enviar):
            with patch.object(main, "enviar_telegram", notificar):
                asyncio.run(main._procesar_orden_del_contacto(evt, "humano"))

        self.assertTrue(main._dueno_humano(evt.session_key))
        self.assertTrue(notificar.await_args.args[0].startswith("🙋 El contacto solicitó atención humana"))
        self.assertEqual(enviar.await_args.args[1:], (
            "conv-1", "Gracias. Avisaremos a una persona del equipo para que continúe tu atención.",
            "reply:evt-control-humano",
        ))

    def test_lista_privada_muestra_nombre_y_comando_de_seleccion(self):
        os.environ["TELEGRAM_ALLOWED_USERS"] = "4242"
        main._guardar_handoff_metadata("wa:59100000001", nombre="Cliente de prueba",
                                       telefono="59100000001")
        main._marcar_dueno_humano("wa:59100000001")
        cliente = self.ClienteTelegramFalso()
        update = {"message": {"from": {"id": 4242},
                               "chat": {"id": 4242, "type": "private"},
                               "text": "/osai lista"}}

        asyncio.run(worker._procesar_actualizacion_telegram(update, self.redis_falso, cliente))

        self.assertEqual(len(cliente.mensajes), 1)
        self.assertIn("Cliente de prueba", cliente.mensajes[0]["text"])
        self.assertIn("/osai 59100000001", cliente.mensajes[0]["text"])

    def test_sondeo_no_se_activa_si_reutiliza_el_token_de_avisos(self):
        os.environ["TELEGRAM_ALLOWED_USERS"] = "4242"
        parar = asyncio.Event()

        with patch.object(main, "TELEGRAM_TOKEN", "mismo-token"):
            with patch.object(worker, "TELEGRAM_CONTROL_TOKEN", "mismo-token"):
                asyncio.run(worker._sondear_telegram_control(self.redis_falso, parar))

        self.assertNotIn(worker.TELEGRAM_OFFSET_KEY, self.redis_falso.valores)

    def test_no_autorizado_o_grupo_no_puede_liberar(self):
        os.environ["TELEGRAM_ALLOWED_USERS"] = "4242"
        sesion = "wa:59100000001"
        main._marcar_dueno_humano(sesion)
        cliente = self.ClienteTelegramFalso()
        update = {"message": {"from": {"id": 9999},
                               "chat": {"id": 9999, "type": "private"},
                               "text": "/osai 59100000001"}}
        asyncio.run(worker._procesar_actualizacion_telegram(update, self.redis_falso, cliente))
        self.assertTrue(main._dueno_humano(sesion))
        self.assertEqual(cliente.mensajes, [])

        update["message"]["from"]["id"] = 4242
        update["message"]["chat"] = {"id": -100, "type": "group"}
        asyncio.run(worker._procesar_actualizacion_telegram(update, self.redis_falso, cliente))
        self.assertTrue(main._dueno_humano(sesion))
        self.assertEqual(cliente.mensajes, [])

    def test_usuario_autorizado_libera_solo_el_numero_elegido(self):
        os.environ["TELEGRAM_ALLOWED_USERS"] = "4242"
        una, otra = "wa:59100000001", "wa:59100000002"
        main._marcar_dueno_humano(una)
        main._marcar_dueno_humano(otra)
        cliente = self.ClienteTelegramFalso()
        update = {"message": {"from": {"id": 4242},
                               "chat": {"id": 4242, "type": "private"},
                               "text": "/osai 59100000001 Cliente de prueba"}}

        asyncio.run(worker._procesar_actualizacion_telegram(update, self.redis_falso, cliente))

        self.assertFalse(main._dueno_humano(una))
        self.assertTrue(main._dueno_humano(otra))
        self.assertEqual(len(cliente.mensajes), 1)
        self.assertIn("devuelta a OSai", cliente.mensajes[0]["text"])

    def test_reconoce_peticiones_explicitas_de_humano(self):
        for frase in (
            "chatear con humano",
            "Quiero hablar con una persona, por favor.",
            "hablar con un asesor",
        ):
            with self.subTest(frase=frase):
                self.assertEqual(main._clasificar_comando_handoff(frase), "humano")

    def test_reconoce_peticiones_explicitas_de_osai(self):
        for frase in (
            "chatear con OSai",
            "hablar con la IA",
            "Quiero volver a chatear con OSai.",
        ):
            with self.subTest(frase=frase):
                self.assertEqual(main._clasificar_comando_handoff(frase), "osai")

    def test_no_interpreta_menciones_o_negaciones_como_orden(self):
        for frase in (
            "No quiero hablar con un humano",
            "Mi amigo escribió chatear con OSai",
            "¿Hay un humano disponible?",
        ):
            with self.subTest(frase=frase):
                self.assertIsNone(main._clasificar_comando_handoff(frase))

    def test_parsea_lista_y_numero_con_espacios_en_formato_privado(self):
        self.assertEqual(main._parsear_comando_telegram("/osai lista"), ("lista", None))
        self.assertEqual(
            main._parsear_comando_telegram("/osai 59100000001 Cliente de prueba"),
            ("retomar", "59100000001"),
        )
        self.assertEqual(
            main._parsear_comando_telegram("/osai@OsaiControlBot 59100000001"),
            ("retomar", "59100000001"),
        )

    def test_ignora_un_numero_ambiguo_o_comando_no_permitido(self):
        self.assertEqual(main._parsear_comando_telegram("/osai todos"), ("ayuda", None))
        self.assertEqual(main._parsear_comando_telegram("/osai 123"), ("ayuda", None))
        self.assertIsNone(main._parsear_comando_telegram("/start"))

    def test_lista_handoffs_con_nombre_y_tiempo_restante(self):
        sesion = "wa:59100000001"
        main._guardar_handoff_metadata(
            sesion, nombre="Cliente de prueba", telefono="59100000001",
            conversation_id="conv-1",
        )
        main._marcar_dueno_humano(sesion)

        filas = main._listar_handoffs()

        self.assertEqual(len(filas), 1)
        self.assertEqual(filas[0]["session_key"], sesion)
        self.assertEqual(filas[0]["nombre"], "Cliente de prueba")
        self.assertEqual(filas[0]["telefono"], "59100000001")
        self.assertGreater(filas[0]["segundos_restantes"], 0)

    def test_liberar_una_conversacion_no_libera_las_demas(self):
        una, otra = "wa:59100000001", "wa:59100000002"
        main._marcar_dueno_humano(una)
        main._marcar_dueno_humano(otra)

        self.assertTrue(main._liberar_dueno_humano(una))

        self.assertFalse(main._dueno_humano(una))
        self.assertTrue(main._dueno_humano(otra))
        self.assertEqual(main._listar_handoffs()[0]["session_key"], otra)




class PruebasSaludoPorInactividad(unittest.IsolatedAsyncioTestCase):
    class RedisConReloj(PruebasDeControlHandoff.RedisFalso):
        def __init__(self):
            super().__init__()
            self.ahora = 0
            self.vencimientos = {}

        def get(self, key):
            if key in self.vencimientos and self.ahora >= self.vencimientos[key]:
                self.delete(key)
            return super().get(key)

        def set(self, key, value, ex=None, nx=False):
            if nx and self.get(key) is not None:
                return False
            resultado = super().set(key, value, ex=ex, nx=False)
            if ex is not None:
                self.vencimientos[key] = self.ahora + ex
            return resultado

        def expire(self, key, seconds):
            if self.get(key) is None:
                return False
            self.vencimientos[key] = self.ahora + seconds
            return True

    async def asyncSetUp(self):
        self.redis = self.RedisConReloj()
        self.parche = patch.object(main, "_redis", self.redis)
        self.parche.start()
        self.addCleanup(self.parche.stop)
        self.mensajes = []
        def recibir(req):
            self.mensajes.append(json.loads(req.content)["message"])
            return httpx.Response(200)
        self.cliente = httpx.AsyncClient(transport=httpx.MockTransport(recibir))
        self.addAsyncCleanup(self.cliente.aclose)
        self.dia = 24 * 3600

    async def enviar(self, evento, chat="chat-inactividad"):
        await main._send_to_zernio(self.cliente, chat, "Respuesta de prueba.", evento)

    def tiene_saludo(self, indice=-1):
        return main.PRESENTACION["mensaje_inicial"] in self.mensajes[indice]

    async def test_primer_mensaje_saluda_y_no_repite_antes_del_plazo(self):
        await self.enviar("primero")
        self.assertTrue(self.tiene_saludo())
        self.redis.ahora += 13 * self.dia
        await self.enviar("segundo")
        self.assertFalse(self.tiene_saludo())

    async def test_saluda_justo_al_cumplir_14_dias_sin_actividad(self):
        await self.enviar("primero")
        self.redis.ahora += 14 * self.dia
        await self.enviar("vuelta")
        self.assertTrue(self.tiene_saludo())

    async def test_respuesta_saliente_reinicia_plazo_no_desde_el_saludo(self):
        await self.enviar("primero")
        self.redis.ahora += 13 * self.dia
        await self.enviar("segundo")
        self.redis.ahora += 2 * self.dia
        await self.enviar("tercero")
        self.assertFalse(self.tiene_saludo())

    async def test_entrante_sin_texto_durante_handoff_reinicia_plazo(self):
        await self.enviar("primero", "conv-de-prueba")
        self.redis.ahora += 13 * self.dia
        harness = PruebasDeControlHandoff()
        respuesta = await harness._enviar_orden_zernio("", "evt-actividad-sin-texto", standby=True)
        self.assertEqual(respuesta.status_code, 200)
        self.redis.ahora += 2 * self.dia
        await self.enviar("vuelta", "conv-de-prueba")
        self.assertFalse(self.tiene_saludo())

    async def test_salida_humana_reinicia_plazo(self):
        await self.enviar("primero", "conversation-test")
        self.redis.ahora += 13 * self.dia
        harness = PruebasDeHandoff()
        main._procesar_envio(harness._payload_sent("human"), harness._cabeceras("evt-actividad-humana"))
        self.redis.ahora += 2 * self.dia
        await self.enviar("vuelta", "conversation-test")
        self.assertFalse(self.tiene_saludo())

    async def test_actividad_tras_vencimiento_no_oculta_saludo_pendiente(self):
        await self.enviar("primero")
        self.redis.ahora += 14 * self.dia
        main._registrar_actividad_presentacion("chat-inactividad")
        await self.enviar("vuelta")
        self.assertTrue(self.tiene_saludo())

    async def test_reintento_conserva_mismo_cuerpo_y_no_afecta_otro_contacto(self):
        await self.enviar("primero")
        await self.enviar("primero")
        self.assertEqual(self.mensajes[0], self.mensajes[1])
        await self.enviar("otro", "chat-distinto")
        self.assertTrue(self.tiene_saludo())

    async def test_error_de_envio_no_marca_presentacion(self):
        def fallar(req):
            return httpx.Response(503)
        async with httpx.AsyncClient(transport=httpx.MockTransport(fallar)) as cliente:
            with self.assertRaises(httpx.HTTPStatusError):
                await main._send_to_zernio(cliente, "chat-fallido", "Respuesta.", "fallido")
        self.assertIsNone(self.redis.get("osai:presentacion:chat-fallido"))




class PruebasSoloZernioV2(unittest.TestCase):
    def test_modulo_no_carga_secreto_legacy(self):
        self.assertFalse(hasattr(main, "ZERNIO_V1_SECRET"))

    def test_diagnostico_no_calcula_firma_legacy(self):
        with patch.object(main.hmac, "new", side_effect=AssertionError("No calcular HMAC legacy")):
            with self.assertLogs("osai.ingress", level="ERROR"):
                main._diag_cabeceras(b"{}", {"x-zernio-signature": "firma-antigua-ficticia"})

    def test_diagnostico_no_prueba_algoritmos_alternativos(self):
        with patch.object(main.hmac, "new", side_effect=AssertionError("No probar variantes de firma")):
            with self.assertLogs("osai.ingress", level="ERROR"):
                main._diagnostico(b"{}", {}, "evt-diag", "123", "firma-ficticia", "firma inválida")

    def test_firma_legacy_no_autoriza_webhook(self):
        firma = hmac.new(b"clave-antigua-ficticia", b"{}", hashlib.sha256).hexdigest()
        self.assertFalse(main._firma_valida(b"{}", {"x-zernio-signature": firma}))

    def test_firma_standard_v2_conserva_prefijo_v1(self):
        raw = b"{}"
        timestamp = str(int(main.time.time()))
        firma = _firmar(raw, "evt-v2-only", timestamp, secreto=main.ZERNIO_V2_SECRET)
        self.assertTrue(firma.startswith("v1,"))
        self.assertTrue(main._firma_valida(raw, {"webhook-id": "evt-v2-only",
                                                "webhook-timestamp": timestamp,
                                                "webhook-signature": firma}))


if __name__ == "__main__":
    unittest.main(verbosity=2)
