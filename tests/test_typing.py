"""Indicador nativo: contrato Zernio v2 y ciclo de vida sin tráfico externo."""
import asyncio
import json
import unittest
from unittest.mock import AsyncMock, patch
import httpx
from test_ingress import main


class PruebasTyping(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.evt = main.Evento("evt-typing", "message.received", "whatsapp", "incoming",
                               "Consulta de prueba", "chat-typing", "59100000001", None,
                               "+59100000001", False)
        self.config = {"habilitado": True, "numeros_prueba": ["59100000001"],
                       "segundos_renovacion": 10}
        self.parche = patch.object(main, "ESCRITURA", self.config, create=True)
        self.parche.start()
        self.addCleanup(self.parche.stop)
        self.dueno = patch.object(main, "_dueno_humano", return_value=False)
        self.dueno.start()
        self.addCleanup(self.dueno.stop)

    async def test_activa_v2_sin_cuerpo_y_termina_antes_de_enviar(self):
        pasos = []
        def recibir(req):
            pasos.append(req.url.path)
            self.assertEqual(req.content, b"")
            self.assertIn("authorization", req.headers)
            return httpx.Response(200, json={"conversationId": "chat-typing", "sent": True})
        async with httpx.AsyncClient(transport=httpx.MockTransport(recibir)) as cliente:
            async with main._indicador_escritura(cliente, self.evt):
                pasos.append("modelo")
            pasos.append("respuesta")
        self.assertEqual(pasos, ["/v2/conversations/chat-typing/typing-indicators", "modelo", "respuesta"])

    async def test_rechazo_best_effort_no_impide_respuesta(self):
        for status, data in [(200, {"sent": False}), (503, {}), (200, {})]:
            with self.subTest(status=status, data=data):
                calls = []
                def recibir(req):
                    calls.append(req)
                    return httpx.Response(status, json=data)
                async with httpx.AsyncClient(transport=httpx.MockTransport(recibir)) as cliente:
                    async with main._indicador_escritura(cliente, self.evt):
                        self.assertEqual(len(calls), 1)
                self.assertEqual(len(calls), 1)

    async def test_timeout_no_impide_procesamiento(self):
        def recibir(req):
            raise httpx.ReadTimeout("demora simulada", request=req)
        async with httpx.AsyncClient(transport=httpx.MockTransport(recibir)) as cliente:
            async with main._indicador_escritura(cliente, self.evt):
                pass

    async def test_no_activa_para_otro_numero_canal_o_handoff(self):
        cliente = AsyncMock()
        for campo, valor in [("identidad", "59100000002"), ("plataforma", "instagram"),
                             ("standby", True), ("conversation_id", None)]:
            viejo = getattr(self.evt, campo)
            setattr(self.evt, campo, valor)
            async with main._indicador_escritura(cliente, self.evt):
                pass
            setattr(self.evt, campo, viejo)
        with patch.object(main, "_dueno_humano", return_value=True):
            async with main._indicador_escritura(cliente, self.evt):
                pass
        self.config["habilitado"] = False
        async with main._indicador_escritura(cliente, self.evt):
            pass
        cliente.post.assert_not_awaited()

    async def test_cancela_renovacion_y_propaga_error_del_modelo(self):
        cerrado = asyncio.Event()
        async def renovar(*args):
            try:
                await asyncio.Event().wait()
            finally:
                cerrado.set()
        with patch.object(main, "_activar_escritura", AsyncMock(return_value=True)):
            with patch.object(main, "_renovar_escritura", renovar):
                with self.assertRaisesRegex(RuntimeError, "fallo modelo"):
                    async with main._indicador_escritura(AsyncMock(), self.evt):
                        await asyncio.sleep(0)
                        raise RuntimeError("fallo modelo")
        self.assertTrue(cerrado.is_set())

    async def test_renovacion_se_detiene_cuando_entra_un_humano(self):
        with patch.object(main, "_dueno_humano", side_effect=[False, True]):
            with patch.object(main.asyncio, "sleep", AsyncMock()):
                with patch.object(main, "_activar_escritura", AsyncMock(return_value=True)) as activar:
                    await main._renovar_escritura(AsyncMock(), self.evt)
        self.assertEqual(activar.await_count, 1)

    async def test_procesar_evento_termina_typing_antes_del_envio(self):
        pasos = []
        from contextlib import asynccontextmanager
        @asynccontextmanager
        async def indicador(*args):
            pasos.append("inicio")
            try:
                yield
            finally:
                pasos.append("fin")
        async def run(*args):
            pasos.append("modelo")
            return None, "Respuesta."
        async def send(*args):
            pasos.append("envio")
        with patch.object(main, "_indicador_escritura", indicador):
            with patch.object(main, "_run_agent", run):
                with patch.object(main, "_send_to_zernio", send):
                    await main.procesar_evento(self.evt)
        self.assertEqual(pasos, ["inicio", "modelo", "fin", "envio"])

    async def test_no_responde_si_humano_toma_conversacion_durante_modelo(self):
        with patch.object(main, "_dueno_humano", side_effect=[False, False, True]):
            with patch.object(main, "_activar_escritura", AsyncMock(return_value=False)):
                with patch.object(main, "_run_agent", AsyncMock(return_value=(None, "Respuesta."))):
                    with patch.object(main, "_send_to_zernio", AsyncMock()) as send:
                        await main.procesar_evento(self.evt)
        send.assert_not_awaited()

    async def test_renovacion_cancelada_no_deja_peticion_en_vuelo(self):
        en_red = asyncio.Event()
        cancelada = asyncio.Event()
        llamadas = 0
        async def activar(*args):
            nonlocal llamadas
            llamadas += 1
            if llamadas == 1:
                return True
            en_red.set()
            try:
                await asyncio.Event().wait()
            finally:
                cancelada.set()
        self.config["segundos_renovacion"] = 0.001
        with patch.object(main, "_activar_escritura", activar):
            async with main._indicador_escritura(AsyncMock(), self.evt):
                await asyncio.wait_for(en_red.wait(), 1)
        self.assertTrue(cancelada.is_set())
        self.assertEqual(llamadas, 2)
