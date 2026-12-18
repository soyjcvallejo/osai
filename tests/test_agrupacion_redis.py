"""Integración real, exclusivamente con Redis desechable indicado explícitamente.

Sin OSAI_REDIS_PRUEBAS estas pruebas se omiten; nunca usan REDIS_URL operativo.
Cada caso usa claves únicas y solo elimina sus propias claves al terminar.
"""
import asyncio
import importlib.util
import json
import os
import sys
import unittest
import uuid
from dataclasses import asdict
from unittest.mock import AsyncMock, patch
import redis
import test_ingress

main = test_ingress.main
worker = test_ingress.worker

@unittest.skipUnless(os.getenv("OSAI_REDIS_PRUEBAS"), "requiere Redis aislado explícito")
class PruebasAgrupacionRedis(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.r = redis.from_url(os.environ["OSAI_REDIS_PRUEBAS"], decode_responses=True)
        self.cola = "osai-p1-test:" + uuid.uuid4().hex
        self.grupo = "pruebas"
        self.r.xgroup_create(self.cola, self.grupo, id="0", mkstream=True)
        self.ajustes = {"habilitado": True, "segundos_silencio": .05, "segundos_maximos": .2}

    async def asyncTearDown(self):
        claves = list(self.r.scan_iter(self.cola + "*"))
        if claves:
            self.r.delete(*claves)
        self.r.close()

    def evento(self, numero, texto=None, **cambios):
        datos = dict(event_id="evt-" + str(numero), tipo="message.received", plataforma="whatsapp",
                     direccion="incoming", text=texto or "fragmento " + str(numero),
                     conversation_id="conversacion", identidad="remitente", nombre="Prueba",
                     telefono="000000000", standby=False)
        datos.update(cambios)
        return asdict(main.Evento(**datos))

    def agregar(self, numero, texto=None, identificador="*", **cambios):
        campos = {"evento": json.dumps(self.evento(numero, texto, **cambios))}
        identificador = self.r.xadd(self.cola, campos, id=identificador)
        return identificador, campos

    def primero(self):
        return self.r.xreadgroup(self.grupo, "primero", {self.cola: ">"}, count=1)[0][1][0]

    def agrupador(self, consumidor="primero"):
        self.assertIsNotNone(importlib.util.find_spec("agrupacion"), "falta agrupador durable")
        from agrupacion import Agrupador
        return Agrupador(self.r, self.cola, self.grupo, consumidor, self.ajustes)

    async def test_reinicio_en_agrupacion_conserva_plazos_originales(self):
        self.ajustes.update(segundos_silencio=.15, segundos_maximos=.2)
        self.agregar(1)
        primero = self.primero()
        agrupador = self.agrupador()
        tarea = asyncio.create_task(agrupador.preparar(*primero))
        await asyncio.sleep(.02)
        tarea.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await tarea
        guardado = agrupador.recuperar()
        self.assertEqual(guardado["estado"], "agrupando")
        self.assertEqual(guardado.get("ajustes"), self.ajustes)
        self.ajustes = {"habilitado": False, "segundos_silencio": .5, "segundos_maximos": 1}
        inicio = asyncio.get_running_loop().time()
        lote = await self.agrupador("reiniciado").preparar(*primero)
        self.assertLess(asyncio.get_running_loop().time() - inicio, .3)
        self.assertEqual(lote["evento"]["event_id"], "evt-1")

    async def test_backlog_respeta_silencio_y_maximo_desde_recepcion(self):
        self.ajustes["segundos_maximos"] = .06
        self.agregar(1, identificador="1000-0")
        self.agregar(2, identificador="1040-0")
        self.agregar(3, identificador="1080-0")
        lote = await self.agrupador().preparar(*self.primero())
        self.assertEqual(len(lote["miembros"]), 2)
        self.assertEqual(self.primero()[0], "1080-0")

    async def test_backlog_no_salta_pausa_entre_fragmentos(self):
        self.agregar(1, identificador="1000-0")
        self.agregar(2, identificador="1100-0")
        lote = await self.agrupador().preparar(*self.primero())
        self.assertEqual(len(lote["miembros"]), 1)
        self.assertEqual(self.primero()[0], "1100-0")

    async def test_otro_contacto_cierra_sin_saltarlo(self):
        self.agregar(1, identificador="1000-0")
        self.agregar(2, identificador="1010-0", conversation_id="otro")
        self.agregar(3, identificador="1020-0")
        lote = await self.agrupador().preparar(*self.primero())
        self.assertEqual(len(lote["miembros"]), 1)
        self.assertEqual(self.primero()[0], "1010-0")

    async def test_tope_cien_no_reserva_el_siguiente(self):
        for indice in range(101):
            self.agregar(indice, identificador=f"1000-{indice}")
        lote = await self.agrupador().preparar(*self.primero())
        self.assertEqual(len(lote["miembros"]), 100)
        self.assertEqual(self.primero()[0], "1000-100")

    async def test_repeticion_evento_conserva_originales_sin_repetir_texto(self):
        self.agregar(1, identificador="1000-0")
        self.agregar(1, identificador="1020-0")
        lote = await self.agrupador().preparar(*self.primero())
        self.assertEqual(len(lote["miembros"]), 2)
        self.assertEqual(lote["evento"]["text"], "fragmento 1")
        self.assertEqual(lote["evento"]["event_id"], "evt-1")

    async def test_control_no_se_oculta_ni_espera_debounce(self):
        self.agregar(1, "chatear con OSai")
        procesar = AsyncMock()
        with self.parches_worker(), patch.object(main, "procesar_evento", procesar):
            await asyncio.wait_for(worker.atender(self.r, *self.primero()), timeout=.1)
        self.assertEqual(procesar.await_args.args[0].text, "chatear con OSai")
        self.assertIsNone(self.agrupador().recuperar())

    async def test_orden_separa_dos_textos_normales(self):
        self.agregar(1, identificador="1000-0")
        self.agregar(2, "chatear con humano", identificador="1020-0")
        self.agregar(3, identificador="1040-0")
        lote = await self.agrupador().preparar(*self.primero())
        self.assertEqual(len(lote["miembros"]), 1)
        self.assertEqual(self.primero()[0], "1020-0")

    async def test_fallo_al_apartar_no_confirma_ni_borra_recuperacion(self):
        self.agregar(1, identificador="1000-0")
        self.agregar(2, identificador="1020-0")
        agrupador = self.agrupador()
        lote = await agrupador.preparar(*self.primero())
        lote.update(estado="fallido", intentos=3, motivo="fallo simulado")
        agrupador.guardar(lote)
        destino = self.cola + ":fallidos"
        self.r.set(destino, "tipo equivocado simulado")
        with self.assertRaises(redis.ResponseError):
            agrupador.confirmar(lote, destino)
        self.assertEqual(self.r.xpending(self.cola, self.grupo)["pending"], 2)
        self.assertEqual(agrupador.recuperar(), lote)
        self.r.delete(destino)
        agrupador.confirmar(lote, destino)
        self.assertEqual(self.r.xlen(destino), 1)
        self.assertEqual(self.r.xpending(self.cola, self.grupo)["pending"], 0)

    async def test_manifiesto_protege_originales_tras_recorte_stream(self):
        self.agregar(1, identificador="1000-0")
        self.agregar(2, identificador="1020-0")
        lote = await self.agrupador().preparar(*self.primero())
        self.r.xdel(self.cola, *(m["id"] for m in lote["miembros"]))
        procesar = AsyncMock()
        self.ajustes["habilitado"] = False
        with self.parches_worker(), patch.object(main, "procesar_evento", procesar):
            await worker.reclamar(self.r)
        self.assertEqual(asdict(procesar.await_args.args[0]), lote["evento"])
        self.assertEqual(self.r.xpending(self.cola, self.grupo)["pending"], 0)

    async def test_reclamar_pendientes_sin_manifiesto_conserva_cada_identidad(self):
        for numero, identidad in ((1, "uno"), (2, "uno"), (3, "otro"), (4, "otro")):
            self.agregar(numero, identificador=f"10{numero}0-0", identidad=identidad)
        self.r.xreadgroup(self.grupo, "muerto", {self.cola: ">"}, count=4)
        procesar = AsyncMock()
        with self.parches_worker(), patch.object(worker, "RECLAMO_MS", 0), \
                patch.object(main, "procesar_evento", procesar):
            for _ in range(4):
                await worker.reclamar(self.r)
            self.assertEqual(await worker.reclamar(self.r), 0)
        self.assertEqual([c.args[0].event_id for c in procesar.await_args_list],
                         ["evt-1", "evt-2", "evt-3", "evt-4"])
        self.assertEqual([c.args[0].text for c in procesar.await_args_list],
                         ["fragmento 1", "fragmento 2", "fragmento 3", "fragmento 4"])
        self.assertEqual(self.r.xpending(self.cola, self.grupo)["pending"], 0)

    async def ejecutar_proceso_que_cae(self, fase, primero):
        codigo = f"""
import asyncio, os, sys
sys.path.insert(0, '/src/tests')
import test_ingress, redis
from agrupacion import Agrupador
r = redis.from_url(os.environ['OSAI_REDIS_PRUEBAS'], decode_responses=True)
worker, main = test_ingress.worker, test_ingress.main
worker.COLA, worker.GRUPO, worker.CONSUMIDOR = {self.cola!r}, {self.grupo!r}, 'proceso-que-cae'
worker.AGRUPACION = {self.ajustes!r}
async def caer(evento):
    os._exit(23)
main.procesar_evento = caer
async def ejecutar():
    if {fase!r} == 'agrupando':
        asyncio.create_task(Agrupador(r, worker.COLA, worker.GRUPO,
                            worker.CONSUMIDOR, worker.AGRUPACION).preparar(*{primero!r}))
        await asyncio.sleep(.02)
        os._exit(23)
    await worker.atender(r, *{primero!r})
asyncio.run(ejecutar())
"""
        proceso = await asyncio.create_subprocess_exec(
            sys.executable, "-c", codigo, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT)
        try:
            salida, _ = await asyncio.wait_for(proceso.communicate(), 5)
        finally:
            if proceso.returncode is None:
                proceso.kill()
                await proceso.wait()
        self.assertEqual(proceso.returncode, 23, salida.decode())

    async def test_caida_real_del_proceso_durante_agrupacion(self):
        self.ajustes.update(segundos_silencio=.5, segundos_maximos=1)
        self.agregar(1)
        primero = self.primero()
        await self.ejecutar_proceso_que_cae("agrupando", primero)
        self.assertEqual(self.agrupador().recuperar()["estado"], "agrupando")
        self.agregar(2)
        lote = await self.agrupador("nuevo-proceso").preparar(*primero)
        self.assertEqual(len(lote["miembros"]), 2)
        self.assertEqual(self.r.xpending(self.cola, self.grupo)["pending"], 2)

    async def test_caida_real_del_proceso_durante_procesamiento(self):
        self.agregar(1, identificador="1000-0")
        self.agregar(2, identificador="1020-0")
        primero = self.primero()
        await self.ejecutar_proceso_que_cae("procesando", primero)
        lote = self.agrupador().recuperar()
        self.assertEqual(lote["estado"], "procesando")
        self.agregar(3, identificador="1040-0")
        procesar = AsyncMock()
        with self.parches_worker(), patch.object(main, "procesar_evento", procesar):
            await worker.reclamar(self.r)
        self.assertEqual(asdict(procesar.await_args.args[0]), lote["evento"])
        self.assertEqual(self.primero()[0], "1040-0")

    async def test_http_reintento_mantiene_cuerpo_e_idempotencia_de_lote(self):
        import httpx
        self.agregar(1, identificador="1000-0")
        self.agregar(2, identificador="1020-0")
        peticiones = []
        def responder(peticion):
            peticiones.append(peticion)
            if peticion.url.path.endswith("/runs"):
                return httpx.Response(200, json={"run_id": "run-de-prueba"})
            if "/runs/" in peticion.url.path:
                return httpx.Response(200, json={"status": "completed", "output": "Respuesta de prueba"})
            envios = [p for p in peticiones if p.url.path == "/v2/messages"]
            return httpx.Response(503 if len(envios) == 1 else 200)
        almacen_presentacion = test_ingress.PruebasDeControlHandoff.RedisFalso()
        fabrica_real = httpx.AsyncClient
        def fabrica(**ajustes):
            return fabrica_real(transport=httpx.MockTransport(responder), **ajustes)
        with self.parches_worker(), patch.object(main, "_redis", almacen_presentacion), \
                patch.object(main.httpx, "AsyncClient", fabrica):
            await worker.atender(self.r, *self.primero())
            await worker.reclamar(self.r)
        encargos = [p for p in peticiones if p.url.path.endswith("/runs")]
        envios = [p for p in peticiones if p.url.path == "/v2/messages"]
        self.assertEqual(len(encargos), 2)
        self.assertEqual(len(envios), 2)
        self.assertEqual(encargos[0].content, encargos[1].content)
        self.assertEqual(json.loads(encargos[0].content)["input"], "fragmento 1\n\nfragmento 2")
        self.assertEqual(envios[0].content, envios[1].content)
        clave = encargos[0].headers["Idempotency-Key"]
        self.assertTrue(clave.startswith("lote:"))
        self.assertEqual(encargos[1].headers["Idempotency-Key"], clave)
        self.assertEqual([p.headers["Idempotency-Key"] for p in envios], ["reply:" + clave] * 2)

    async def test_reintento_individual_previo_no_cambia_su_clave_al_agrupar(self):
        uno = self.agregar(1, identificador="1000-0")
        self.agregar(2, identificador="1020-0")
        primero = self.primero()
        campos = {**primero[1], "intentos": "1"}
        procesar = AsyncMock()
        with self.parches_worker(), patch.object(main, "procesar_evento", procesar):
            await worker.atender(self.r, primero[0], campos)
        self.assertEqual(procesar.await_args.args[0].event_id, "evt-1")
        self.assertEqual(self.primero()[0], "1020-0")

    async def test_arranque_recupera_pendientes_sin_esperar_plazo_de_reclamo(self):
        import inspect
        self.assertIn("inmediato", inspect.signature(worker.reclamar).parameters,
                      "el arranque debe recuperar pendientes antes de nuevos")
        for numero in (1, 2, 3):
            self.agregar(numero, identificador=f"10{numero}0-0", identidad=str(numero))
        self.r.xreadgroup(self.grupo, "muerto", {self.cola: ">"}, count=2)
        procesar = AsyncMock()
        with self.parches_worker(), patch.object(main, "procesar_evento", procesar):
            self.assertEqual(await worker.reclamar(self.r, inmediato=True), 1)
            self.assertEqual(await worker.reclamar(self.r, inmediato=True), 1)
            self.assertEqual(await worker.reclamar(self.r, inmediato=True), 0)
        self.assertEqual([c.args[0].text for c in procesar.await_args_list], ["fragmento 1", "fragmento 2"])
        self.assertEqual(self.primero()[0], "1030-0")

    async def test_ventana_maxima_cierra_aunque_sigan_llegando_textos(self):
        self.ajustes.update(segundos_silencio=.12, segundos_maximos=.3)
        self.agregar(0)
        async def llegar():
            for numero in range(1, 11):
                await asyncio.sleep(.05)
                self.agregar(numero)
        tarea = asyncio.create_task(llegar())
        inicio = asyncio.get_running_loop().time()
        lote = await self.agrupador().preparar(*self.primero())
        duracion = asyncio.get_running_loop().time() - inicio
        await tarea
        self.assertGreaterEqual(duracion, .26)
        self.assertLess(duracion, .45)
        self.assertGreaterEqual(len(lote["miembros"]), 3)
        self.assertLess(len(lote["miembros"]), 11)
        ultimo = int(lote["miembros"][-1]["id"].split("-")[0])
        primero = int(lote["miembros"][0]["id"].split("-")[0])
        self.assertLessEqual(ultimo - primero, 300)

    def parches_worker(self):
        from contextlib import ExitStack
        parches = ExitStack()
        for clave, valor in (("COLA", self.cola), ("GRUPO", self.grupo),
                             ("FALLIDOS", self.cola + ":fallidos"), ("CONSUMIDOR", "prueba"),
                             ("AGRUPACION", self.ajustes), ("RECLAMO_MS", 999999)):
            parches.enter_context(patch.object(worker, clave, valor, create=True))
        return parches

    async def test_agotamiento_guarda_lote_entero_antes_de_ack(self):
        self.agregar(1, identificador="1000-0")
        self.agregar(2, identificador="1020-0")
        procesar = AsyncMock(side_effect=RuntimeError("fallo permanente simulado"))
        aviso = AsyncMock(return_value=True)
        with self.parches_worker(), patch.object(main, "procesar_evento", procesar), \
                patch.object(worker, "enviar_telegram", aviso):
            await worker.atender(self.r, *self.primero())
            for _ in range(worker.MAX_INTENTOS - 1):
                await worker.reclamar(self.r)
        fallidos = self.r.xrange(self.cola + ":fallidos")
        self.assertEqual(len(fallidos), 1)
        lote = json.loads(fallidos[0][1]["lote"])
        self.assertEqual(len(lote["miembros"]), 2)
        self.assertEqual(lote["intentos"], worker.MAX_INTENTOS)
        self.assertEqual(self.r.xpending(self.cola, self.grupo)["pending"], 0)
        self.assertIsNone(self.agrupador().recuperar())
        aviso.assert_awaited_once()

    async def test_reintento_conserva_composicion_e_identidad_tras_entrada_nueva(self):
        self.agregar(1, identificador="1000-0")
        self.agregar(2, identificador="1020-0")
        primero = self.primero()
        intentados = []
        async def procesar(evento):
            intentados.append(asdict(evento))
            if len(intentados) == 1:
                self.agregar(3, identificador="1040-0")
                raise RuntimeError("fallo de envío simulado")
        with self.parches_worker(), patch.object(main, "procesar_evento", procesar):
            try:
                await worker.atender(self.r, *primero)
            except RuntimeError:
                pass
            lote = self.agrupador().recuperar()
            self.assertEqual(lote["intentos"], 1)
            self.assertEqual(self.r.xpending(self.cola, self.grupo)["pending"], 2)
            await worker.reclamar(self.r)
        self.assertEqual(len(intentados), 2)
        self.assertEqual(intentados[0], intentados[1])
        self.assertEqual(intentados[0]["text"], "fragmento 1\n\nfragmento 2")
        self.assertTrue(intentados[0]["event_id"].startswith("lote:"))
        self.assertEqual(self.primero()[0], "1040-0")

    async def test_worker_procesa_una_vez_y_confirma_todos_al_final(self):
        self.agregar(1, identificador="1000-0")
        self.agregar(2, identificador="1020-0")
        primero = self.primero()
        procesar = AsyncMock()
        with self.parches_worker(), patch.object(main, "procesar_evento", procesar):
            await worker.atender(self.r, *primero)
        self.assertEqual(procesar.await_args.args[0].text, "fragmento 1\n\nfragmento 2")
        self.assertEqual(procesar.await_count, 1)
        self.assertEqual(self.r.xpending(self.cola, self.grupo)["pending"], 0)
        self.assertIsNone(self.agrupador().recuperar())

    async def test_recupera_varios_pendientes_sin_consumir_otro_contacto(self):
        uno = self.agregar(1, identificador="1000-0")
        dos = self.agregar(2, identificador="1020-0")
        otro = self.agregar(3, identificador="1040-0", identidad="otro", conversation_id="otra")
        self.r.xreadgroup(self.grupo, "muerto", {self.cola: ">"}, count=2)
        lote = await self.agrupador("nuevo").preparar(*uno)
        self.assertEqual(len(lote["miembros"]), 2)
        pendiente_otro = self.r.xpending_range(self.cola, self.grupo, otro[0], otro[0], 1)
        self.assertEqual(pendiente_otro, [], "otro contacto no debe quedar reservado")
        self.assertEqual(self.r.xinfo_groups(self.cola)[0]["last-delivered-id"], dos[0])

    async def test_silencio_reiniciable_recibe_fragmento_nuevo(self):
        self.ajustes.update(segundos_silencio=.15, segundos_maximos=.5)
        self.agregar(1)
        inicio = asyncio.get_running_loop().time()
        async def llegar():
            await asyncio.sleep(.08)
            self.agregar(2)
        llegada = asyncio.create_task(llegar())
        lote = await self.agrupador().preparar(*self.primero())
        await llegada
        self.assertEqual(len(lote["miembros"]), 2)
        self.assertGreaterEqual(asyncio.get_running_loop().time() - inicio, .21)

    async def test_une_todos_los_textos_en_orden_sin_ack_temprano(self):
        uno = self.agregar(1, "Buenas tardes", identificador="1000-0")
        dos = self.agregar(2, "Necesito una central", identificador="1020-0")
        agrupador = self.agrupador()
        lote = await agrupador.preparar(*self.primero())
        self.assertEqual(lote["evento"]["text"], "Buenas tardes\n\nNecesito una central")
        self.assertEqual([m["id"] for m in lote["miembros"]], [uno[0], dos[0]])
        self.assertEqual(self.r.xpending(self.cola, self.grupo)["pending"], 2)
        self.assertEqual(json.loads(self.r.get(agrupador.clave)), lote)

    async def test_ejemplo_acordado_con_pausa_real_de_dos_segundos(self):
        import config
        self.ajustes = config.cargar_agrupacion()
        self.ajustes["habilitado"] = True
        textos = ["Buenas tardes.", "Busco una central telefónica.",
                  "Para una oficina de 15 personas.", "Ya tenemos teléfonos IP."]
        self.agregar(0, textos[0])
        ultimo = [asyncio.get_running_loop().time()]
        async def escribir():
            for numero, texto in enumerate(textos[1:], 1):
                await asyncio.sleep(.1)
                self.agregar(numero, texto)
                ultimo[0] = asyncio.get_running_loop().time()
        llegada = asyncio.create_task(escribir())
        procesar = AsyncMock()
        with self.parches_worker(), patch.object(main, "procesar_evento", procesar):
            await worker.atender(self.r, *self.primero())
        await llegada
        self.assertEqual(procesar.await_count, 1)
        self.assertEqual(procesar.await_args.args[0].text, "\n\n".join(textos))
        self.assertGreaterEqual(asyncio.get_running_loop().time() - ultimo[0], 1.9)
        self.assertEqual(self.r.xpending(self.cola, self.grupo)["pending"], 0)

    async def test_pendiente_heredado_sin_manifiesto_conserva_identidad(self):
        self.agregar(1, identificador="1000-0")
        self.agregar(2, identificador="1020-0")
        self.primero()  # el worker antiguo pudo haber ejecutado este evento
        procesar = AsyncMock()
        with self.parches_worker(), patch.object(main, "procesar_evento", procesar):
            await worker.reclamar(self.r, inmediato=True)
        self.assertEqual(procesar.await_args.args[0].event_id, "evt-1")
        self.assertEqual(procesar.await_args.args[0].text, "fragmento 1")
        self.assertEqual(self.primero()[0], "1020-0")

    async def test_union_no_fabrica_orden_de_humano(self):
        self.agregar(1, "chatear con", identificador="1000-0")
        self.agregar(2, "humano", identificador="1020-0")
        lote = await self.agrupador().preparar(*self.primero())
        self.assertIsNone(main._clasificar_comando_handoff(lote["evento"]["text"]))
        self.assertEqual(lote["evento"]["text"], "chatear con")
        self.assertEqual(self.primero()[0], "1020-0")

    async def test_union_no_fabrica_retorno_a_osai(self):
        self.agregar(1, "volver a hablar con", identificador="1000-0")
        self.agregar(2, "OSai", identificador="1020-0")
        lote = await self.agrupador().preparar(*self.primero())
        self.assertIsNone(main._clasificar_comando_handoff(lote["evento"]["text"]))
        self.assertEqual(len(lote["miembros"]), 1)
        self.assertEqual(self.primero()[0], "1020-0")

    async def test_tres_fragmentos_no_fabrican_control(self):
        self.agregar(1, "chatear", identificador="1000-0")
        self.agregar(2, "con", identificador="1010-0")
        self.agregar(3, "humano", identificador="1020-0")
        lote = await self.agrupador().preparar(*self.primero())
        self.assertIsNone(main._clasificar_comando_handoff(lote["evento"]["text"]))
        self.assertEqual(len(lote["miembros"]), 2)
        self.assertEqual(self.primero()[0], "1020-0")

    async def test_activacion_tras_envio_heredado_con_ack_fallido_no_cambia_claves_http(self):
        import httpx
        self.agregar(1, identificador="1000-0")
        self.agregar(2, identificador="1020-0")
        primero = self.primero()
        peticiones = []
        def responder(peticion):
            peticiones.append(peticion)
            if peticion.url.path.endswith("/runs"):
                return httpx.Response(200, json={"run_id": "run-heredado"})
            if "/runs/" in peticion.url.path:
                return httpx.Response(200, json={"status": "completed", "output": "Respuesta de prueba"})
            return httpx.Response(200)
        almacen = test_ingress.PruebasDeControlHandoff.RedisFalso()
        fabrica_real = httpx.AsyncClient
        def fabrica(**ajustes):
            return fabrica_real(transport=httpx.MockTransport(responder), **ajustes)
        self.ajustes["habilitado"] = False
        with self.parches_worker(), patch.object(main, "_redis", almacen), \
                patch.object(main.httpx, "AsyncClient", fabrica):
            with patch.object(self.r, "xack", side_effect=redis.ConnectionError("ACK fallido simulado")):
                with self.assertRaises(redis.ConnectionError):
                    await worker.atender(self.r, *primero)
            self.ajustes["habilitado"] = True
            await worker.reclamar(self.r, inmediato=True)
        encargos = [p for p in peticiones if p.url.path.endswith("/runs")]
        envios = [p for p in peticiones if p.url.path == "/v2/messages"]
        self.assertEqual([p.headers["Idempotency-Key"] for p in encargos], ["evt-1", "evt-1"])
        self.assertEqual([p.headers["Idempotency-Key"] for p in envios], ["reply:evt-1", "reply:evt-1"])
        self.assertEqual(encargos[0].content, encargos[1].content)
        self.assertEqual(envios[0].content, envios[1].content)
        self.assertEqual(self.primero()[0], "1020-0")

    async def test_webhooks_v2_sentat_respetan_los_intervalos_del_caso_real(self):
        from pathlib import Path
        fixture = json.loads((Path(__file__).parent / "fixtures" /
                              "zernio-v2-textos-sentat.json").read_text())
        self.ajustes.update(segundos_silencio=2, segundos_maximos=10)
        for entrada in fixture["entradas"]:
            payload = entrada["webhook"]
            evento = main._normalize(payload, {"webhook-id": payload["id"]})
            self.r.xadd(self.cola, {"evento": json.dumps(asdict(evento))}, id=entrada["redis_id"])
        procesar = AsyncMock()
        with self.parches_worker(), patch.object(main, "procesar_evento", procesar):
            await worker.atender(self.r, *self.primero())
            # Los dos primeros deben compartir turno; el tercero supera la pausa.
            self.assertEqual(procesar.await_count, 1)
            textos = [e["webhook"]["data"]["object"]["message"] for e in fixture["entradas"]]
            self.assertEqual(procesar.await_args.args[0].text, "\n\n".join(textos[:2]))
            self.assertTrue(procesar.await_args.args[0].event_id.startswith("lote:"))
            await worker.atender(self.r, *self.primero())
        self.assertEqual(procesar.await_count, 2)
        self.assertEqual(procesar.await_args.args[0].text, textos[2])
        self.assertEqual(procesar.await_args.args[0].event_id, fixture["entradas"][2]["webhook"]["id"])
        self.assertEqual(self.r.xpending(self.cola, self.grupo)["pending"], 0)
        self.assertIsNone(self.agrupador().recuperar())
