"""
═══════════════════════════════════════════════════════════════════════════════
 OSai — WORKER: el que hace el trabajo de verdad
═══════════════════════════════════════════════════════════════════════════════

QUÉ ES ESTE ARCHIVO, EN UNA FRASE
  Es el programa que va sacando mensajes de la cola, le pide al agente de IA que
  piense la respuesta, y la manda al cliente.

  El "portero" (`main.py`) solo apunta los mensajes en la cola y contesta "recibido".
  Este es el que los trabaja, uno a uno, sin prisa.

───────────────────────────────────────────────────────────────────────────────
 POR QUÉ EXISTE ESTE PROGRAMA (y no se contesta en el portero)
───────────────────────────────────────────────────────────────────────────────

  Antes, el portero contestaba al cliente él mismo, usando una función de FastAPI
  llamada `BackgroundTasks`. El problema: eso vive DENTRO del mismo programa. Si el
  programa se reiniciaba entre el "recibido" y la respuesta, el mensaje del cliente
  se perdía y no quedaba ni rastro de que había existido.

  Con una cola, el mensaje queda apuntado en un sitio que sobrevive a los reinicios.
  Si este programa se cae a mitad de un turno, el mensaje sigue en la cola y lo
  retoma cuando vuelva. Es la diferencia entre "se perdió" y "se retrasó".

───────────────────────────────────────────────────────────────────────────────
 CÓMO SE USA
───────────────────────────────────────────────────────────────────────────────

  python worker.py            → arranca el bucle normal (esto es lo que corre en el servidor)
  python worker.py --health   → comprobación rápida para saber si hay un worker vivo

───────────────────────────────────────────────────────────────────────────────
 LAS CUATRO GARANTÍAS (por si algún día hay que defender este diseño)
───────────────────────────────────────────────────────────────────────────────

  1. NADA SE PIERDE (entrega "al menos una vez")
     Un trabajo no se borra de la cola hasta que termina bien. Si este programa muere
     a mitad, el trabajo queda marcado como "pendiente" y otro worker (o este mismo al
     volver) lo retoma. Ver la función `reclamar()`.

  2. UN REINTENTO NO MOLESTA AL CLIENTE (idempotencia)
     Si un turno se reintenta, el agente recibe la misma clave de idempotencia y no
     vuelve a gastar modelo; y el envío al cliente lleva la misma clave, así que Zernio
     no manda el texto dos veces. Reintentar es seguro.

  3. NO HAY BUCLES INFINITOS
     Cada trabajo lleva la cuenta de cuántos intentos lleva. Tras tres fallos, se
     aparta a una "cola de fallidos" y se avisa a una persona por Telegram. Sin esto,
     un mensaje que siempre falla se reintentaría para siempre, gastando modelo.

  4. SI ALGO SE ATASCA, TE ENTERAS
     El aviso de Telegram incluye el mensaje del cliente, el motivo del fallo y
     cuántos trabajos hay atascados. Un fallo silencioso es el peor fallo posible.
"""

from __future__ import annotations

import asyncio    # para esperar sin bloquear y para gestionar el apagado ordenado
import json       # para leer el evento que viene guardado como texto
import logging    # el registro de actividad
import os         # para leer la configuración
import signal     # para enterarnos de que nos van a apagar (Ctrl+C o docker stop)
import socket     # para saber en qué máquina corremos
import sys        # para leer los argumentos de la línea de comandos
import time       # para medir cuánto tarda cada turno

import redis as redis_lib   # la base de datos en memoria donde vive la cola
import httpx                 # long polling y respuestas del bot privado

# `main` es el archivo del portero. Lo usamos como "caja de herramientas": de ahí
# sacamos la dirección del agente, las claves, la función de envío a Zernio y el
# envío de avisos por Telegram, para no tener dos copias de lo mismo.
import main as ingreso
from logutil import configurar, turno
from main import Evento, enviar_telegram
from config import cargar_agrupacion
from agrupacion import Agrupador

configurar()
log = logging.getLogger("osai.worker")


# ═══════════════════════════════════════════════════════════════════════════════
#  CONFIGURACIÓN
# ═══════════════════════════════════════════════════════════════════════════════

AGRUPACION = cargar_agrupacion()

COLA = ingreso.COLA                                          # la cola que leemos (misma que escribe el portero)
FALLIDOS = os.getenv("COLA_FALLIDOS", COLA + ":fallidos")    # dónde apartamos lo que no se pudo
GRUPO = os.getenv("COLA_GRUPO", "osai-workers")              # el nombre del "equipo" de lectores
# Cómo nos identificamos ante Redis. Si hay varios workers a la vez, cada uno necesita
# un nombre distinto para saber quién tiene qué trabajo.
CONSUMIDOR = os.getenv("COLA_CONSUMIDOR") or f"{socket.gethostname()}-{os.getpid()}"

MAX_INTENTOS = int(os.getenv("COLA_MAX_INTENTOS", "3"))
FALLIDOS_MAXLEN = int(os.getenv("COLA_FALLIDOS_MAXLEN", "2000"))   # tope de la cola de fallidos
BLOQUEO_MS = int(os.getenv("COLA_BLOQUEO_MS", "5000"))             # cuánto esperamos por un mensaje nuevo
LATIDO_TTL = int(os.getenv("COLA_LATIDO_TTL", "45"))               # validez del "sigo vivo"

# ¿Cuándo damos por muerto a un worker y nos quedamos con sus trabajos?
# Se calcula SIEMPRE por encima de lo que puede tardar un turno completo. Si fuera más
# corto, le quitaríamos el trabajo a un worker que solo iba lento, y acabaríamos
# haciendo el turno dos veces (y pagando el modelo dos veces).
RECLAMO_MS = int(os.getenv("COLA_RECLAMO_MS", str((ingreso.RUN_TIMEOUT + 120) * 1000)))

REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
# La "pulsera de latido": una nota que renovamos cada vuelta del bucle. Si alguien ve
# esta nota, es que hay un worker vivo. La usamos en el healthcheck.
CLAVE_LATIDO = f"osai:worker:{CONSUMIDOR}"

# La recepción de comandos usa un bot propio, separado del que usa Hermes Gateway.
# Enviar alertas con TELEGRAM_BOT_TOKEN puede compartir bot; el long polling no.
TELEGRAM_CONTROL_TOKEN = os.getenv("TELEGRAM_CONTROL_BOT_TOKEN", "").strip()
TELEGRAM_OFFSET_KEY = "osai:telegram-control:update-offset"
TELEGRAM_POLL_SECONDS = 20
TELEGRAM_CONTROL_API = f"https://api.telegram.org/bot{TELEGRAM_CONTROL_TOKEN}"


def _usuarios_telegram_permitidos() -> set[str]:
    """Lee IDs numéricos autorizados; no se confía en nombres de usuario modificables."""
    return {parte.strip() for parte in os.getenv("TELEGRAM_ALLOWED_USERS", "").split(",")
            if parte.strip().isdigit()}


def _trocear_mensajes(texto: str, maximo: int = 3500) -> list[str]:
    """Divide listas largas sin cortar una línea salvo que esta sea enorme."""
    resultado: list[str] = []
    actual = ""
    for linea in texto.splitlines() or [texto]:
        if actual and len(actual) + len(linea) + 1 > maximo:
            resultado.append(actual)
            actual = ""
        while len(linea) > maximo:
            if actual:
                resultado.append(actual)
                actual = ""
            resultado.append(linea[:maximo])
            linea = linea[maximo:]
        actual = f"{actual}\n{linea}" if actual else linea
    if actual:
        resultado.append(actual)
    return resultado or ["—"]


def _formatear_lista_handoffs(filas: list[dict]) -> list[str]:
    if not filas:
        return ["No hay conversaciones activas en handoff."]
    lineas = [f"Handoffs activos: {len(filas)}. Para devolver uno a OSai, copia /osai <número>.\n"]
    for fila in filas:
        segundos = int(fila["segundos_restantes"])
        minutos = (segundos + 59) // 60
        telefono = str(fila["telefono"])
        digitos = "".join(c for c in telefono if c.isdigit())
        if not digitos:
            digitos = "".join(c for c in str(fila["session_key"]) if c.isdigit())
        lineas.append(
            f"• {fila['nombre']} — {telefono}\n"
            f"  Vence en ~{minutos} min. Selección exacta: /osai {digitos}\n"
        )
    return _trocear_mensajes("\n".join(lineas))


async def _telegram_enviar(cliente: httpx.AsyncClient, chat_id: int | str, texto: str) -> None:
    respuesta = await cliente.post(
        TELEGRAM_CONTROL_API + "/sendMessage",
        json={"chat_id": chat_id, "text": texto},
    )
    respuesta.raise_for_status()
    datos = respuesta.json()
    if not datos.get("ok"):
        raise RuntimeError("Telegram no aceptó el mensaje")


async def _procesar_actualizacion_telegram(update: dict, r: redis_lib.Redis,
                                            cliente: httpx.AsyncClient) -> None:
    """Solo atiende comandos de usuarios permitidos en conversaciones privadas."""
    mensaje = update.get("message") or {}
    remitente = mensaje.get("from") or {}
    chat = mensaje.get("chat") or {}
    if chat.get("type") != "private":
        return
    if str(remitente.get("id", "")) not in _usuarios_telegram_permitidos():
        return
    comando = ingreso._parsear_comando_telegram(mensaje.get("text"))
    if comando is None:
        return
    accion, numero = comando
    if accion == "lista":
        respuestas = _formatear_lista_handoffs(ingreso._listar_handoffs())
    elif accion == "retomar" and numero:
        filas = ingreso._listar_handoffs()
        coinciden = {
            fila["session_key"]: fila for fila in filas
            if "".join(c for c in str(fila["telefono"]) if c.isdigit()) == numero
            or "".join(c for c in str(fila["session_key"]) if c.isdigit()) == numero
        }
        if not coinciden:
            respuestas = ["No encuentro un handoff activo con ese número. Usa /osai lista para ver los disponibles."]
        elif len(coinciden) > 1:
            respuestas = ["El número coincide con más de una conversación. No cambié ninguna; revisa /osai lista."]
        else:
            fila = next(iter(coinciden.values()))
            if ingreso._liberar_dueno_humano(fila["session_key"]):
                respuestas = [f"✅ Conversación devuelta a OSai: {fila['nombre']} — {fila['telefono']}. Los próximos mensajes los atenderá la IA."]
            else:
                respuestas = ["Ese handoff ya venció o fue devuelto. Actualiza la lista con /osai lista."]
    else:
        respuestas = ["Uso: /osai lista para ver handoffs, o /osai <número> para devolver uno a OSai."]

    chat_id = chat.get("id")
    if chat_id is None:
        return
    for texto in respuestas:
        await _telegram_enviar(cliente, chat_id, texto)


async def _sondear_telegram_control(r: redis_lib.Redis, parar: asyncio.Event) -> None:
    """Long polling del bot dedicado a comandos; no bloquea la cola."""
    if not TELEGRAM_CONTROL_TOKEN or not _usuarios_telegram_permitidos():
        log.info("control Telegram inactivo: falta token del bot de control o usuarios autorizados")
        return
    if TELEGRAM_CONTROL_TOKEN == ingreso.TELEGRAM_TOKEN:
        log.error("control Telegram desactivado: usa un token distinto del bot de avisos/Hermes")
        return

    clave_offset = TELEGRAM_OFFSET_KEY
    async with httpx.AsyncClient(timeout=httpx.Timeout(35.0)) as cliente:
        while not parar.is_set():
            try:
                guardado = r.get(clave_offset)
                if guardado is None:
                    # El primer arranque descarta órdenes históricas pendientes; el control
                    # comienza limpio y el usuario puede volver a enviar un comando actual.
                    respuesta = await cliente.get(
                        TELEGRAM_CONTROL_API + "/getUpdates",
                        params={"offset": -1, "limit": 1, "timeout": 0,
                                "allowed_updates": json.dumps(["message"])},
                    )
                    respuesta.raise_for_status()
                    datos = respuesta.json()
                    if not datos.get("ok"):
                        raise RuntimeError("Telegram rechazó getUpdates")
                    pendientes = datos.get("result") or []
                    offset = max((int(u["update_id"]) for u in pendientes), default=-1) + 1
                    r.set(clave_offset, str(offset))
                else:
                    offset = int(guardado)

                respuesta = await cliente.get(
                    TELEGRAM_CONTROL_API + "/getUpdates",
                    params={"offset": offset, "timeout": TELEGRAM_POLL_SECONDS,
                            "allowed_updates": json.dumps(["message"])},
                )
                respuesta.raise_for_status()
                datos = respuesta.json()
                if not datos.get("ok"):
                    raise RuntimeError("Telegram rechazó getUpdates")
                for update in datos.get("result") or []:
                    await _procesar_actualizacion_telegram(update, r, cliente)
                    offset = int(update["update_id"]) + 1
                    r.set(clave_offset, str(offset))
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # no mostrar excepción: puede incluir URL con token
                log.warning("sondeo de Telegram falló (%s); se reintentará", type(exc).__name__)
                await asyncio.sleep(3)


# ═══════════════════════════════════════════════════════════════════════════════
#  CONEXIÓN CON REDIS
# ═══════════════════════════════════════════════════════════════════════════════


def conectar(intentos: int = 30) -> redis_lib.Redis:
    """Abre la conexión con Redis, insistiendo si hace falta.

    Este programa NO SIRVE sin cola: es su única razón de existir. Así que si Redis
    no responde, insistimos durante 90 segundos (30 intentos cada 3 s) y luego nos
    rendimos dando un error claro. Rendirse es lo correcto: Docker reiniciará el
    contenedor y volverá a intentarlo, con su propio límite.
    """
    for i in range(1, intentos + 1):
        try:
            r = redis_lib.from_url(REDIS_URL, decode_responses=True)
            r.ping()   # "¿estás ahí?" — confirma que responde de verdad, no solo que se abrió
            log.info("conectado a Redis (%s)", REDIS_URL)
            return r
        except Exception as exc:  # noqa: BLE001
            log.warning("Redis no responde (%s): reintento %d/%d en 3 s", exc, i, intentos)
            time.sleep(3)
    raise SystemExit("no se pudo conectar a Redis: el worker no puede funcionar sin cola")


def asegurar_grupo(r: redis_lib.Redis) -> None:
    """Crea el "equipo de lectura" de la cola, si no existía.

    Redis Streams usa el concepto de GRUPO DE CONSUMO: varios programas pueden leer la
    misma cola sin repetirse el trabajo entre ellos. Como aquí solo hay uno, el grupo
    es casi un formalismo, pero es lo que permite saber qué está "pendiente" y
    reclamarlo si alguien muere.

    `id="0"` significa "empieza a leer desde el principio de la cola". Eso es
    importante: si el worker estuvo caído mientras llegaban mensajes, con "0" los ve
    todos. (Con "$" empezaría a leer solo los nuevos y los anteriores se quedarían
    ahí para siempre.)

    Si el grupo ya existía, Redis devuelve un error que contiene "BUSYGROUP". Eso no
    es un problema: significa que ya está hecho.
    """
    try:
        r.xgroup_create(COLA, GRUPO, id="0", mkstream=True)
        log.info("grupo %s creado en %s", GRUPO, COLA)
    except redis_lib.ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise   # cualquier otro error sí es un problema
        log.info("grupo %s ya existía en %s", GRUPO, COLA)


# ═══════════════════════════════════════════════════════════════════════════════
#  ATENDER UN TRABAJO
# ═══════════════════════════════════════════════════════════════════════════════


async def _a_fallidos(r: redis_lib.Redis, msg_id: str, campos: dict, motivo: str) -> None:
    """Aparta un trabajo que no se pudo hacer Y avisa a una persona por Telegram.

    Sin este aviso, un turno que agota los intentos desaparecería en silencio: el
    cliente se quedaría sin respuesta y nadie se enteraría. Es el mismo hueco que ya
    cubría el aviso de derivación, pero para fallos técnicos.

    Aquí NO se aplica anti-repetición a propósito: cada fallo es distinto y conviene
    enterarse de todos.
    """
    # Paso 1: guardar el trabajo en la cola de fallidos, con el motivo del fallo.
    # Se envuelve en try/except porque, si esto fallara, el aviso de Telegram (que es
    # lo más importante) debe intentarse igual.
    try:
        r.xadd(FALLIDOS,
               {**campos,                              # conservamos los datos originales
                "origen": msg_id,                      # de qué mensaje venía
                "motivo": motivo[:400],                # por qué falló (recortado)
                "cuando": str(int(time.time()))},      # cuándo fue
               maxlen=FALLIDOS_MAXLEN, approximate=True)
        log.error("trabajo %s movido a %s: %s", msg_id, FALLIDOS, motivo)
    except Exception as exc:  # noqa: BLE001
        log.error("no se pudo mover %s a fallidos: %s", msg_id, exc)

    await _avisar_fallidos(r, msg_id, campos, motivo)


async def _avisar_fallidos(r: redis_lib.Redis, msg_id: str, campos: dict, motivo: str) -> None:
    """Aviso común; el llamante ya dejó el trabajo duradero en fallidos."""
    # Paso 2: sacar los datos legibles para el aviso. Si el evento estuviera corrupto,
    # avisamos igual con lo poco que tengamos: quedarse callado sería peor.
    try:
        evt = Evento(**json.loads(campos.get("evento") or "{}"))
        titulo, texto = evt.titulo, evt.text
    except Exception:  # noqa: BLE001
        titulo, texto = "(ilegible)", (campos.get("evento") or "")[:300]

    # Cuántos trabajos hay atascados en total. Sirve para saber si es un caso aislado
    # o si algo se ha roto de verdad.
    try:
        en_cola = r.xlen(FALLIDOS)
    except Exception:  # noqa: BLE001
        en_cola = "?"

    await enviar_telegram(
        "⚠️ OSai no pudo responder\n\n"
        f"Cliente: {titulo}\n"
        f"Motivo: {motivo[:300]}\n\n"
        f"Mensaje del cliente:\n{texto or '—'}\n\n"
        f"Se agotaron los {MAX_INTENTOS} intentos. El trabajo quedó en «{FALLIDOS}» "
        f"({en_cola} en la cola).\nId: {msg_id}"
    )


async def atender(r: redis_lib.Redis, msg_id: str, campos: dict) -> None:
    """Agrupa solo textos habilitados; las órdenes y entradas antiguas conservan su camino."""
    try:
        evento = Evento(**json.loads(campos.get("evento") or "{}"))
    except (ValueError, TypeError):
        evento = None
    if (AGRUPACION["habilitado"] and evento and not int(campos.get("intentos") or 0)
            and Agrupador.compatible(evento, evento)):
        agrupador = Agrupador(r, COLA, GRUPO, CONSUMIDOR, AGRUPACION)
        await _atender_lote(r, agrupador, msg_id, campos)
        return
    await _atender_individual(r, msg_id, campos)


async def _atender_lote(r: redis_lib.Redis, agrupador: Agrupador,
                        msg_id: str, campos: dict) -> None:
    """Un reintento conserva originales e identidad; nunca se vuelve a abrir el lote."""
    lote = await agrupador.preparar(msg_id, campos)
    evento = Evento(**lote["evento"])
    with turno(evento.event_id):
        log.info("lote preparado | entradas=%s | eventos=%s",
                 ",".join(m["id"] for m in lote["miembros"]),
                 ",".join(json.loads(m["campos"]["evento"])["event_id"] for m in lote["miembros"]))
        if lote["estado"] != "fallido":
            try:
                await ingreso.procesar_evento(evento)
            except Exception as exc:
                lote["intentos"] += 1
                lote["motivo"] = f"{type(exc).__name__}: {exc}"[:400]
                if lote["intentos"] >= MAX_INTENTOS:
                    lote["estado"] = "fallido"
                agrupador.guardar(lote)
                log.exception("lote falló (%d/%d)", lote["intentos"], MAX_INTENTOS)
                if lote["estado"] != "fallido":
                    return
        if lote["estado"] == "fallido":
            # Si falla guardar en fallidos NO hay ACK; el manifiesto se recupera
            # como terminal sin volver a gastar modelo ni recomponer sus miembros.
            agrupador.confirmar(lote, FALLIDOS, FALLIDOS_MAXLEN)
            await _avisar_fallidos(r, msg_id,
                                  {"evento": json.dumps(lote["evento"], ensure_ascii=False)},
                                  lote["motivo"])
        else:
            agrupador.confirmar(lote)


async def _atender_individual(r: redis_lib.Redis, msg_id: str, campos: dict) -> None:
    """Hace un trabajo de principio a fin, y decide qué hacer si falla.

    `msg_id` es la etiqueta que Redis le puso al mensaje dentro de la cola.
    `campos` son los datos (aquí, un único campo `evento` con el mensaje en texto).

    El flujo es siempre el mismo:
        1. Desempaquetar el evento.
        2. Intentar el turno completo.
        3. Si sale bien → confirmar (XACK) y a otra cosa.
        4. Si falla → confirmar y volver a apuntar el trabajo, con el contador subido.
           Al llegar a MAX_INTENTOS, a la cola de fallidos y aviso por Telegram.

    ¿Por qué confirmamos (XACK) también cuando falla, en vez de dejarlo pendiente?
    Porque así el CONTADOR manda. Si lo dejáramos pendiente, el reclamo automático lo
    traería otra vez sin llevar la cuenta, y un mensaje que siempre falla se
    reintentaría eternamente gastando modelo en cada vuelta.
    """
    crudo = campos.get("evento") or "{}"

    # ── Caso raro: el evento está corrupto ───────────────────────────────────
    # Puede pasar si algo escribió mal en la cola. No tiene sentido reintentarlo
    # (volvería a fallar igual), así que va directo a la cola de fallidos.
    try:
        evt = Evento(**json.loads(crudo))
    except Exception as exc:  # noqa: BLE001
        with turno(msg_id):   # sin evento, usamos la etiqueta de la cola como identificador
            await _a_fallidos(r, msg_id, campos, f"evento ilegible: {exc}")
        r.xack(COLA, GRUPO, msg_id)
        return

    # A partir de aquí ya sabemos de qué mensaje se trata: etiquetamos el registro con
    # su identificador, para poder seguirlo luego con un simple `grep`.
    with turno(evt.event_id):
        intentos = int(campos.get("intentos") or 0)
        t0 = time.monotonic()   # para medir cuánto tarda el turno

        try:
            await ingreso.procesar_evento(evt)

        except Exception as exc:  # noqa: BLE001
            intentos += 1
            log.exception("trabajo falló (intento %d/%d)", intentos, MAX_INTENTOS)

            r.xack(COLA, GRUPO, msg_id)   # confirmamos: el contador manda (ver arriba)

            if intentos >= MAX_INTENTOS:
                # Se acabaron las oportunidades. A apartarlo y avisar.
                await _a_fallidos(r, msg_id, campos, f"{type(exc).__name__}: {exc}")
            else:
                # Todavía quedan intentos: lo volvemos a apuntar, con el contador subido.
                r.xadd(COLA, {**campos, "intentos": intentos},
                       maxlen=ingreso.COLA_MAXLEN, approximate=True)
            return

        # Salió bien: confirmar para que no se repita.
        r.xack(COLA, GRUPO, msg_id)
        log.info("turno hecho en %.1fs | %s", time.monotonic() - t0, evt.titulo)


async def reclamar(r: redis_lib.Redis, *, inmediato: bool = False) -> int:
    """Retoma primero el manifiesto y luego UN pendiente por vuelta.

    Al arrancar se usa `inmediato=True`: solo existe un worker y no hay otro turno
    legítimo cuyo trabajo podamos robar. Se vacían los pendientes antes de leer
    nuevos, para no alterar su orden. Después se respeta RECLAMO_MS como antes.

    Sin manifiesto los pendientes se atienden individualmente: aunque no tengan
    contador de intentos, otro proceso pudo haber creado su run o enviado texto.
    Así preservan su event_id e idempotencia incluso al activar P1. Un manifiesto
    existente, en cambio, siempre conserva y retoma su composición ya guardada.
    """
    # El manifiesto manda incluso si se apagó la opción en YAML tras la caída.
    # Solo se permite UN worker: al arrancar no hay otro turno legítimo en curso.
    agrupador = Agrupador(r, COLA, GRUPO, CONSUMIDOR, AGRUPACION)
    lote = agrupador.recuperar()
    if lote:
        primero = lote["miembros"][0]
        await _atender_lote(r, agrupador, primero["id"], primero["campos"])
        return 1
    try:
        # `asyncio.to_thread` ejecuta esto en un hilo aparte. Es necesario porque el
        # cliente de Redis es "bloqueante": si lo llamáramos directamente, congelaría
        # el programa entero mientras responde.
        _cursor, mensajes, _borrados = await asyncio.to_thread(
            r.xautoclaim, COLA, GRUPO, CONSUMIDOR, 0 if inmediato else RECLAMO_MS, start_id="0-0", count=1
        )
    except Exception as exc:  # noqa: BLE001
        log.warning("no se pudo reclamar pendientes: %s", exc)
        return 0

    n = 0
    for msg_id, campos in mensajes or []:
        # Redis a veces devuelve entradas vacías (mensajes que ya no existen). Se saltan.
        if not campos:
            continue
        log.warning("trabajo %s recuperado (%s)", msg_id,
                    "arranque single-worker" if inmediato else f"pendiente más de {RECLAMO_MS // 1000} s")
        # Sin manifiesto no sabemos si un proceso anterior ya creó el run o
        # envió la respuesta. Nunca cambiar su identidad al fabricar un lote.
        await _atender_individual(r, msg_id, campos)
        n += 1
    return n


# ═══════════════════════════════════════════════════════════════════════════════
#  EL BUCLE PRINCIPAL
# ═══════════════════════════════════════════════════════════════════════════════


async def bucle() -> None:
    """El corazón del programa: dar vueltas mirando si hay trabajo.

    Cada vuelta hace tres cosas:
        1. Renovar la pulsera de latido (para que se sepa que seguimos vivos).
        2. Mirar si hay trabajos abandonados que reclamar.
        3. Esperar hasta 5 segundos a que aparezca un mensaje nuevo.

    Se para sola cuando el sistema le pide que se apague (ver más abajo).
    """
    r = conectar()

    # El worker pasa a ser el dueño de la conexión de Redis que vive en `main.py`.
    # Es un poco feo, pero necesario: las funciones de dedupe y de avisos están en
    # `main.py` y tienen que escribir en Redis, no en la memoria de este proceso.
    ingreso._redis = r
    asegurar_grupo(r)

    # ── Apagado ordenado ────────────────────────────────────────────────────
    # Cuando Docker para el contenedor (o alguien pulsa Ctrl+C), el sistema operativo
    # envía una "señal". Si no la escucháramos, el programa moriría de golpe a mitad
    # de un turno. Con esto, terminamos la vuelta en curso y salimos limpiamente.
    #
    # OJO: si un turno tardara más de lo que Docker espera antes de matar el proceso,
    # lo mataría igualmente. Pero eso ya no es un problema: el trabajo quedaría
    # pendiente y `reclamar()` lo recuperaría. Ahí está el valor de la cola.
    parar = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, parar.set)
        except NotImplementedError:  # pragma: no cover — solo pasa en algunos Windows
            pass

    log.info("worker %s escuchando en %s (grupo %s)", CONSUMIDOR, COLA, GRUPO)
    control_telegram = asyncio.create_task(_sondear_telegram_control(r, parar))
    recuperando = True  # no hay otro worker permitido: primero vaciar sus pendientes

    while not parar.is_set():
        # 1) Decir que seguimos vivos. La nota caduca sola a los 45 s, así que si este
        #    programa muere, la nota desaparece y el healthcheck se da cuenta.
        r.set(CLAVE_LATIDO, str(int(time.time())), ex=LATIDO_TTL)

        # 2) ¿Hay trabajos abandonados de algún worker que murió?
        if await reclamar(r, inmediato=recuperando):
            # No intercalar entradas nuevas entre pendientes anteriores. Si hubo
            # fallo, el siguiente intento usa el mismo manifiesto y contador.
            await asyncio.sleep(.1)
            continue
        recuperando = False

        # 3) Esperar a que llegue uno nuevo. Pedimos de uno en uno para no acaparar.
        #    `">"` significa "los que no me hayan entregado nunca todavía".
        #
        #    El `try` cubre un caso que ya nos tumbó el worker una vez: si el flujo o
        #    el grupo desaparecen por debajo (un `FLUSHALL`, un `DEL` a mano, alguien
        #    limpiando), Redis responde NOGROUP y la excepción mataba el proceso. Un
        #    fallo recuperable no debe tumbar al único consumidor de la cola: se
        #    vuelve a crear el grupo y se sigue.
        try:
            respuesta = await asyncio.to_thread(
                r.xreadgroup, GRUPO, CONSUMIDOR, {COLA: ">"}, 1, BLOQUEO_MS
            )
        except redis_lib.ResponseError as exc:
            if "NOGROUP" not in str(exc):
                raise   # cualquier otro error de Redis sí es un problema de verdad
            log.warning("el grupo %s desapareció (¿se borró el flujo?): se vuelve a crear", GRUPO)
            asegurar_grupo(r)
            await asyncio.sleep(1)
            continue

        for _stream, mensajes in respuesta or []:
            for msg_id, campos in mensajes:
                await atender(r, msg_id, campos)

    control_telegram.cancel()
    await asyncio.gather(control_telegram, return_exceptions=True)
    log.info("worker %s detenido", CONSUMIDOR)


# ═══════════════════════════════════════════════════════════════════════════════
#  MODO HEALTHCHECK — "¿está vivo esto?"
# ═══════════════════════════════════════════════════════════════════════════════


def hay_worker_vivo(r: redis_lib.Redis) -> bool:
    """Devuelve True si algún worker ha dejado su pulsera de latido recientemente.

    Como la nota caduca sola, si nadie la renueva desaparece y esto devuelve False.
    """
    for clave in r.scan_iter("osai:worker:*", count=100):
        if r.exists(clave):
            return True
    return False


def main_health() -> int:
    """Devuelve 0 si hay worker vivo, 1 si no. Es lo que espera Docker.

    En el mundo de los contenedores, "0" significa "todo bien" y cualquier otro número
    significa "algo va mal". Docker ejecuta esto cada 30 segundos; si falla varias
    veces seguidas, marca el contenedor como enfermo.
    """
    try:
        r = redis_lib.from_url(REDIS_URL, decode_responses=True)
        return 0 if hay_worker_vivo(r) else 1
    except Exception:  # noqa: BLE001
        return 1   # si ni siquiera podemos conectar, claramente algo va mal


# ═══════════════════════════════════════════════════════════════════════════════
#  ARRANQUE
# ═══════════════════════════════════════════════════════════════════════════════

if __name__ == "__main__":
    # Este bloque solo se ejecuta si lanzas este archivo directamente
    # (`python worker.py`), no si otro programa lo importa.
    if "--health" in sys.argv:
        raise SystemExit(main_health())

    try:
        asyncio.run(bucle())
    except KeyboardInterrupt:
        # El usuario pulsó Ctrl+C. Lo normal: salimos sin aspavientos.
        pass
