"""
═══════════════════════════════════════════════════════════════════════════════
 OSai — INGRESS: el portero entre WhatsApp y el agente
═══════════════════════════════════════════════════════════════════════════════

QUÉ ES ESTE ARCHIVO, EN UNA FRASE
  Es el programa que recibe los mensajes que la gente le escribe a Open Support por
  WhatsApp y los mete en una cola para que el agente de IA los conteste.

  No piensa, no redacta y no decide nada: verifica que el mensaje venga de quien dice
  venir, comprueba que no sea repetido, lo anota en una cola y responde "recibido".
  El que piensa es otro programa (el agente), y el que ejecuta la cola es `worker.py`.

───────────────────────────────────────────────────────────────────────────────
 EL RECORRIDO DE UN MENSAJE, PASO A PASO
───────────────────────────────────────────────────────────────────────────────

  1. Un cliente escribe por WhatsApp.
  2. Zernio (el servicio que conecta con WhatsApp) avisa a este programa llamando a
     una dirección web: `POST /webhooks/zernio`. A eso se le llama "webhook".
  3. Llegamos aquí abajo, a la función `zernio_webhook()`. Hace seis comprobaciones:
        a. ¿La firma del mensaje es válida?      → si no, se responde 401 y se ignora
        b. ¿Se entiende el contenido?            → si no, se responde 400
        c. ¿Es un mensaje recibido?              → si es otro tipo de aviso, se ignora
        d. ¿Es repetido?                         → si ya lo vimos, se ignora
        e. ¿Lo atiende una persona (standby)?    → si sí, no nos metemos
        f. ¿Trae texto y va en la dirección buena? → si no, se ignora
  4. Si pasa todo, el mensaje se apunta en una COLA (una lista de trabajos pendientes
     guardada en Redis) y este programa responde "202: recibido".
  5. Otro programa, `worker.py`, va sacando mensajes de esa cola de uno en uno, llama
     al agente para que piense la respuesta, y la manda de vuelta al cliente por Zernio.

  ¿Por qué encolar en vez de contestar aquí mismo? Porque Zernio exige una respuesta
  en menos de 5 segundos, y el agente puede tardar completo. Además, si contestáramos
  aquí y el programa se reiniciara a mitad, el mensaje del cliente se perdería sin más.
  Con la cola, el mensaje está a salvo en disco hasta que alguien lo termina.

───────────────────────────────────────────────────────────────────────────────
 GLOSARIO — las palabras raras que vas a encontrar
───────────────────────────────────────────────────────────────────────────────

  WEBHOOK   Una llamada que hace un servicio externo a una dirección tuya para
            avisarte de algo. Aquí: Zernio nos avisa de que llegó un mensaje.

  FIRMA     Un sello matemático (HMAC-SHA256) que Zernio calcula con un secreto
            compartido. Solo quien conoce el secreto puede generarlo. Sirve para
            descartar mensajes falsos: cualquiera puede llamar a nuestra dirección,
            pero sin el secreto no puede fabricar un sello válido.

  DEDUPE    "Deduplicación": evitar procesar dos veces el mismo mensaje. Zernio
            reintenta la entrega si no le contestamos rápido, así que el mismo aviso
            puede llegarnos varias veces. Nos quedamos con el primero.

  COLA      Lista ordenada de trabajos pendientes. Se guarda en Redis (una base de
            datos en memoria muy rápida). Si el programa se cae, la lista sigue ahí.

  IDEMPOTENCIA  Propiedad de una operación que, repetida, produce el mismo resultado
            que hacerla una vez. Aquí: si reintentamos enviar la respuesta al cliente,
            Zernio reconoce la repetición y no manda dos veces el mismo texto.

  SESIÓN    El hilo de una conversación concreta. Se identifica por el número de
            teléfono del cliente, para que el agente recuerde lo que se dijo antes.

  DERIVAR   Pasar la conversación a una persona del equipo, cuando el agente no puede
            resolverla. El agente lo pide escribiendo la marca `[[DERIVAR]]`, que
            NUNCA debe llegar al cliente.

───────────────────────────────────────────────────────────────────────────────
 DECISIONES NO OBVIAS (por si alguien se pregunta "¿y por qué así?")
───────────────────────────────────────────────────────────────────────────────

  · Solo se usa la versión 2 de la API de Zernio. La v1 se descartó el 2026-12-12 y
    no se mantiene soporte doble.

  · El título de la conversación se fija UNA sola vez, con la forma
    `WhatsApp · +591 7xxxxxxx · Nombre`. Si se fijara siempre, pisaría el nombre que
    tú le hayas puesto a mano en el escritorio.

  · La firma se calcula sobre el cuerpo CRUDO (los bytes tal cual llegaron), no sobre
    el texto ya interpretado. Si se recalculara desde un diccionario, el orden de las
    claves podría cambiar y la firma no cuadraría.

  · El programa no rechaza una entrega por venir "vieja". Zernio reintenta durante
    hasta ~51 horas conservando la hora original, así que rechazarla por antigua
    rompería las entregas legítimas. Lo que impide procesar dos veces es el dedupe.

───────────────────────────────────────────────────────────────────────────────
═══════════════════════════════════════════════════════════════════════════════
"""

# `from __future__ import annotations` permite escribir tipos modernos (como `str | None`)
# aunque el programa corriera en una versión de Python más antigua. Inofensivo.
from __future__ import annotations

# ── Librerías ────────────────────────────────────────────────────────────────
# Las que empiezan con "import" a secas vienen incluidas con Python.
# Las que están más abajo (httpx, fastapi, redis) hay que instalarlas aparte;
# están listadas en `requirements.txt`.
import asyncio      # para esperar sin bloquear el programa mientras el agente piensa
import base64       # para decodificar el secreto y codificar la firma
import hashlib      # para calcular el resumen SHA-256 que usa la firma
import hmac         # para calcular y comparar firmas de forma segura
import json         # para leer el mensaje que llega (que viene en formato JSON)
import logging      # para escribir el registro de lo que va pasando
import os           # para leer la configuración de las variables de entorno
import re           # para pequeñas manipulaciones de texto
import time         # para saber la hora actual
import uuid         # para generar identificadores únicos cuando haga falta
from dataclasses import asdict, dataclass   # para definir "moldes" de datos
from typing import Any, Mapping             # solo para anotaciones de tipos

import httpx                                    # cliente HTTP: para llamar a otros servicios
from fastapi import BackgroundTasks, FastAPI, Request, Response   # el servidor web
from logutil import configurar, turno           # nuestro registro con seguimiento por turno


# Prepara el registro de actividad (los "logs"). A partir de aquí, cada línea que se
# escriba llevará el identificador del turno entre corchetes, y cualquier valor
# sensible que se cuele en el texto saldrá tapado. Ver `logutil.py` para el detalle.
configurar()
log = logging.getLogger("osai.ingress")


# ═══════════════════════════════════════════════════════════════════════════════
#  SECCIÓN 1 — CONFIGURACIÓN
#  Todo lo que se puede ajustar sin tocar el código se lee aquí, de las llamadas
#  "variables de entorno". Son valores que se definen fuera del programa (en un
#  archivo `.env`), para no tener que reescribir el código ni publicar secretos.
# ═══════════════════════════════════════════════════════════════════════════════


def _derivar_clave(secreto: str) -> bytes | None:
    """Convierte el secreto de Zernio en la clave binaria que usa la firma.

    Zernio entrega su secreto como texto que empieza por `whsec_` y sigue con datos
    codificados en base64. La firma necesita los bytes "de verdad", así que hay que
    quitar el prefijo y decodificar. Devuelve None si el texto no es válido, para que
    quien llame pueda avisar en vez de fallar de forma confusa.
    """
    if not secreto:
        return None
    try:
        return base64.b64decode(secreto.removeprefix("whsec_"))
    except Exception:  # noqa: BLE001 — si está mal formado, preferimos devolver None
        return None


# El secreto compartido con Zernio para comprobar las firmas. Debe tener la forma
# `whsec_algoEnBase64`. Si falta o está mal, el programa no podrá validar nada.
ZERNIO_V2_SECRET = os.environ.get("ZERNIO_V2_SECRET", "").strip()
ZERNIO_V2_KEY = _derivar_clave(ZERNIO_V2_SECRET)

# Avisos al arrancar. Es mejor que el programa grite al inicio que quedarse callado y
# devolver "no autorizado" a todo el mundo sin explicar por qué.
if ZERNIO_V2_KEY is None:
    log.error("ZERNIO_V2_SECRET ausente o no es base64 válido: las entregas responderán 401")
elif not ZERNIO_V2_SECRET.startswith("whsec_"):
    # Este caso ya nos pasó una vez: alguien escribió `whse_` en vez de `whsec_` y
    # TODAS las entregas devolvían 401 sin ninguna pista de por qué.
    log.error("ZERNIO_V2_SECRET no empieza por `whsec_` (¿falta la `c`?): la firma NO validará")

# Secreto de la versión 1 (antigua). Solo se usa si se activa el diagnóstico manual.
ZERNIO_V1_SECRET = os.environ.get("ZERNIO_WEBHOOK_SECRET", "")

# Clave de la API de Zernio, para poder ENVIAR mensajes (responder al cliente).
# Si falta, el programa no arranca: sin ella no puede contestar a nadie, así que es
# mejor fallar de inmediato y que se note, en lugar de arrancar medio roto.
ZERNIO_KEY = os.environ["ZERNIO_API_KEY"]
ZERNIO_API_BASE = os.getenv("ZERNIO_API_URL", "https://api.zernio.com").rstrip("/") + "/v2"
ZERNIO_SEND_PATH = os.getenv("ZERNIO_SEND_PATH", "/messages")

# Dirección del agente (el cerebro) dentro de la red interna de contenedores.
HERMES_API_URL = os.getenv("HERMES_API_URL", "http://hermes:8642/v1").rstrip("/")
HERMES_BASE = re.sub(r"/v1$", "", HERMES_API_URL)     # nos queda: http://hermes:8642
# La clave para hablar con el agente. Se reutiliza la que el propio agente ya tiene
# configurada (`API_SERVER_KEY`) para no duplicar el mismo secreto en dos sitios.
HERMES_KEY = os.environ.get("HERMES_API_KEY") or os.environ["API_SERVER_KEY"]
HERMES_MODEL = os.getenv("HERMES_MODEL", "hermes-agent")

DEDUPE_TTL = int(os.getenv("DEDUPE_TTL_SECONDS", "86400"))       # 24 h: cuánto recordamos un mensaje ya visto
RUN_TIMEOUT = int(os.getenv("RUN_POLL_TIMEOUT_SECONDS", "240"))  # 4 min: máximo que esperamos al agente
POLL_INTERVAL = float(os.getenv("RUN_POLL_INTERVAL_SECONDS", "1.5"))  # cada cuánto preguntamos "¿ya terminó?"
# Cuánta desviación de reloj toleramos antes de avisar. No rechazamos por esto (ver
# la explicación en `_firma_valida`), solo lo anotamos por si hay que investigar.
V2_MAX_SKEW = int(os.getenv("V2_MAX_TIMESTAMP_SKEW_SECONDS", "300"))

# ── Interruptor del diagnóstico ──────────────────────────────────────────────
# Cuando Zernio cambió su forma de firmar (de la v1 a la v2), hicieron falta unas
# funciones que volcaban mucha información para averiguar qué estábamos haciendo mal.
# Ya no hacen falta y ensucian el registro con avisos rojos, así que están APAGADAS
# por defecto. Si algún día vuelve a fallar la firma, se enciende con DIAG_FIRMA=1 y
# se ven todos los detalles. Mientras esté apagado, no molestan a nadie.
DIAG_FIRMA = os.getenv("DIAG_FIRMA", "").strip().lower() in ("1", "true", "yes", "si", "sí")


# ── Derivación a una persona del equipo ──────────────────────────────────────
# Cuando el agente no puede resolver una consulta, termina su respuesta con esta
# marca. Es una señal interna: el cliente NUNCA debe verla. Este programa la quita
# del texto antes de enviarlo y avisa a una persona por Telegram.
MARCA_DERIVAR = os.getenv("MARCA_DERIVAR", "[[DERIVAR]]")
TELEGRAM_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
# A qué chat de Telegram mandamos los avisos. Preferimos el "canal de casa"; si no
# está definido, usamos el primer usuario de la lista de permitidos.
TELEGRAM_CHAT = (os.getenv("TELEGRAM_HOME_CHANNEL", "").strip()
                 or os.getenv("TELEGRAM_ALLOWED_USERS", "").split(",")[0].strip())
# Cuánto tiempo no repetimos el aviso para la misma conversación (30 min). Sin esto,
# un cliente insistente generaría un aviso por cada mensaje.
AVISO_TTL = int(os.getenv("AVISO_DERIVAR_TTL_SECONDS", "1800"))

# ── La cola de trabajos ──────────────────────────────────────────────────────
# El nombre de la "lista de pendientes" dentro de Redis. El ingress escribe en ella y
# `worker.py` la lee. Ambos tienen que usar exactamente el mismo nombre.
COLA = os.getenv("COLA_STREAM", "osai:trabajos")
# Cuántos trabajos guardamos como máximo. Redis no borra una entrada al confirmarla,
# así que sin un tope la lista crecería para siempre y acabaría llenando el disco.
# 10.000 es holgadísimo para el volumen de una empresa como Open Support.
COLA_MAXLEN = int(os.getenv("COLA_MAXLEN", "10000"))


# Crea la aplicación web. Es el objeto que atiende las llamadas que llegan de Zernio.
app = FastAPI(title="OSai ingress", version="0.3.0")


# Traduce el nombre interno de cada red social a como lo escribimos los humanos.
# Se usa para el título de la conversación. Si llega una plataforma que no está en
# esta lista, se pone su nombre tal cual con la primera letra en mayúscula.
PLATAFORMAS = {
    "whatsapp": "WhatsApp", "instagram": "Instagram", "facebook": "Facebook",
    "messenger": "Messenger", "telegram": "Telegram", "tiktok": "TikTok",
    "sms": "SMS", "rcs": "RCS", "twitter": "X", "x": "X", "bluesky": "Bluesky",
    "reddit": "Reddit", "slack": "Slack", "imessage": "iMessage", "line": "LINE",
    "wechat": "WeChat", "email": "Email",
}


# ═══════════════════════════════════════════════════════════════════════════════
#  SECCIÓN 2 — CONEXIÓN CON REDIS
#  Redis es una base de datos que vive en memoria (por eso es muy rápida). Aquí la
#  usamos para dos cosas: recordar qué mensajes ya vimos (para no repetir), y
#  guardar la cola de trabajos pendientes.
# ═══════════════════════════════════════════════════════════════════════════════

# `_redis` guarda la conexión. Empieza vacía y la intentamos abrir ahora.
_redis = None
# Respaldo por si Redis no está disponible: una lista en memoria del propio programa.
# OJO: solo sirve para pruebas. Si el programa se reinicia, se vacía, y además dos
# programas distintos (ingress y worker) no se verían la lista entre sí.
_memory: set[str] = set()

try:
    import redis as redis_lib

    _redis = redis_lib.from_url(os.getenv("REDIS_URL", "redis://redis:6379/0"),
                                decode_responses=True)
    _redis.ping()   # preguntamos "¿estás ahí?" para confirmar que responde de verdad
    log.info("dedupe: Redis")
except Exception as exc:  # noqa: BLE001
    # No es un error fatal: el programa puede seguir en modo limitado. Pero hay que
    # dejarlo bien claro en el registro, porque en este modo se pueden perder mensajes.
    log.warning("Redis no disponible (%s) → dedupe en memoria (sólo para pruebas)", exc)


def _marca(clave: str, ttl: int | None) -> bool:
    """Anota una `clave` y dice si era la primera vez que la veíamos.

    Devuelve True la primera vez, y False en los siguientes intentos. Es el truco que
    usamos para tres cosas distintas: no procesar dos veces el mismo mensaje, no
    titular dos veces la misma conversación, y no repetir el aviso de derivación.

    El parámetro `ttl` es cuántos segundos recordamos la marca (`None` = para siempre).

    Cómo funciona por dentro: en Redis, la orden `SET ... NX` ("pon esto, solo si no
    existía ya") devuelve "lo puse" o "ya estaba". Esa respuesta es justo lo que
    necesitamos, y además es atómica: aunque llegaran dos mensajes idénticos en el
    mismo instante, solo uno de los dos puede ganar.
    """
    if _redis is not None:
        # `**({...} if ttl else {})` es una forma compacta de añadir la caducidad
        # solo cuando nos la piden.
        return bool(_redis.set(clave, "1", nx=True, **({"ex": ttl} if ttl else {})))
    # Modo de respaldo sin Redis: una lista normal en memoria del programa.
    if clave in _memory:
        return False
    _memory.add(clave)
    return True


# ═══════════════════════════════════════════════════════════════════════════════
#  SECCIÓN 3 — LA FIRMA (comprobar que el mensaje es de verdad)
# ═══════════════════════════════════════════════════════════════════════════════


def _diag_cabeceras(raw: bytes, headers: Mapping[str, str]) -> None:
    """[Solo con DIAG_FIRMA=1] Vuelca los datos de cabecera cuando no llegan los esperados.

    Sirve para averiguar qué está mandando Zernio cuando no reconocemos su formato.
    Los nombres de cabecera con posibles credenciales (Authorization, Cookie, X-Api-Key)
    NO se muestran, y los valores largos se recortan.
    """
    seguras = {
        k: (v[:14] + "…" if len(v) > 14 else v)
        for k, v in headers.items()
        if k.lower() not in ("authorization", "cookie", "x-api-key")
    }
    log.error("DIAG faltan cabeceras Standard Webhooks. Recibidas: %s", seguras)
    legado = headers.get("x-zernio-signature") or headers.get("X-Zernio-Signature")
    if legado:
        esperado = hmac.new(ZERNIO_V1_SECRET.encode(), raw, hashlib.sha256).hexdigest()
        log.error("DIAG trae X-Zernio-Signature (contrato v1). ¿coincide con el secreto v1 guardado? %s",
                  hmac.compare_digest(esperado, legado.strip().lower()))
    else:
        log.error("DIAG tampoco trae X-Zernio-Signature: no se reconoce ningún contrato conocido")


def _diagnostico(raw: bytes, headers: Mapping[str, str], event_id: str, timestamp: str,
                 signatures: str, motivo: str) -> None:
    """[Solo con DIAG_FIRMA=1] Prueba varias formas de calcular la firma y dice cuál encaja.

    Cuando la firma no cuadra, esto calcula la firma con las distintas combinaciones
    posibles (clave en texto o en binario, con o sin la parte del identificador) y
    compara. Así se ve de un vistazo qué está usando Zernio en realidad.
    """
    sin_prefijo = ZERNIO_V2_SECRET.removeprefix("whsec_")
    try:
        clave_b64 = base64.b64decode(sin_prefijo)
    except Exception:  # noqa: BLE001
        clave_b64 = None

    contenido = f"{event_id}.{timestamp}.".encode() + raw
    candidatos: list[tuple[str, bytes]] = []
    if clave_b64 is not None:
        candidatos.append(("b64(tras prefijo) · id.ts.body", hmac.new(clave_b64, contenido, hashlib.sha256).digest()))
        candidatos.append(("b64(tras prefijo) · body", hmac.new(clave_b64, raw, hashlib.sha256).digest()))
    candidatos.append(("texto crudo · id.ts.body", hmac.new(sin_prefijo.encode(), contenido, hashlib.sha256).digest()))
    candidatos.append(("texto crudo · body", hmac.new(sin_prefijo.encode(), raw, hashlib.sha256).digest()))

    recibidas = [p.strip() for p in signatures.split()]
    log.error("DIAG [%s] ua=%r ct=%s len=%d id=%s ts=%s",
              motivo, headers.get("user-agent"), headers.get("content-type"), len(raw), event_id, timestamp)
    for etiqueta, mac in candidatos:
        b64 = "v1," + base64.b64encode(mac).decode()
        coincide = any(hmac.compare_digest(b64, r) or hmac.compare_digest(mac.hex(), r.split(",")[-1])
                       for r in recibidas)
        log.error("DIAG   %-30s %s", etiqueta, "*** COINCIDE ***" if coincide else f"no  ({b64[:24]}…)")


def _firma_valida(raw: bytes, headers: Mapping[str, str]) -> bool:
    """Comprueba que el mensaje lo envió Zernio de verdad. Devuelve True o False.

    CÓMO FUNCIONA LA FIRMA (contrato "Standard Webhooks", versión 2)
      Zernio y nosotros compartimos un secreto. Con él, Zernio calcula un sello:

          sello = base64( HMAC-SHA256( secreto, "id.hora.cuerpoDelMensaje" ) )

      y nos lo manda en la cabecera `webhook-signature`, junto con el `webhook-id` y
      la `webhook-timestamp` que usó. Nosotros hacemos el mismo cálculo con nuestro
      secreto y comparamos. Si cuadra, es Zernio. Si no, es un impostor.

      La comparación se hace con `hmac.compare_digest`, que tarda siempre lo mismo
      mire lo que mire. Una comparación normal tardaría un poco más cuanto más se
      parecieran los textos, y ese suspiro permitiría adivinar el sello letra a letra.

    POR QUÉ NO SE RECHAZA POR "HORA VIEJA"
      Sería lo lógico para evitar que alguien reenvíe un mensaje capturado. Pero
      Zernio reintenta las entregas durante hasta ~51 horas conservando la hora
      original, así que rechazar por antigüedad rompería entregas legítimas. Lo que
      de verdad impide procesar dos veces el mismo mensaje es el dedupe por
      `webhook-id` (ver `zernio_webhook`). Aquí solo anotamos la desviación.
    """
    if ZERNIO_V2_KEY is None:
        # Sin secreto no podemos validar nada. Mejor rechazar que aceptar a ciegas.
        return False

    event_id = headers.get("webhook-id", "")
    timestamp = headers.get("webhook-timestamp", "")
    signatures = headers.get("webhook-signature", "")

    if not (event_id and timestamp and signatures):
        # No vinieron las cabeceras esperadas. Si el diagnóstico está encendido,
        # volcamos lo que sí llegó para poder investigar.
        if DIAG_FIRMA:
            _diag_cabeceras(raw, headers)
        return False

    try:
        desvio = abs(time.time() - int(timestamp))
        if desvio > V2_MAX_SKEW:
            log.info("timestamp con %d s de desviación (se acepta igualmente)", int(desvio))
    except ValueError:
        # La hora no es un número: el mensaje está mal formado.
        return False

    # Recalculamos el sello. Fíjate en que se usa `raw` (los bytes originales tal
    # cual llegaron), no el texto ya interpretado.
    esperado = base64.b64encode(
        hmac.new(ZERNIO_V2_KEY, f"{event_id}.{timestamp}.".encode() + raw, hashlib.sha256).digest()
    ).decode()

    # Zernio puede mandar varios sellos separados por espacios (por ejemplo, durante
    # un cambio de secreto). Basta con que uno coincida.
    if any(hmac.compare_digest(esperado, p.strip().removeprefix("v1,")) for p in signatures.split()):
        return True

    if DIAG_FIRMA:
        _diagnostico(raw, headers, event_id, timestamp, signatures, "la firma no coincide")
    return False


# ═══════════════════════════════════════════════════════════════════════════════
#  SECCIÓN 4 — ENTENDER EL MENSAJE QUE LLEGA
#  Zernio manda un bloque de datos en formato JSON. Aquí lo convertimos en un objeto
#  ordenado (`Evento`) que el resto del programa puede usar sin sustos.
# ═══════════════════════════════════════════════════════════════════════════════


@dataclass
class Evento:
    """Todo lo que necesitamos saber de un mensaje, en un solo sitio.

    Se llama "dataclass" porque es una clase cuyo único trabajo es guardar datos.
    Python genera por nosotros el constructor, así que basta con escribir los campos.
    """

    event_id: str            # identificador único del aviso (lo manda Zernio)
    tipo: str                # qué pasó: "message.received", "comment.received", etc.
    plataforma: str          # por dónde escribió: whatsapp, instagram, facebook…
    direccion: str | None    # "incoming" (lo escribió el cliente) o "outgoing"
    text: str | None         # el texto del mensaje
    conversation_id: str | None   # identificador de la conversación en Zernio
    identidad: str           # quién es el cliente (usamos su teléfono)
    nombre: str | None       # el nombre que tiene puesto en WhatsApp, si lo hay
    telefono: str | None     # su número de teléfono
    standby: bool            # True si una persona del equipo ya está atendiendo

    @property
    def session_key(self) -> str:
        """La clave con la que identificamos la conversación: el teléfono del cliente.

        Se calcula sola a partir de `identidad`, así que no hay que rellenarla.

        NOTA: el prefijo `wa:` es herencia de cuando solo había WhatsApp. Hoy se pone
        siempre, aunque el canal sea otro. No se cambia porque los prefijos ya
        guardados identifican conversaciones existentes, y cambiarlo las dejaría
        huérfanas.
        """
        return f"wa:{self.identidad}"

    @property
    def titulo(self) -> str:
        """Un nombre legible para la conversación, de la forma `Canal · teléfono · nombre`.

        Se construye con lo que haya: si falta el nombre o el teléfono, se usan los
        demás. Es lo que verás en la lista de conversaciones.
        """
        etiqueta = PLATAFORMAS.get((self.plataforma or "").lower(),
                                   (self.plataforma or "?").capitalize())
        partes = [etiqueta]
        if self.telefono:
            partes.append(self.telefono)
        if self.nombre:
            partes.append(self.nombre)
        elif not self.telefono:
            # Ni nombre ni teléfono: al menos que se vea de quién es.
            partes.append(self.identidad)
        return " · ".join(partes)


def _normalize(payload: dict[str, Any], headers: Mapping[str, str]) -> Evento:
    """Convierte el JSON crudo de Zernio en un `Evento` ordenado.

    La estructura que manda Zernio es:

        {
          "id": "…",                  ← identificador del aviso
          "type": "message.received", ← qué pasó
          "apiVersion": 2,
          "createdAt": "…",
          "data": {
            "object":   { …el mensaje en sí: texto, remitente, conversación… },
            "metadata": { …datos de contexto, como si hay alguien en standby… }
          }
        }

    Ojo con `data.object`: los datos del mensaje NO están en la raíz, sino un nivel
    más adentro. Ese detalle costó un rato durante la migración a la versión 2.
    """
    data = payload.get("data") or {}
    obj = data.get("object") or {}
    meta = data.get("metadata") or {}

    # `.strip() or None` convierte el texto vacío o con solo espacios en "sin valor".
    nombre = (obj.get("senderName") or "").strip() or None
    telefono = (obj.get("senderPhoneNumber") or "").strip() or None

    return Evento(
        # El identificador del aviso: preferimos el de la cabecera, que es el mismo
        # en cada reintento (y por eso sirve para el dedupe).
        event_id=headers.get("webhook-id") or payload.get("id") or str(uuid.uuid4()),
        tipo=payload.get("type") or "",
        plataforma=obj.get("platform") or "",
        direccion=obj.get("direction"),
        text=obj.get("message"),
        conversation_id=obj.get("conversationId"),
        # Quién es el cliente. La versión 2 no expone el identificador interno de
        # Zernio, así que probamos por partes hasta dar con algo estable.
        identidad=obj.get("senderId") or telefono or obj.get("conversationId") or "desconocido",
        nombre=nombre,
        telefono=telefono,
        standby=bool(meta.get("standby")),
    )


# ═══════════════════════════════════════════════════════════════════════════════
#  SECCIÓN 5 — HABLAR CON EL AGENTE
# ═══════════════════════════════════════════════════════════════════════════════


class TurnoSinRespuesta(RuntimeError):
    """El turno no produjo respuesta: se agotó el tiempo o el run terminó mal.

    Se lanza A PROPÓSITO, y esto es importante entenderlo:

      Si en vez de lanzar un error devolviéramos una respuesta vacía, el worker
      daría el turno por bueno, lo confirmaría (XACK) y el trabajo desaparecería.
      El cliente se quedaría sin respuesta y NADIE se enteraría. Es exactamente el
      fallo que la cola durable vino a eliminar, entrando por otra puerta.

      Lanzando el error, el worker reintenta. Y si se agotan los intentos, avisa por
      Telegram. Un fallo ruidoso es siempre mejor que un fallo silencioso.
    """


async def _run_agent(client: httpx.AsyncClient, text: str, session_key: str,
                     idem_key: str) -> tuple[str | None, str]:
    """Le pasa el mensaje al agente y espera a que termine. Devuelve (sesión, respuesta).

    El agente no contesta al momento: acepta el trabajo y devuelve un número de
    encargo (`run_id`). Después hay que ir preguntando "¿ya está?" hasta que responda
    que terminó. Es como dejar el coche en el taller y llamar de vez en cuando.

    `idem_key` es la clave de idempotencia: si por un reintento pedimos dos veces el
    mismo trabajo, el agente reconoce la repetición, devuelve el mismo encargo y NO
    gasta modelo dos veces. Verificado contra la documentación de Hermes.

    Lanza `TurnoSinRespuesta` si algo va mal. Ver la explicación de esa clase.
    """
    headers = {
        "Authorization": f"Bearer {HERMES_KEY}",
        "X-Hermes-Session-Key": session_key,   # para que recuerde la conversación
        "Idempotency-Key": idem_key,           # para que un reintento no duplique el trabajo
    }

    # Paso 1: encargar el trabajo.
    created = await client.post(f"{HERMES_API_URL}/runs", headers=headers,
                                json={"input": text, "model": HERMES_MODEL})
    created.raise_for_status()   # si el agente devolvió un error, que salte aquí
    run_id = created.json().get("run_id")
    if not run_id:
        raise TurnoSinRespuesta(f"Hermes no devolvió run_id: {created.text[:200]}")

    # Paso 2: preguntar "¿ya está?" cada pocos segundos, hasta agotar el plazo.
    waited = 0.0
    while waited < RUN_TIMEOUT:
        await asyncio.sleep(POLL_INTERVAL)   # esperamos sin bloquear el resto del programa
        waited += POLL_INTERVAL

        poll = await client.get(f"{HERMES_API_URL}/runs/{run_id}",
                               headers={"Authorization": f"Bearer {HERMES_KEY}"})
        poll.raise_for_status()
        state = poll.json()
        status = state.get("status")

        if status == "completed":
            respuesta = (state.get("output") or "").strip()
            if not respuesta:
                # Terminó bien pero sin decir nada. Para el cliente, eso es lo mismo
                # que no haber contestado: lo tratamos como fallo.
                raise TurnoSinRespuesta(f"el run {run_id} terminó sin texto de respuesta")
            return state.get("session_id"), respuesta

        if status in ("failed", "cancelled", "interrupted"):
            # El agente se rindió. Reintentar puede arreglarlo, así que lo tratamos
            # como fallo en vez de darlo por bueno.
            raise TurnoSinRespuesta(f"el run {run_id} terminó en estado «{status}»")

    # Se acabó el tiempo. ESTE era el fallo: antes se devolvía vacío y el mensaje se
    # perdía en silencio.
    raise TurnoSinRespuesta(f"el run {run_id} no terminó en {RUN_TIMEOUT} s")


async def _titular_sesion(client: httpx.AsyncClient, session_id: str, titulo: str) -> None:
    """Pone nombre a la conversación. Un fallo aquí NO debe tumbar el turno.

    Se hace con una petición PATCH, que significa "modifica esto en concreto".
    Solo se llama una vez por conversación (lo controla quien la invoca), para no
    pisar el título que hayas puesto tú a mano en el escritorio. Por eso tampoco
    propagamos errores: si no se puede titular, el cliente debe recibir su respuesta
    igual. Un nombre feo es un problema menor.
    """
    try:
        r = await client.patch(
            f"{HERMES_BASE}/api/sessions/{session_id}",
            headers={"Authorization": f"Bearer {HERMES_KEY}"},
            json={"title": titulo},
        )
        if r.status_code >= 300:
            log.warning("no se pudo titular %s (%s): %s", session_id, r.status_code, r.text[:160])
        else:
            log.info("título fijado: %s → %r", session_id, titulo)
    except httpx.HTTPError as exc:
        log.warning("error titulando %s: %s", session_id, exc)


# ═══════════════════════════════════════════════════════════════════════════════
#  SECCIÓN 6 — ENVIAR LA RESPUESTA AL CLIENTE
# ═══════════════════════════════════════════════════════════════════════════════


async def _send_to_zernio(client: httpx.AsyncClient, conversation_id: str, text: str,
                          idem_key: str) -> None:
    """Manda el texto de respuesta al cliente, por medio de Zernio.

    `idem_key` viaja como cabecera `Idempotency-Key` para que, si el worker reintenta
    el turno, Zernio reconozca el envío repetido y no le llegue al cliente el mismo
    mensaje dos veces. Es la segunda red de seguridad, junto con la del agente.

    Aquí SÍ propagamos los errores (no hay try/except): si no se pudo enviar, el
    worker tiene que enterarse para reintentar.
    """
    sent = await client.post(
        ZERNIO_API_BASE + ZERNIO_SEND_PATH,
        headers={"Authorization": f"Bearer {ZERNIO_KEY}", "Idempotency-Key": idem_key},
        json={"conversationId": conversation_id, "message": text},
    )
    sent.raise_for_status()


# ═══════════════════════════════════════════════════════════════════════════════
#  SECCIÓN 7 — AVISAR A UNA PERSONA (derivación)
# ═══════════════════════════════════════════════════════════════════════════════


def _separar_derivacion(texto: str) -> tuple[str, bool]:
    """Separa la marca de derivación del texto que verá el cliente.

    Devuelve dos cosas: el texto ya limpio, y si había marca o no.

    La marca `[[DERIVAR]]` es una señal interna del agente. El cliente NO debe verla
    nunca, así que se quita aquí, justo antes de enviar.
    """
    if not texto:
        return "", False
    return texto.replace(MARCA_DERIVAR, "").strip(), MARCA_DERIVAR in texto


async def enviar_telegram(texto: str, *, marca: str | None = None,
                          ttl: int | None = None) -> bool:
    """Manda un aviso a una persona del equipo por Telegram. Devuelve si salió bien.

    Un fallo aquí NUNCA debe tumbar el trabajo en curso: el cliente tiene que recibir
    su respuesta de todas formas. Por eso esta función no lanza errores, solo devuelve
    True o False.

    Si se le pasa `marca`, se aplica anti-repetición: no se vuelve a avisar de lo mismo
    dentro de `ttl` segundos. Sirve para que un cliente insistente no genere un aviso
    por cada mensaje.
    """
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT:
        log.warning("Telegram no está configurado: el aviso se pierde en el vacío")
        return False

    if marca and not _marca(marca, ttl):
        log.info("aviso ya enviado (%s): no se repite", marca)
        return False

    try:
        async with httpx.AsyncClient(timeout=15.0) as cliente:
            r = await cliente.post(
                f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage",
                json={"chat_id": TELEGRAM_CHAT, "text": texto},
            )
        if r.status_code >= 300:
            log.warning("Telegram rechazó el aviso (%s): %s", r.status_code, r.text[:160])
            return False
        return True
    except httpx.HTTPError as exc:
        log.warning("no se pudo avisar por Telegram: %s", exc)
        return False


async def _avisar_operador(evt: Evento, respuesta: str, session_id: str | None) -> None:
    """Avisa de que el agente derivó una consulta, con todo el contexto útil.

    El aviso incluye el mensaje del cliente y lo que el agente alcanzó a responder,
    para que quien lo lea pueda retomar la conversación sin tener que buscarla.
    """
    texto = (
        "🔔 OSai derivó una consulta\n\n"
        f"Cliente: {evt.titulo}\n"
        f"Canal: {evt.plataforma or 'desconocido'}\n\n"
        f"Mensaje del cliente:\n{evt.text or '—'}\n\n"
        f"Respuesta de OSai:\n{respuesta or '—'}\n\n"
        f"Sesión: {session_id or '—'}"
    )
    if await enviar_telegram(texto, marca=f"zernio:derivar:{evt.session_key}", ttl=AVISO_TTL):
        log.info("aviso de derivación enviado a Telegram (%s)", evt.session_key)


# ═══════════════════════════════════════════════════════════════════════════════
#  SECCIÓN 8 — LA COLA DE TRABAJOS
# ═══════════════════════════════════════════════════════════════════════════════


def encolar(evt: Evento) -> bool:
    """Apunta el trabajo en la cola. Devuelve True si quedó guardado de verdad.

    Usamos "Redis Streams", que es una lista ordenada y persistente. La orden `xadd`
    añade un elemento al final; lo que le pasamos es el evento convertido a texto
    (porque Redis solo guarda texto).

    Devuelve False si no hay Redis, para que quien llame pueda decidir qué hacer.
    """
    if _redis is None:
        return False
    _redis.xadd(COLA,
                {"evento": json.dumps(asdict(evt), ensure_ascii=False)},
                maxlen=COLA_MAXLEN,        # no dejar crecer la lista sin límite
                approximate=True)          # ...y no gastar tiempo contando al detalle
    return True


# ═══════════════════════════════════════════════════════════════════════════════
#  SECCIÓN 9 — PROCESAR UN TURNO (esto lo ejecuta worker.py, no el ingress)
# ═══════════════════════════════════════════════════════════════════════════════


async def procesar_evento(evt: Evento) -> None:
    """Corre el turno completo: preguntar al agente, titular y responder al cliente.

    Esta función vive aquí (y no en `worker.py`) porque necesita muchas cosas de este
    archivo: la dirección del agente, la clave, el envío a Zernio. El worker la importa
    y la llama. Es un poco raro tenerla en el "portero", pero evita duplicar código.

    IMPORTANTE: los errores se dejan subir a propósito. Quien llama (el worker) decide
    si reintentar y cuándo rendirse. Si aquí los tragáramos, el mensaje del cliente se
    perdería sin que nadie se enterara.
    """
    # Sin conversación o sin texto no hay nada que hacer. (Por ejemplo, un aviso de
    # "el cliente envió una foto": todavía no procesamos adjuntos.)
    if not evt.conversation_id or not (evt.text or "").strip():
        return

    # Le damos al agente bastante más margen del que tardará, porque incluye el tiempo
    # de lectura de la respuesta completa.
    timeout = httpx.Timeout(30.0, read=RUN_TIMEOUT + 30)

    # Todo lo que ocurra de aquí adentro queda etiquetado con el identificador del
    # mensaje. Así, un solo `grep` en los registros reconstruye el turno entero.
    with turno(evt.event_id):
        log.info("procesando turno | %s | %s", evt.titulo, evt.session_key)

        async with httpx.AsyncClient(timeout=timeout) as client:
            session_id, reply = await _run_agent(client, evt.text.strip(), evt.session_key,
                                                 evt.event_id)

            # Título de la conversación: solo la primera vez. La marca dura para
            # siempre, así que si ya se tituló, esta comprobación devuelve False.
            if session_id and _marca(f"zernio:titulada:{evt.session_key}", None):
                await _titular_sesion(client, session_id, evt.titulo)

            # Quitar la marca de derivación antes de que el texto salga de aquí.
            cuerpo, deriva = _separar_derivacion(reply)
            if deriva:
                await _avisar_operador(evt, cuerpo, session_id)

            if cuerpo:
                await _send_to_zernio(client, evt.conversation_id, cuerpo,
                                      f"reply:{evt.event_id}")


# ═══════════════════════════════════════════════════════════════════════════════
#  SECCIÓN 10 — LAS DIRECCIONES WEB QUE ATENDEMOS
# ═══════════════════════════════════════════════════════════════════════════════


@app.get("/health")
async def health() -> dict:
    """Comprobación rápida de que el programa está vivo y bien configurado.

    Se consulta con:  curl https://webhooks.opensupport.com.bo/health
    Sirve para vigilar el servicio desde fuera sin tener que leer los registros.
    """
    return {"ok": True,
            "api": "zernio-v2",
            "redis": _redis is not None,            # ¿tenemos cola de verdad?
            "secreto_configurado": ZERNIO_V2_KEY is not None}   # ¿podemos validar firmas?


@app.post("/webhooks/zernio")
async def zernio_webhook(request: Request, background: BackgroundTasks) -> Response:
    """La puerta de entrada: aquí llaman los avisos de Zernio.

    Las seis comprobaciones están numeradas abajo. El orden importa: primero
    descartamos lo falso (firma), luego lo ilegible, luego lo que no nos interesa, y
    solo al final hacemos trabajo real.
    """
    # Leemos el cuerpo en bruto (bytes tal cual llegaron). Es imprescindible para
    # validar la firma: si lo interpretáramos antes, el texto cambiaría y la firma
    # ya no cuadraría.
    raw = await request.body()

    # ── 1) ¿La firma es válida? ──────────────────────────────────────────────
    # Sin esto, cualquiera que descubriera la dirección podría hacerse pasar por un
    # cliente y hacer que el agente trabajara para él.
    if not _firma_valida(raw, request.headers):
        log.warning("firma inválida desde %s", request.client.host if request.client else "?")
        return Response(status_code=401)

    # ── ¿Se entiende el contenido? ───────────────────────────────────────────
    try:
        payload = json.loads(raw)
    except json.JSONDecodeError:
        return Response(status_code=400)

    evt = _normalize(payload, request.headers)

    # ── 2) ¿Es un mensaje recibido? ──────────────────────────────────────────
    # Zernio también avisa de otras cosas (comentarios, reseñas, inicio de
    # conversación). De momento solo atendemos mensajes entrantes. Se responde "200"
    # para que Zernio sepa que lo recibimos y no lo reintente.
    if evt.tipo != "message.received":
        return Response(status_code=200)

    # ── 3) ¿Es repetido? ────────────────────────────────────────────────────
    # Zernio reintenta la entrega si tarda en recibir respuesta, y el identificador
    # (`webhook-id`) es el mismo en cada intento. Recordándolo 24 h evitamos contestar
    # dos veces al mismo mensaje.
    if not _marca(f"zernio:evt:{evt.event_id}", DEDUPE_TTL):
        log.info("duplicado ignorado: %s", evt.event_id)
        return Response(status_code=200)

    # ── 4) ¿Lo está atendiendo una persona? ─────────────────────────────────
    # Si alguien del equipo ya tomó la conversación (lo que Zernio llama "standby"),
    # no nos metemos: no queremos que el agente y una persona se pisen.
    if evt.standby:
        log.info("standby, se omite: %s", evt.event_id)
        return Response(status_code=200)

    # ── 5) ¿Trae texto y va en la dirección buena? ──────────────────────────
    # Por ahora solo los mensajes que ESCRIBE el cliente, y solo si traen texto.
    # Los adjuntos (fotos, documentos) quedan para más adelante.
    if evt.direccion != "incoming" or not (evt.text or "").strip():
        return Response(status_code=200)

    # ── 6) Responder ya y encolar ───────────────────────────────────────────
    # Zernio exige respuesta en menos de 5 segundos, así que no esperamos a que el
    # agente piense: apuntamos el trabajo y decimos "202: recibido".
    with turno(evt.event_id):
        if encolar(evt):
            log.info("aceptado | %s | sesión %s | encolado", evt.titulo, evt.session_key)
            return Response(status_code=202)

        # No hay Redis, así que no hay cola. Es peor —si el programa se reiniciara
        # ahora, el mensaje se perdería— pero muchísimo mejor que dejar al cliente
        # sin respuesta. Se deja bien anotado en el registro.
        log.warning("Redis no disponible: se procesa en proceso (sin durabilidad)")
        background.add_task(_procesar_sin_cola, evt)
        return Response(status_code=202)


async def _procesar_sin_cola(evt: Evento) -> None:
    """Plan de emergencia para cuando no hay Redis: el mismo trabajo, sin garantías.

    FastAPI ejecuta esto "en segundo plano" dentro de este mismo programa. Si el
    programa se reiniciara a mitad, el trabajo se perdería — de ahí que sea solo un
    plan de emergencia.
    """
    try:
        await procesar_evento(evt)
    except Exception as exc:  # noqa: BLE001
        log.exception("error procesando %s sin cola: %s", evt.event_id, exc)
