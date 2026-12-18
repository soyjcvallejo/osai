"""Agrupa textos sin sacarlos de la red de seguridad de Redis (un solo worker).

Recorrido: guardar manifiesto → mirar el siguiente sin reservarlo → guardar su
entrada completa y reservarla en una transacción → cerrar composición → procesar.
No se confirma ninguna entrada mientras el turno pueda necesitar recuperación.

Glosario: manifiesto = originales y estado recuperable del lote; ACK = confirmar
un trabajo terminado; idempotencia = reutilizar la identidad al reintentar.
"""
from __future__ import annotations

import asyncio
import hashlib
import json

from main import Evento, _clasificar_comando_handoff


# Solo usa claves de esta cola/grupo. No adelanta el cursor sobre otro contacto.
_INCORPORAR = """
local pendientes = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[3], ARGV[3], 1)
if #pendientes > 0 then
    redis.call('XCLAIM', KEYS[1], ARGV[1], ARGV[2], 0, ARGV[3])
else
    local cursor = nil
    for _, grupo in ipairs(redis.call('XINFO', 'GROUPS', KEYS[1])) do
        local nombre = nil
        local ultimo = nil
        for i = 1, #grupo, 2 do
            if grupo[i] == 'name' then nombre = grupo[i+1] end
            if grupo[i] == 'last-delivered-id' then ultimo = grupo[i+1] end
        end
        if nombre == ARGV[1] then cursor = ultimo end
    end
    if not cursor then return redis.error_reply('NOGROUP') end
    local siguiente = redis.call('XRANGE', KEYS[1], '(' .. cursor, '+', 'COUNT', 1)
    if #siguiente == 0 or siguiente[1][1] ~= ARGV[3] then return 0 end
    redis.call('XREADGROUP', 'GROUP', ARGV[1], ARGV[2], 'COUNT', 1, 'STREAMS', KEYS[1], '>')
end
redis.call('SET', KEYS[2], ARGV[4])
return 1
"""


# Lua no continúa tras un error de XADD (MULTI sí ejecutaría el ACK siguiente).
_FINALIZAR = """
if redis.call('GET', KEYS[2]) ~= ARGV[1] then
    return redis.error_reply('el manifiesto activo cambió')
end
if ARGV[3] ~= '' then
    redis.call('XADD', KEYS[3], 'MAXLEN', '~', ARGV[4], '*',
               'evento', ARGV[5], 'lote', ARGV[1], 'motivo', ARGV[6],
               'origen', ARGV[7], 'cuando', ARGV[8])
end
local ids = cjson.decode(ARGV[2])
redis.call('XACK', KEYS[1], ARGV[9], unpack(ids))
redis.call('DEL', KEYS[2])
return 1
"""


class Agrupador:
    """Un manifiesto activo por cola/grupo; no admite consumidores concurrentes."""

    def __init__(self, redis, cola: str, grupo: str, consumidor: str, ajustes: dict):
        self.redis = redis
        self.cola = cola
        self.grupo = grupo
        self.consumidor = consumidor
        self.ajustes = ajustes
        self.clave = f"{cola}:agrupacion:{grupo}:activo"

    def recuperar(self) -> dict | None:
        """No caduca: hasta terminar, esta copia protege incluso frente al recorte del flujo."""
        crudo = self.redis.get(self.clave)
        return json.loads(crudo) if crudo else None

    def guardar(self, lote: dict) -> None:
        """Guarda antes de cualquier trabajo externo o confirmación."""
        self.redis.set(self.clave, json.dumps(lote, ensure_ascii=False))

    def confirmar(self, lote: dict, fallidos: str = "", maximo: int = 2000) -> None:
        """ACK del conjunto solo después de éxito o de guardar TODO en fallidos."""
        self.redis.eval(_FINALIZAR, 3, self.cola, self.clave, fallidos or self.clave,
                        json.dumps(lote, ensure_ascii=False),
                        json.dumps([m["id"] for m in lote["miembros"]]),
                        fallidos, maximo, json.dumps(lote["evento"], ensure_ascii=False),
                        lote.get("motivo", ""), lote["miembros"][0]["id"],
                        str(self.redis.time()[0]), self.grupo)

    @staticmethod
    def compatible(primero: Evento, siguiente: Evento) -> bool:
        """No cruza conversaciones, actores, canales, controles ni mensajes no textuales."""
        return (all((e.tipo == "message.received" and e.direccion == "incoming"
                     and e.conversation_id and isinstance(e.text, str) and e.text.strip()
                     and not e.standby and not e.contexto_agrupacion
                     and not _clasificar_comando_handoff(e.text))
                    for e in (primero, siguiente))
                and (primero.conversation_id, primero.identidad, primero.plataforma)
                == (siguiente.conversation_id, siguiente.identidad, siguiente.plataforma))

    def _cerrar(self, lote: dict) -> dict:
        """Identidad derivada de todos los eventos distintos, no del momento del reintento."""
        unicos = {}
        for miembro in lote["miembros"]:
            evento = json.loads(miembro["campos"]["evento"])
            unicos.setdefault(evento["event_id"], evento)
        ids = list(unicos)
        identificador = ids[0] if len(ids) == 1 else "lote:" + hashlib.sha256(
            json.dumps(ids, ensure_ascii=False, separators=(",", ":")).encode()).hexdigest()
        evento = dict(next(iter(unicos.values())))
        evento.update(event_id=identificador, text="\n\n".join(e["text"] for e in unicos.values()))
        lote.update(estado="procesando", evento=evento)
        self.guardar(lote)
        return lote

    async def preparar(self, identificador: str, campos: dict) -> dict:
        """Selecciona únicamente consecutivos compatibles según su recepción Redis original."""
        lote = self.recuperar()
        if lote is None:
            lote = {"version": 1, "estado": "agrupando", "intentos": int(campos.get("intentos") or 0),
                    "ajustes": dict(self.ajustes),
                    "miembros": [{"id": identificador, "campos": campos}]}
            self.guardar(lote)
        if lote["estado"] != "agrupando":
            return lote
        ajustes = lote["ajustes"]
        primero = Evento(**json.loads(lote["miembros"][0]["campos"]["evento"]))
        inicio = int(lote["miembros"][0]["id"].split("-")[0])
        while len(lote["miembros"]) < 100:
            ultimo = lote["miembros"][-1]["id"]
            limite = min(inicio + ajustes["segundos_maximos"] * 1000,
                         int(ultimo.split("-")[0]) + ajustes["segundos_silencio"] * 1000)
            siguientes = self.redis.xrange(self.cola, min="(" + ultimo, max="+", count=1)
            if not siguientes:
                segundos, micros = self.redis.time()
                restante = limite - (segundos * 1000 + micros / 1000)
                if restante <= 0:
                    break
                # Nunca BLOCK en el hilo del bucle: Telegram y señales siguen vivos.
                await asyncio.sleep(min(restante / 1000, .05))
                continue
            siguiente_id, siguientes_campos = siguientes[0]
            try:
                siguiente = Evento(**json.loads(siguientes_campos["evento"]))
            except (ValueError, TypeError, KeyError):
                break
            if (int(siguiente_id.split("-")[0]) > limite
                    or int(siguientes_campos.get("intentos") or 0)
                    or not self.compatible(primero, siguiente)):
                break
            # Los controles deben existir en un mensaje original, no surgir de
            # concatenar fragmentos. Reproducir la misma deduplicación del cierre.
            textos = {}
            for miembro in lote["miembros"]:
                original = json.loads(miembro["campos"]["evento"])
                textos.setdefault(original["event_id"], original["text"])
            textos.setdefault(siguiente.event_id, siguiente.text)
            if _clasificar_comando_handoff("\n\n".join(textos.values())):
                break
            lote["miembros"].append({"id": siguiente_id, "campos": siguientes_campos})
            # El script valida ANTES de reservar: un pendiente antiguo se reclama,
            # no se sustituye por el siguiente nuevo. Reserva y manifiesto son atómicos.
            agregado = self.redis.eval(_INCORPORAR, 2, self.cola, self.clave,
                                      self.grupo, self.consumidor, siguiente_id,
                                      json.dumps(lote, ensure_ascii=False))
            if not agregado:
                lote["miembros"].pop()
                break
            await asyncio.sleep(0)  # ceder también durante un backlog grande
        return self._cerrar(lote)
