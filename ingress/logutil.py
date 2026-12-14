"""
═══════════════════════════════════════════════════════════════════════════════
 OSai — REGISTRO (logs) CON SEGUIMIENTO Y PROTECCIÓN DE SECRETOS
═══════════════════════════════════════════════════════════════════════════════

QUÉ HACE ESTE ARCHIVO
  Deja el "registro de actividad" del programa listo para usar, con dos mejoras
  sobre el registro normal de Python:

    1. SEGUIMIENTO POR TURNO — cada línea lleva entre corchetes el identificador del
       mensaje que se está atendiendo. Así, un solo comando reconstruye la historia
       completa de una conversación, aunque haya pasado por varios programas.

    2. PROTECCIÓN DE SECRETOS — cualquier valor sensible (claves, tokens) que se
       colara en un mensaje de registro sale tapado como «redactado».

───────────────────────────────────────────────────────────────────────────────
 POR QUÉ HACEN FALTA LAS DOS COSAS
───────────────────────────────────────────────────────────────────────────────

 SEGUIMIENTO
   Un mensaje de un cliente pasa por tres programas distintos: el portero, el worker
   y el agente. Cada uno escribe su propio registro. Sin un identificador común,
   averiguar qué pasó con UN mensaje concreto es buscar a ciegas en tres sitios.

   Con el identificador, esto funciona:

       docker logs hermes-osai-worker 2>&1 | grep cc489602-fe7d-4c8f-bc06-38a09d0eb199

   …y te devuelve todo lo que le ocurrió a ese mensaje, en orden.

 PROTECCIÓN DE SECRETOS
   Esto no es una precaución teórica. Ya pasó una vez en este proyecto: la librería
   `httpx` registra cada llamada web a nivel informativo, incluida la dirección
   completa. La dirección de la API de Telegram lleva el token del bot DENTRO, así
   que el token acabó escrito en el registro en texto claro.

   Aquí, además de silenciar esas librerías, el formateador tapa cualquier valor de
   las variables de entorno cuyo nombre suene a secreto. Y lo hace ANTES de que el
   texto se escriba: da igual de dónde venga, si está en la lista, sale tapado.

   Esto es lo que permite subir el nivel de detalle a DEBUG sin miedo. La red de
   seguridad está puesta.

───────────────────────────────────────────────────────────────────────────────
 CÓMO SE USA
───────────────────────────────────────────────────────────────────────────────

    from logutil import configurar, turno

    configurar()                 # una sola vez, al arrancar el programa

    with turno("evt_abc123"):    # alrededor de cada trabajo
        log.info("algo que pasó")
        # →  2026-12-12 22:34:41 INFO    [evt_abc123] osai.worker: algo que pasó

    log.info("fuera de un turno")
        # →  2026-12-12 22:34:41 INFO    [-] osai.worker: fuera de un turno
"""

from __future__ import annotations

import contextvars   # para guardar "en qué turno estamos" sin usar variables globales
import logging
import os
import sys


# ═══════════════════════════════════════════════════════════════════════════════
#  DÓNDE GUARDAMOS "EN QUÉ TURNO ESTAMOS"
# ═══════════════════════════════════════════════════════════════════════════════

# Un `ContextVar` es una cajita donde guardar un valor que puede ser distinto para
# cada tarea en curso. Es la alternativa correcta a una variable global.
#
# ¿Por qué importa? Porque un worker podría estar atendiendo varios turnos a la vez.
# Con una variable global, las líneas de registro de uno y otro se mezclarían y no
# sabrías a cuál pertenece cada una. Con un ContextVar, cada tarea ve el suyo.
#
# El valor por defecto es "-", que significa "esta línea no pertenece a ningún turno".
_event_id: contextvars.ContextVar[str] = contextvars.ContextVar("event_id", default="-")


# Nombres de variables de entorno cuyo VALOR nunca debe llegar a un registro.
# Se busca por trozos: cualquier variable que contenga "token" (como
# TELEGRAM_BOT_TOKEN) entra automáticamente. Así, si mañana se añade otra clave,
# queda protegida sin tocar este archivo.
_FRAGMENTOS_SECRETOS = ("token", "secret", "authorization", "api_key", "apikey",
                        "password", "passwd", "cookie")

# Por debajo de esta longitud no se tapa nada. ¿Por qué? Porque si una variable
# tuviera un valor corto y común (por ejemplo "1" o "bo"), taparlo destrozaría el
# texto: cada "1" en un registro se convertiría en «redactado». Los secretos de
# verdad son largos.
_MIN_LARGO = 12

# Librerías que escriben demasiado, o que escriben cosas peligrosas.
# A DEBUG cuentan cada petición web con la dirección completa. Como la dirección de
# Telegram lleva el token dentro, eso es precisamente lo que no queremos. Se quedan
# en WARNING ("solo avísame si algo va mal").
_CHARLATANAS = ("httpx", "httpcore", "urllib3", "websockets", "multipart")


# ═══════════════════════════════════════════════════════════════════════════════
#  MARCAR EN QUÉ TURNO ESTAMOS
# ═══════════════════════════════════════════════════════════════════════════════


class turno:
    """Marca todas las líneas de registro que se escriban dentro como de un turno.

    Se usa con la palabra `with`, que en Python significa "haz esto mientras dura este
    bloque y deshazlo al salir":

        with turno("evt_abc123"):
            log.info("procesando")     # ← lleva [evt_abc123]
        log.info("fuera")              # ← vuelve a llevar [-]

    Al salir del bloque se restaura automáticamente el valor anterior, aunque el
    bloque falle con un error. Esa es la ventaja de usar `with` en vez de poner y
    quitar el valor a mano: no se te puede olvidar deshacerlo.
    """

    def __init__(self, event_id: str | None) -> None:
        # Si nos pasan None o una cadena vacía, usamos "-".
        self.event_id = (event_id or "-").strip() or "-"
        # Aquí guardaremos el valor anterior para poder restaurarlo al salir.
        self._tok = None

    def __enter__(self) -> "turno":
        """Se ejecuta al ENTRAR en el bloque `with`."""
        self._tok = _event_id.set(self.event_id)
        return self

    def __exit__(self, *_exc) -> bool:
        """Se ejecuta al SALIR del bloque `with`, haya ido bien o mal."""
        if self._tok is not None:
            _event_id.reset(self._tok)   # restauramos el valor que había antes
        return False   # False = "no he gestionado el error, que siga su curso"


# ═══════════════════════════════════════════════════════════════════════════════
#  PROTECCIÓN DE SECRETOS
# ═══════════════════════════════════════════════════════════════════════════════


def _valores_secretos() -> list[str]:
    """Recoge los valores de entorno que hay que tapar en los registros.

    Se llama UNA sola vez, al configurar. Si se llamara en cada línea, estaríamos
    leyendo el entorno constantemente sin necesidad.

    Devuelve la lista ordenada de más largo a más corto. El orden importa: si un
    secreto contuviera a otro dentro, hay que tapar primero el grande, o al sustituir
    el pequeño romperíamos el grande y quedaría un trozo a la vista.
    """
    vistos, valores = set(), []
    for nombre, valor in os.environ.items():
        # ¿El nombre de esta variable suena a secreto?
        if not any(f in nombre.lower() for f in _FRAGMENTOS_SECRETOS):
            continue
        valor = (valor or "").strip()
        # Descartamos los vacíos y los demasiado cortos (ver _MIN_LARGO).
        if len(valor) >= _MIN_LARGO and valor not in vistos:
            vistos.add(valor)
            valores.append(valor)
    return sorted(valores, key=len, reverse=True)


class FormatoSeguro(logging.Formatter):
    """Da formato a cada línea y, de paso, tapa cualquier secreto que aparezca.

    Un "Formatter" es el encargado de convertir un aviso interno de Python en la línea
    de texto que acabas leyendo. Al heredar del normal y añadir dos cosas, conseguimos
    el seguimiento y la protección sin cambiar nada más del programa.
    """

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        # Leemos la lista de secretos una vez, al crear el formateador.
        self._secretos = _valores_secretos()

    def format(self, record: logging.LogRecord) -> str:
        """Construye la línea final de registro."""
        # 1) Añadimos el turno en curso, para que la plantilla pueda mostrarlo.
        record.event_id = _event_id.get()

        # 2) Pedimos la línea al formateador normal de Python.
        texto = super().format(record)

        # 3) Y la repasamos buscando secretos.
        #    Esto cubre también los "tracebacks" (los informes de error con toda la
        #    cadena de llamadas), que es justo donde más fácil se cuela un secreto y
        #    donde nadie piensa en mirar.
        for valor in self._secretos:
            if valor in texto:
                texto = texto.replace(valor, "«redactado»")
        return texto


# La plantilla de cada línea:
#   2026-12-12 22:34:41  INFO     [evt_abc123]  osai.worker:  el mensaje
#   └── fecha y hora ──┘ └nivel┘  └─ turno ──┘  └quién escribe┘ └─ qué pasa ─┘
FORMATO = "%(asctime)s %(levelname)-7s [%(event_id)s] %(name)s: %(message)s"
FECHA = "%Y-%m-%d %H:%M:%S"


# ═══════════════════════════════════════════════════════════════════════════════
#  CONFIGURACIÓN
# ═══════════════════════════════════════════════════════════════════════════════


def configurar(nivel: str | None = None) -> str:
    """Deja el registro listo para funcionar. Devuelve el nivel que quedó activo.

    NIVELES, de menos a más detalle:
        WARNING  solo problemas
        INFO     lo normal: qué mensajes llegan, qué se acepta, qué se ignora  ← por defecto
        DEBUG    TODO, al detalle. Útil para investigar, ruidoso para el día a día

    Se puede cambiar sin tocar el código, con la variable de entorno `LOG_LEVEL`.
    """
    efectivo = (nivel or os.getenv("LOG_LEVEL", "INFO")).strip().upper() or "INFO"

    # Empezamos de cero: quitamos cualquier configuración previa para no duplicar
    # líneas. Sin esto, si el módulo se importara dos veces, cada mensaje saldría dos veces.
    raiz = logging.getLogger()
    raiz.setLevel(efectivo)
    for manejador in list(raiz.handlers):
        raiz.removeHandler(manejador)

    # `sys.stdout` es la salida estándar: lo que sale por pantalla. Es lo correcto en
    # contenedores, porque Docker recoge esa salida y la guarda él. Escribir a un
    # archivo propio dentro del contenedor sería peor: el archivo desaparecería al
    # recrear el contenedor, justo cuando más falta hace tener el histórico.
    salida = logging.StreamHandler(sys.stdout)
    salida.setFormatter(FormatoSeguro(FORMATO, datefmt=FECHA))
    raiz.addHandler(salida)

    # Las librerías charlatanas se quedan en WARNING aunque el nivel general sea DEBUG.
    for nombre in _CHARLATANAS:
        logging.getLogger(nombre).setLevel(logging.WARNING)

    logging.getLogger("osai").info("registro configurado a nivel %s", efectivo)

    if efectivo == "DEBUG":
        logging.getLogger("osai").warning(
            "nivel DEBUG activo: el redactado de secretos está protegiendo los valores "
            "del entorno, pero revisa lo que se registre igualmente"
        )
    return efectivo
