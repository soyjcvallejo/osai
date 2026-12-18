"""Carga y valida los ajustes propios de cada instalación de OSai."""

from pathlib import Path
from string import Template
import os
import math
import re
from typing import TypedDict

import yaml


class ConfiguracionInvalida(ValueError):
    """La configuración OSai falta o contiene valores incompatibles."""


class Presentacion(TypedDict):
    perfil: str
    url: str
    firma: str
    nombre_agente: str
    mensaje_inicial: str
    dias_inactividad_para_saludar: int


def _cargar_documento(ruta: str | Path | None = None) -> dict:
    """Lee el YAML común, sin imprimir sus valores, y valida su estructura raíz."""
    archivo = Path(ruta or os.getenv("OSAI_CONFIG_PATH", "/run/osai-config.yaml"))
    try:
        datos = yaml.safe_load(archivo.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise ConfiguracionInvalida(
            f"no existe el archivo de configuración OSai: {archivo}"
        ) from exc
    except (OSError, UnicodeError, yaml.YAMLError) as exc:
        raise ConfiguracionInvalida(f"no se pudo leer {archivo}: {exc}") from exc
    if not isinstance(datos, dict):
        raise ConfiguracionInvalida("la raíz del YAML OSai debe ser un objeto")
    return datos


def _texto_requerido(seccion: dict, clave: str, ruta_clave: str) -> str:
    """Obtiene texto no vacío para fallar al inicio con un error legible."""
    valor = seccion.get(clave)
    if not isinstance(valor, str) or not valor.strip():
        raise ConfiguracionInvalida(f"{ruta_clave} debe ser un texto no vacío")
    return valor.strip()


def cargar_handoff_ttl(ruta: str | Path | None = None) -> int:
    """Devuelve en segundos el plazo de handoff declarado en el YAML OSai."""
    datos = _cargar_documento(ruta)
    handoff = datos.get("handoff")
    if not isinstance(handoff, dict):
        raise ConfiguracionInvalida("falta la sección `handoff` en la configuración OSai")

    minutos = handoff.get("minutos_sin_respuesta_humana")
    if isinstance(minutos, bool) or not isinstance(minutos, int) or minutos <= 0:
        raise ConfiguracionInvalida(
            "handoff.minutos_sin_respuesta_humana debe ser un entero mayor que cero"
        )
    return minutos * 60


def cargar_presentacion(ruta: str | Path | None = None) -> Presentacion:
    """Carga enlace, saludo y firma, resolviendo variables de identidad del YAML."""
    datos = _cargar_documento(ruta)
    presentacion = datos.get("presentacion")
    if not isinstance(presentacion, dict):
        raise ConfiguracionInvalida("falta la sección `presentacion` en la configuración OSai")

    perfil = _texto_requerido(presentacion, "perfil_inicial", "presentacion.perfil_inicial")
    if perfil not in {"cliente", "open_support"}:
        raise ConfiguracionInvalida(
            "presentacion.perfil_inicial debe ser `cliente` o `open_support`"
        )
    url = _texto_requerido(presentacion, "url_inicial", "presentacion.url_inicial")
    if not url.startswith("https://"):
        raise ConfiguracionInvalida("presentacion.url_inicial debe comenzar con https://")
    dias = presentacion.get("dias_inactividad_para_saludar")
    if isinstance(dias, bool) or not isinstance(dias, int) or dias <= 0:
        raise ConfiguracionInvalida(
            "presentacion.dias_inactividad_para_saludar debe ser un entero mayor que cero"
        )
    firma = _texto_requerido(presentacion, "firma", "presentacion.firma")
    nombre = _texto_requerido(presentacion, "nombre_agente", "presentacion.nombre_agente")
    cliente = _texto_requerido(presentacion, "empresa_cliente", "presentacion.empresa_cliente")
    desarrollador = _texto_requerido(
        presentacion, "empresa_desarrolladora", "presentacion.empresa_desarrolladora"
    )
    plantilla_cliente = _texto_requerido(
        presentacion, "mensaje_inicial_cliente", "presentacion.mensaje_inicial_cliente"
    )
    plantilla_open_support = _texto_requerido(
        presentacion, "mensaje_inicial_open_support", "presentacion.mensaje_inicial_open_support"
    )

    plantilla = plantilla_cliente if perfil == "cliente" else plantilla_open_support
    if re.search(r"<<[^<>]+>>", plantilla):
        raise ConfiguracionInvalida(
            "usa variables con $ y el nombre de la clave YAML, no el formato <<...>>"
        )
    # Sustitución única: un valor insertado no se interpreta como otra variable.
    try:
        plantilla = Template(plantilla).substitute(
            nombre_agente=nombre,
            empresa_cliente=cliente,
            empresa_desarrolladora=desarrollador,
        )
    except (KeyError, ValueError) as exc:
        raise ConfiguracionInvalida(
            "la plantilla del saludo contiene una variable desconocida o inválida; "
            "usa $nombre_agente, $empresa_cliente o $empresa_desarrolladora "
            "y $$ para un signo $ literal"
        ) from exc

    return {
        "perfil": perfil,
        "url": url,
        "firma": firma,
        "nombre_agente": nombre,
        "mensaje_inicial": plantilla,
        "dias_inactividad_para_saludar": dias,
    }


def cargar_agrupacion(ruta: str | Path | None = None) -> dict:
    """Pausa reiniciable de textos: ausente queda apagada para no migrar sin permiso."""
    seccion = _cargar_documento(ruta).get("agrupacion", {})
    if not isinstance(seccion, dict):
        raise ConfiguracionInvalida("agrupacion debe ser un objeto")
    habilitado = seccion.get("habilitado", False)
    if not isinstance(habilitado, bool):
        raise ConfiguracionInvalida("agrupacion.habilitado debe ser true o false")
    resultado = {"habilitado": habilitado}
    for clave, defecto in (("segundos_silencio", 2.0), ("segundos_maximos", 10.0)):
        valor = seccion.get(clave, defecto)
        if (isinstance(valor, bool) or not isinstance(valor, (int, float))
                or not 0.05 <= valor <= 60 or not math.isfinite(valor)):
            raise ConfiguracionInvalida(f"agrupacion.{clave} debe estar entre 0.05 y 60 segundos")
        resultado[clave] = float(valor)
    if resultado["segundos_maximos"] < resultado["segundos_silencio"]:
        raise ConfiguracionInvalida("agrupacion.segundos_maximos debe ser >= segundos_silencio")
    return resultado


def cargar_escritura(ruta: str | Path | None = None) -> dict:
    """Ajustes del indicador nativo; ausente equivale a desactivado."""
    seccion = _cargar_documento(ruta).get("escritura", {})
    if not isinstance(seccion, dict):
        raise ConfiguracionInvalida("escritura debe ser un objeto")
    habilitado = seccion.get("habilitado", False)
    numeros = seccion.get("numeros_prueba", [])
    intervalo = seccion.get("segundos_renovacion", 10)
    if not isinstance(habilitado, bool):
        raise ConfiguracionInvalida("escritura.habilitado debe ser true o false")
    if not isinstance(numeros, list) or any(
        not isinstance(n, str) or not re.fullmatch(r"[0-9]{8,15}", n) for n in numeros
    ):
        raise ConfiguracionInvalida("escritura.numeros_prueba debe ser una lista de teléfonos entre comillas, solo dígitos con código de país")
    if isinstance(intervalo, bool) or not isinstance(intervalo, int) or not 5 <= intervalo <= 60:
        raise ConfiguracionInvalida("escritura.segundos_renovacion debe ser un entero entre 5 y 60")
    return {"habilitado": habilitado, "numeros_prueba": numeros, "segundos_renovacion": intervalo}
