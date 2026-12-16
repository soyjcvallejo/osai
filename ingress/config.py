"""Lectura validada de parámetros operativos propios de OSai."""

from pathlib import Path
import os

import yaml


class ConfiguracionInvalida(ValueError):
    """La configuración OSai falta o contiene valores incompatibles."""


def cargar_handoff_ttl(ruta: str | Path | None = None) -> int:
    """Devuelve en segundos el plazo de handoff declarado en el YAML OSai."""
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
    handoff = datos.get("handoff")
    if not isinstance(handoff, dict):
        raise ConfiguracionInvalida("falta la sección `handoff` en la configuración OSai")

    minutos = handoff.get("minutos_sin_respuesta_humana")
    if isinstance(minutos, bool) or not isinstance(minutos, int) or minutos <= 0:
        raise ConfiguracionInvalida(
            "handoff.minutos_sin_respuesta_humana debe ser un entero mayor que cero"
        )
    return minutos * 60
