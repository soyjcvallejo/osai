#!/usr/bin/env bash
# ═══════════════════════════════════════════════════════════════════════════════
#  desplegar.sh — poner en marcha la versión actual del repositorio
# ═══════════════════════════════════════════════════════════════════════════════
#
#  QUÉ HACE
#    Reconstruye los contenedores con el código que hay en este directorio y
#    comprueba que el servicio quedó vivo.
#
#  POR QUÉ ES TAN CORTO
#    El repositorio vive en este mismo servidor y este directorio ES producción.
#    No hay nada que copiar: el código que git tiene aquí es exactamente el que
#    se ejecuta. La versión que corre es, literalmente, `git rev-parse HEAD`.
#
#    Esto tiene una consecuencia que conviene tener presente: **cada cambio que
#    hagas aquí es un cambio en producción**. No hay red. Antes de tocar algo que
#    pueda romper, considera trabajar en una rama y probar desde ahí.
#
#  CÓMO SE USA
#
#    ./desplegar.sh                Reconstruye y verifica
#    ./desplegar.sh --estado       ¿Qué corre? ¿Hay cambios sin guardar?
#    ./desplegar.sh --seco         Muestra qué haría, sin tocar nada
#    ./desplegar.sh --reiniciar    Solo reinicia, sin reconstruir (rápido)
#    ./desplegar.sh --registros    Últimas líneas de registro de los contenedores
#
# ═══════════════════════════════════════════════════════════════════════════════

# Cinturón de seguridad del propio guion:
#   -e  detenerse si un comando falla, en vez de seguir y empeorar la situación
#   -u  avisar si se usa una variable sin definir
#   -o pipefail  un fallo dentro de una tubería cuenta como fallo
set -euo pipefail

cd "$(dirname "$0")"

# ── Configuración ────────────────────────────────────────────────────────────
SERVICIO="Herramientas OSai"
CONTENEDORES="hermes-osai hermes-osai-ingress hermes-osai-worker hermes-osai-redis"
URL_SALUD="http://localhost:8644/health"   # se consulta desde dentro del servidor

# ── Colores (se apagan solos si la salida no va a una terminal) ──────────────
if [ -t 1 ]; then
    ROJO=$'\033[0;31m'; VERDE=$'\033[0;32m'; AMBAR=$'\033[0;33m'
    AZUL=$'\033[0;34m'; GRIS=$'\033[0;90m'; NEGRITA=$'\033[1m'; FIN=$'\033[0m'
else
    ROJO=''; VERDE=''; AMBAR=''; AZUL=''; GRIS=''; NEGRITA=''; FIN=''
fi
ok()    { echo "  ${VERDE}✔${FIN} $*"; }
aviso() { echo "  ${AMBAR}!${FIN} $*"; }
error() { echo "  ${ROJO}✘${FIN} $*" >&2; }
info()  { echo "  ${GRIS}$*${FIN}"; }
titulo(){ echo; echo "${NEGRITA}${AZUL}$*${FIN}"; }


# ── ¿En qué estado está el repositorio? ──────────────────────────────────────
estado_git() {
    if ! git rev-parse --git-dir >/dev/null 2>&1; then
        echo "sin-repositorio"; return
    fi
    if [ -n "$(git status --porcelain)" ]; then
        echo "sucio"; else echo "limpio"
    fi
}


# ═══════════════════════════════════════════════════════════════════════════════
#  MODO --estado
# ═══════════════════════════════════════════════════════════════════════════════
mostrar_estado() {
    titulo "Versión en producción"

    if git rev-parse --git-dir >/dev/null 2>&1; then
        local commit rama fecha
        commit=$(git rev-parse HEAD)
        rama=$(git branch --show-current)
        fecha=$(git log -1 --format=%cd --date=format:'%Y-%m-%d %H:%M')
        printf "  %-16s %s\n" "commit"  "${commit:0:7}"
        printf "  %-16s %s\n" "rama"    "$rama"
        printf "  %-16s %s\n" "fecha"   "$fecha"
        printf "  %-16s %s\n" "resumen" "$(git log -1 --pretty=%s)"
        echo
        case "$(estado_git)" in
            limpio) ok "Sin cambios sin guardar." ;;
            sucio)
                aviso "Hay cambios SIN GUARDAR. Lo que corre no está en ningún commit."
                git status --short | sed 's/^/      /'
                ;;
        esac
        echo
        info "Últimos commits:"
        git log -5 --oneline | sed 's/^/      /'
    else
        aviso "Este directorio no es un repositorio git."
    fi

    titulo "Contenedores"
    for c in $CONTENEDORES; do
        local linea
        linea=$(docker ps -a --filter "name=^${c}$" --format '{{.Status}}' 2>/dev/null || true)
        if [ -z "$linea" ]; then
            printf "  %-24s %s\n" "$c" "${ROJO}no existe${FIN}"
        elif echo "$linea" | grep -q '^Up'; then
            printf "  %-24s %s\n" "$c" "${VERDE}${linea}${FIN}"
        else
            printf "  %-24s %s\n" "$c" "${ROJO}${linea}${FIN}"
        fi
    done

    titulo "Salud del servicio"
    local salud
    if salud=$(docker exec hermes-osai-ingress python -c "
import urllib.request, sys
try:
    print(urllib.request.urlopen('http://localhost:8000/health', timeout=10).read().decode())
except Exception as e:
    sys.exit(1)
" 2>/dev/null); then
        ok "Responde: $salud"
    else
        aviso "No responde el chequeo interno. Revisa con: ./desplegar.sh --registros"
    fi
}


# ═══════════════════════════════════════════════════════════════════════════════
#  MODO PRINCIPAL
# ═══════════════════════════════════════════════════════════════════════════════
desplegar() {
    local seco="$1" solo_reiniciar="$2"

    titulo "1 · Estado del repositorio"
    if git rev-parse --git-dir >/dev/null 2>&1; then
        printf "  %-16s %s\n" "commit" "${NEGRITA}$(git rev-parse --short HEAD)${FIN}"
        printf "  %-16s %s\n" "resumen" "$(git log -1 --pretty=%s)"
        if [ "$(estado_git)" = "sucio" ]; then
            echo
            aviso "Hay cambios sin guardar."
            info "Se desplegarán igualmente, pero la versión que corra no"
            info "corresponderá a ningún commit. Guárdalos cuando puedas:"
            echo
            git status --short | sed 's/^/      /'
            echo
        else
            ok "Todo guardado en git."
        fi
    else
        aviso "Este directorio no es un repositorio git. Sigo de todos modos."
    fi

    if [ "$seco" -eq 1 ]; then
        titulo "Simulación (--seco)"
        if [ "$solo_reiniciar" -eq 1 ]; then
            info "Reiniciaría los contenedores, sin reconstruir."
        else
            info "Reconstruiría los contenedores desde el código de este directorio."
        fi
        info "No se ha tocado nada. Quita --seco para hacerlo de verdad."
        return 0
    fi

    if [ "$solo_reiniciar" -eq 1 ]; then
        titulo "2 · Reiniciando (sin reconstruir)"
        docker compose restart
    else
        titulo "2 · Reconstruyendo los contenedores"
        info "Esto tarda un par de minutos..."
        docker compose up -d --build
    fi

    titulo "3 · Esperando a que arranquen"
    sleep 12
    docker compose ps

    titulo "4 · Comprobando el servicio"
    local intento salud
    salud=""
    for intento in 1 2 3 4 5; do
        if salud=$(docker exec hermes-osai-ingress python -c "
import urllib.request
print(urllib.request.urlopen('http://localhost:8000/health', timeout=10).read().decode())
" 2>/dev/null); then
            break
        fi
        info "Intento $intento sin respuesta; esperando..."
        sleep 8
    done

    echo
    if [ -n "$salud" ]; then
        ok "El servicio responde: $salud"
        titulo "Listo"
        ok "Producción corre ${NEGRITA}$(git rev-parse --short HEAD 2>/dev/null || echo '?')${FIN}"
    else
        error "El servicio NO responde."
        info "Mira qué está pasando con:  ./desplegar.sh --registros"
        info "O vuelve atrás con:         git checkout <commit-anterior> && ./desplegar.sh"
        exit 1
    fi
}


# ═══════════════════════════════════════════════════════════════════════════════
#  MODO --registros
# ═══════════════════════════════════════════════════════════════════════════════
mostrar_registros() {
    titulo "Últimas 40 líneas de cada contenedor"
    for c in hermes-osai-ingress hermes-osai-worker hermes-osai; do
        echo
        echo "${NEGRITA}── $c ──${FIN}"
        docker logs --tail 40 "$c" 2>&1 | sed 's/^/  /' || aviso "sin registros"
    done
    echo
    info "Para seguir un turno concreto entre contenedores:"
    info "  docker logs hermes-osai-ingress 2>&1 | grep <event_id>"
    info "  docker logs hermes-osai-worker  2>&1 | grep <event_id>"
    titulo "Cola de trabajo"
    docker exec hermes-osai-redis redis-cli xlen osai:trabajos 2>/dev/null \
        | sed 's/^/  trabajos en cola: /' || info "  (redis no responde)"
}


# ═══════════════════════════════════════════════════════════════════════════════
#  Punto de entrada
# ═══════════════════════════════════════════════════════════════════════════════

case "${1:-}" in
    -h|--ayuda|--help)
        sed -n '2,27p' "$0" | sed 's/^# \{0,1\}//'
        ;;
    --estado|--status) mostrar_estado ;;
    --registros|--logs) mostrar_registros ;;
    --seco|--dry-run)   desplegar 1 0 ;;
    --reiniciar)        desplegar 0 1 ;;
    "")                 desplegar 0 0 ;;
    *) error "Opción desconocida: $1"; info "Prueba: ./desplegar.sh --ayuda"; exit 1 ;;
esac
