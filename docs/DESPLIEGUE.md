# Despliegue paso a paso

Cómo poner esto en marcha desde cero en un servidor Linux.

Está escrito para poder seguirlo sin ser experto en Docker. Si algo no cuadra con tu
servidor, la explicación de qué hace cada comando está justo debajo.

---

## Antes de empezar

**Qué necesitas:**

- Un servidor Linux con Docker y Docker Compose instalados. Sirve uno modesto: con
  4 núcleos y 8 GB de memoria va sobrado.
- Un dominio o subdominio apuntando a la IP del servidor, para el webhook.
- Una cuenta en Zernio con el canal de WhatsApp conectado.
- Una clave de OpenRouter (o del proveedor de modelos que prefieras).
- Un bot de Telegram, si quieres recibir los avisos de derivación.

**Qué vas a montar:** cuatro contenedores que ocupan poco más de 5 GB de memoria
entre todos, y que caben en unos 2 GB de disco.

---

## Paso 1 — Traer el proyecto

```bash
git clone <este-repositorio> osai
cd osai
```

---

## Paso 2 — Configurar los secretos

El proyecto usa **dos** archivos de entorno, y conviene entender por qué:

- **`.env`** (raíz) → solo lo que Docker necesita para arrancar: el UID y el GID del
  usuario del sistema.
- **`data/.env`** → los secretos de verdad: claves de API, tokens.

```bash
cp .env.example      .env         # UID y GID
cp data/.env.example data/.env    # claves y tokens
nano data/.env                    # rellena los valores
chmod 600 data/.env               # que solo tu usuario pueda leerlo
```

Rellena estos valores:

| Variable | De dónde sale |
|---|---|
| `API_SERVER_KEY` | Invéntatela: `openssl rand -hex 32`. Es la contraseña interna entre el portero y el agente |
| `OPENROUTER_API_KEY` | De tu cuenta de OpenRouter |
| `ZERNIO_API_KEY` | Del panel de Zernio, sección API |
| `ZERNIO_V2_SECRET` | Te lo da Zernio al crear el webhook. **Empieza por `whsec_`** |
| `TELEGRAM_BOT_TOKEN` | Te lo da el bot @BotFather de Telegram |
| `TELEGRAM_HOME_CHANNEL` | El chat donde quieres los avisos |
| `HERMES_UID` / `HERMES_GID` | Los sacas con `id -u` y `id -g` (van en `.env`, no en `data/.env`) |

El plazo del handoff ya no se configura en `data/.env`: va en `data/osai-config.yaml`,
que se prepara en el paso siguiente. Si tu instalación conserva `HANDOFF_TTL_SECONDS`
en `data/.env`, elimínalo; el programa lo ignora y avisa al iniciar.

> **El error que ya cometimos una vez:** escribir `whse_` en vez de `whsec_` (sin la
> `c`). El sistema arranca sin quejarse, pero **todas** las entregas fallan con
> error 401 y el registro no da ninguna pista. Si algo no entra, mira esto primero.

---

## Paso 3 — Traer la configuración del agente

```bash
cp data/config.yaml.example data/config.yaml
cp data/osai-config.yaml.example data/osai-config.yaml
cp data/SOUL.md.example     data/SOUL.md
```

- **`config.yaml`** decide qué herramientas tiene el agente en cada canal. Viene ya
  configurado de forma segura: el agente de WhatsApp no tiene terminal, ni navegador,
  ni acceso a archivos. **Léelo**: es la defensa principal del sistema.
- **`osai-config.yaml`** reúne ajustes operativos propios de OSai, separados de Hermes.
  Por ahora contiene el plazo del handoff: `handoff.minutos_sin_respuesta_humana`,
  expresado en minutos. El ejemplo usa 120. No pongas secretos aquí.
- **`SOUL.md`** es la personalidad del agente. Ajústalo a tu negocio: cómo se llama,
  cómo habla, qué sabe hacer y qué no. La plantilla trae los huecos marcados con
  «comillas angulares».

> **Las plantillas son documentos, no código.** Léelas antes de rellenarlas: cada
> variable lleva explicado qué es, dónde se obtiene y por qué importa.

---

## Paso 4 — Preparar la red y el punto de entrada

Si ya tienes Traefik funcionando en el servidor (por ejemplo, gestionando otros
servicios), solo hay que asegurarse de que existe la red compartida:

```bash
docker network create inverseproxy_shared
```

Si no lo tienes, no pasa nada: arranca igual, y podrás probarlo en local por HTTP.
Para producción necesitarás HTTPS, porque Zernio no entrega por HTTP sin cifrar.

En `docker-compose.yml`, ajusta el dominio en las etiquetas de Traefik:

```yaml
- "traefik.http.routers.osai-webhooks.rule=Host(`tu-dominio.com`)"
```

---

## Paso 4b — Crear el directorio de Redis con el dueño correcto

**Esto hay que hacerlo antes del primer arranque.** El contenedor de Redis corre
deliberadamente **sin privilegios y sin capacidades** (a diferencia del `redis` oficial, que
arranca como root para poder `chown` su propio directorio). A cambio, `redis-data/` tiene que
existir ya con el dueño correcto:

```bash
mkdir -p redis-data
sudo chown -R "$(id -u):$(id -g)" redis-data
```

Si te lo saltas, Docker creará el directorio como `root` y Redis **no podrá escribir en él**.
No pasa nada raro ni silencioso: con `--wait`, el despliegue se corta en el acto y `docker
compose ps` muestra el contenedor sin llegar a `healthy`.

La ventaja de tenerlo así es que `redis-data/` te pertenece y se puede gestionar sin `sudo`
ni contenedores de por medio.

---

## Paso 5 — Arrancar

```bash
docker compose up -d --build --wait
```

La primera vez tarda un par de minutos: descarga la imagen de Hermes (es grande) y
construye la del portero.

`--wait` bloquea hasta que los cuatro servicios están **sanos** —los cuatro declaran
su comprobación de salud en el `docker-compose.yml`— y sale con error si alguno no
llega. Así no hay que acordarse de comprobar a mano que arrancó de verdad.

Comprueba el resultado:

```bash
docker compose ps
```

Deberías ver los cuatro en `healthy`:

```
hermes-osai           Up (healthy)
hermes-osai-ingress   Up (healthy)
hermes-osai-worker    Up (healthy)
hermes-osai-redis     Up (healthy)
```

Si el worker no aparece como `healthy` en el primer minuto, dale tiempo: el
healthcheck revisa que haya dejado su «pulsera de latido».

---

## Paso 6 — Comprobar que está vivo

```bash
curl https://tu-dominio.com/health
```

Debe responder:

```json
{"ok": true, "api": "zernio-v2", "redis": true, "secreto_configurado": true}
```

Si `secreto_configurado` sale `false`, el `ZERNIO_V2_SECRET` está mal: o falta, o no
empieza por `whsec_`, o lo que sigue no es base64 válido. Es el fallo número uno.

---

## Paso 7 — Conectar Zernio

En el panel de Zernio, crea un webhook con:

- **Dirección:** `https://tu-dominio.com/webhooks/zernio`
- **Versión del contenido:** 2

Al crearlo, Zernio te dará el `ZERNIO_V2_SECRET`. Cópialo al `.env` y reinicia:

```bash
docker compose up -d
```

---

## Paso 8 — La primera prueba real

Escríbete desde un teléfono al número de WhatsApp conectado. Deberías ver, en el
registro, el recorrido completo:

```bash
docker logs -f hermes-osai-ingress
```

```
aceptado | WhatsApp · +591 7xxxxxxx · Tu Nombre | sesión wa:5917xxxxxxx | encolado
```

Y en el del worker:

```bash
docker logs -f hermes-osai-worker
```

```
procesando turno | WhatsApp · +591 7xxxxxxx · Tu Nombre | wa:5917xxxxxxx
turno hecho en 6.3s | WhatsApp · +591 7xxxxxxx · Tu Nombre
```

Si el mensaje aparece en el portero pero no en el worker, mira si Redis está bien.
Si aparece en los dos pero no llega la respuesta al teléfono, el problema está en el
envío por Zernio (revisa `ZERNIO_API_KEY`).

---

## Operación del día a día

### Ver qué está pasando

```bash
# Seguir un mensaje concreto por todos los programas
docker logs hermes-osai-ingress 2>&1 | grep <identificador>
docker logs hermes-osai-worker  2>&1 | grep <identificador>
```

El identificador aparece entre corchetes al principio de cada línea.

### Ver los mensajes que no se pudieron contestar

```bash
docker exec hermes-osai-redis redis-cli xrange osai:trabajos:fallidos - +
```

Cada entrada dice de qué cliente era, por qué falló y cuándo. **Cuando entra algo
aquí, te avisa solo por Telegram.**

### Cuántos trabajos hay pendientes

```bash
docker exec hermes-osai-redis redis-cli xlen osai:trabajos
```

---

## Copias de seguridad

Lo único que no se puede recuperar de un repositorio es la carpeta `data/`:

```bash
tar czf osai-respaldo-$(date +%Y%m%d).tar.gz data/
```

Contiene las conversaciones, la memoria del agente y tus secretos. **Guárdala en un
sitio cifrado**, nunca en un repositorio.

---

## Actualizar el sistema

```bash
git pull
docker compose up -d --build --wait
```

Los mensajes que estén en la cola **no se pierden**: esperan a que el worker vuelva.

*(Si el repositorio vive en este mismo servidor, `git pull` solo hace falta cuando
traes cambios desde otro sitio. Si trabajas directamente aquí, basta con el
`docker compose`.)*

---

## Si algo va mal

| Síntoma | Causa probable |
|---|---|
| Todo responde `401` | El `ZERNIO_V2_SECRET` está mal (¿le falta la `c` a `whsec_`?) |
| El portero recibe pero el worker no procesa | Redis caído: `docker compose ps` |
| El agente no contesta nunca | El `API_SERVER_KEY` no coincide entre contenedores |
| Los mensajes van a la cola de fallidos | Mira el aviso de Telegram: allí está el motivo exacto |
| El worker no está `healthy` | El latido no se renueva: mira sus registros |
| Nada entra | ¿El webhook de Zernio apunta al dominio correcto y con la versión 2? |

Para investigar a fondo, sube el detalle del registro a `DEBUG` en `data/.env`:

```
LOG_LEVEL=DEBUG
```

Es seguro: los secretos salen tapados automáticamente. Recuerda bajarlo después,
porque es muy ruidoso.

Si el problema es la firma y quieres ver por qué, enciende además:

```
DIAG_FIRMA=1
```

Eso vuelca toda la información de comparación de firmas. **Apágalo cuando termines.**


## Migración de presentación: variables y saludo por inactividad

Antes de reconstruir ingress y worker, respaldar el YAML operativo fuera del repositorio,
con permisos restrictivos, y conservar su propietario y ACL al editarlo:

- Cambiar `horas_recordar_presentacion` por `dias_inactividad_para_saludar: 14`.
- En ambas plantillas, sustituir `<<AGENTE>>`, `<<CLIENTE>>` y `<<DESARROLLADOR>>`
  por `$nombre_agente`, `$empresa_cliente` y `$empresa_desarrolladora`.
- Mantener los valores de identidad y el resto de parámetros propios de la instalación.
- Validar la carga del YAML con el UID 10001 usando el cargador nuevo antes del despliegue.

El cargador rechaza variables desconocidas y el formato antiguo en el saludo seleccionado;
no mantiene dos sintaxis activas. El YAML real no está en Git ni debe sobrescribirse con la plantilla.
Los procesos cargan la configuración al arrancar, por lo que es necesario recrearlos.

Las marcas de presentación existentes conservan inicialmente su TTL anterior; el primer
mensaje entrante o saliente recibido antes de ese vencimiento las extiende a 14 días.
Si la marca anterior ya venció, habrá un nuevo saludo en la siguiente respuesta. No se
intenta reconstruir un último mensaje que la versión anterior no registraba como tal.
No vaciar Redis ni borrar conversaciones como parte de esta migración.


## Diagnóstico exclusivo de Zernio v2

El diagnóstico de firmas no carga secretos del contrato antiguo ni calcula algoritmos
alternativos. Con `DIAG_FIRMA=1` solo registra presencia de cabeceras Standard Webhooks,
tamaño del cuerpo y motivo del rechazo; no vuelca secretos, firmas ni payloads.
El prefijo `v1,` en `webhook-signature` pertenece al estándar de firma usado por la API v2
y no debe retirarse. Las rutas `/v1` de Hermes y OpenRouter no son APIs de Zernio.

## Indicador nativo de escritura (Zernio v2)

`escritura` en `data/osai-config.yaml` controla el indicador de WhatsApp:

```yaml
escritura:
  habilitado: false
  numeros_prueba: []
  segundos_renovacion: 10
```

- `habilitado`: activa el indicador. Ausente significa `false`, para no cambiar instalaciones existentes.
- `numeros_prueba`: teléfonos con código de país, sin `+`, entre comillas. Una lista no vacía restringe
  la función a esos contactos; `[]` la permite para todos si está habilitada. No publicar teléfonos reales.
- `segundos_renovacion`: intervalo operativo de 5 a 60 segundos; 10 es una elección de la aplicación,
  **no** una duración ni una frecuencia garantizada por Zernio. La visibilidad continua se verifica en el teléfono.

El worker activa el indicador cuando empieza a procesar un turno de WhatsApp, no mientras espera en cola.
Usa exclusivamente `POST /v2/conversations/{conversationId}/typing-indicators`, sin cuerpo JSON,
con timeout de 3 segundos y comprobación de `sent: true`. En WhatsApp también marca el entrante como leído.
Un HTTP 200 con `sent: false`, error de red o rechazo detiene las renovaciones, sin impedir responder.

La tarea de renovación se cancela y se espera antes de enviar la respuesta; también se limpia ante error
 o cancelación del turno. No se envía un comando de apagado: Zernio v2 no documenta tal operación.
No se garantiza que el indicador ya haya desaparecido visualmente antes de enviar. Tampoco se afirma
un TTL tomado de documentación v1. Ante handoff se detiene la renovación; si un humano toma el chat
mientras el modelo procesa, se omite su respuesta para no pisar la atención humana.

Fuentes: https://docs.zernio.com/v2/conversations/create-typing-indicator
 y https://zernio.com/openapi-v2.json . La prueba visual requiere un mensaje entrante real del contacto
permitido. La respuesta `sent: true` confirma aceptación del proveedor, no lo que muestra su pantalla.
