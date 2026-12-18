# Arquitectura

El diseño completo, con el porqué de cada pieza.

---

## 1. Vista general

```
        WhatsApp
            │
            ▼
     ┌─────────────┐
     │   ZERNIO    │   Servicio externo que conecta con las redes de mensajería.
     └─────────────┘   Nos avisa de cada mensaje llamando a una dirección web
            │          ("webhook") y recibe las respuestas por su API.
            │  POST https://tu-dominio/webhooks/zernio
            │  (firmado con HMAC-SHA256)
            ▼
     ┌─────────────┐
     │   TRAEFIK   │   Puerta de entrada. Gestiona los certificados HTTPS
     └─────────────┘   automáticamente y reparte las peticiones.
            │
            ▼
 ┌──────────────────────┐
 │  INGRESS (portero)   │   FastAPI · contenedor hermes-osai-ingress
 │                      │
 │  Valida · deduplica  │   Comprueba la firma, descarta repetidos,
 │  · encola · responde │   apunta el trabajo y contesta «recibido».
 └──────────────────────┘   Tarda menos de un segundo.
            │
            │  XADD osai:trabajos
            ▼
     ┌─────────────┐
     │    REDIS    │   Cola persistente (Redis Streams).
     └─────────────┘   El mensaje está a salvo aquí aunque todo lo demás se caiga.
            │
            │  XREADGROUP
            ▼
 ┌──────────────────────┐
 │   WORKER             │   El que hace el trabajo · contenedor hermes-osai-worker
 │                      │
 │  Saca de la cola     │   Pide la respuesta al agente, la manda al cliente,
 │  · pide · responde   │   y confirma el trabajo. Si falla, reintenta.
 └──────────────────────┘
            │
            │  POST /v1/runs  (y luego consulta hasta que termina)
            ▼
 ┌──────────────────────┐
 │   AGENTE (Hermes)    │   contenedor hermes-osai
 │                      │
 │  Personalidad:       │   · data/SOUL.md     → quién es y cómo habla
 │  Skills del negocio  │   · skills/          → procedimientos del negocio
 │  Memoria             │   · memoria          → recuerda entre conversaciones
 │                      │
 │  SIN terminal, SIN navegador, SIN archivos
 └──────────────────────┘
            │
            │  POST /v2/messages
            ▼
        Zernio ──▶ WhatsApp ──▶ El cliente recibe la respuesta
```

---

## 2. El recorrido de un mensaje, en detalle

### Paso 1 — Zernio avisa al portero

Llega una petición `POST /webhooks/zernio` con el mensaje en formato JSON. El portero
la recibe en la función `zernio_webhook()` de `ingress/main.py`.

Lo primero que hace es leer el cuerpo **en bruto** (los bytes tal como llegaron) y
guardarlos. Esto es imprescindible para el paso siguiente: si interpretáramos el JSON
antes de validar la firma, el texto podría cambiar y la firma ya no cuadraría.

### Paso 2 — Se comprueba la firma

El servicio firmante y nosotros compartimos un secreto. Con él, Zernio calcula:

```
sello = base64( HMAC-SHA256( secreto, "identificador.hora.cuerpoDelMensaje" ) )
```

y lo envía en la cabecera `webhook-signature`. Nosotros repetimos el cálculo con
nuestro secreto y comparamos.

Tres detalles importantes:

- **Se compara con `hmac.compare_digest`**, que tarda sempre lo mismo. Una
  comparación normal tardaría un poco más cuanto más se parecieran los textos, y ese
  suspiro permitiría ir adivinando el sello carácter a carácter.
- **Se calcula sobre los bytes originales**, no sobre el texto ya interpretado.
- **No se rechaza por «hora vieja»**, aunque parezca lo lógico. Zernio reintenta las
  entregas hasta ~51 horas conservando la hora original, así que rechazar por
  antigüedad rompería entregas legítimas. Lo que impide procesar dos veces el mismo
  mensaje es el dedupe del paso siguiente.

Si la firma no cuadra, se responde `401` y no se hace nada más.

### Paso 3 — Las seis comprobaciones

En orden, porque el orden importa: primero lo falso, luego lo ilegible, luego lo que
no interesa, y solo al final el trabajo real.

| # | Comprobación | Si falla |
|---|---|---|
| 1 | ¿La firma es válida? | `401` |
| 2 | ¿Se entiende el contenido? | `400` |
| 3 | ¿Es un mensaje recibido? (y no un comentario o una reseña) | `200`, se ignora |
| 4 | ¿Es repetido? | `200`, se ignora |
| 5 | ¿Lo atiende una persona? | `200`, no nos metemos |
| 6 | ¿Trae texto y va en la dirección correcta? | `200`, se ignora |

Se responde `200` (y no un error) cuando simplemente no nos interesa, para que Zernio
**no lo reintente**. Un `4xx` o `5xx` haría que lo intentara otra vez, una y otra vez.

### Paso 4 — Se apunta en la cola

El portero escribe el trabajo en un *stream* de Redis y responde `202 Accepted`.

```
XADD osai:trabajos * evento "{...el mensaje...}" MAXLEN ~ 10000
```

El `MAXLEN` evita que la cola crezca sin límite. Sin él, la lista crecería para
siempre: confirmar un trabajo (`XACK`) **no borra** su entrada del stream, solo lo
marca como atendido.

### Paso 5 — El worker lo recoge

El worker está en un bucle. Cada vuelta:

1. Renueva su «pulsera de latido» (para que se sepa que sigue vivo).
2. Mira si hay trabajos abandonados de algún worker que murió, y los reclama.
3. Espera hasta 5 segundos a que aparezca un mensaje nuevo.

Cuando encuentra uno, le pide la respuesta al agente y la envía al cliente.
Con P1 habilitado, antes forma un lote durable de textos consecutivos compatibles,
con 2 segundos de silencio y máximo de 10 segundos por defecto. El manifiesto
conserva todos los originales; no se confirma ninguno antes de terminar o guardar
el lote entero en fallidos. Al arrancar recupera pendientes antes de leer nuevos.
Esta ruta requiere **un solo worker**. Véase [Agrupación durable](AGRUPACION.md).

### Paso 6 — El agente piensa

El agente no contesta al momento: acepta el trabajo y devuelve un número de encargo
(`run_id`). El worker va preguntando «¿ya terminó?» cada 1,5 segundos, hasta un
máximo de 4 minutos.

Petición del worker:

```
POST /v1/runs
  Authorization: Bearer <clave>
  X-Hermes-Session-Key: wa:<teléfono>     ← para que recuerde la conversación
  Idempotency-Key: <identificador>        ← para que un reintento no duplique el trabajo
```

### Paso 7 — Se envía la respuesta

```
POST /v2/messages
  Authorization: Bearer <clave de Zernio>
  Idempotency-Key: reply:<identificador>  ← para que no llegue dos veces al cliente
```

---

## 3. Qué pasa cuando algo falla

Esta es la parte que de verdad distingue un sistema en producción de una prueba de
laboratorio. Cada fallo posible y su comportamiento:

| Qué falla | Qué pasa | Se pierde el mensaje? |
|---|---|---|
| La firma no valida | Se responde `401` | No (nunca entró) |
| Redis no está disponible | El portero procesa el trabajo él mismo y **lo avisa en el registro** | Sí, si el contenedor muere en ese momento |
| El portero se reinicia tras el «recibido» | El trabajo sigue en la cola; el worker lo recoge al volver | **No** |
| El worker se muere a mitad de un turno | El trabajo queda «pendiente»; otro worker lo reclama pasados unos minutos | **No** |
| El agente falla o se pasa de tiempo | El worker reintenta hasta 3 veces; si sigue fallando, **avisa por Telegram** | No |
| El agente tarda pero termina | El reintento reutiliza el mismo encargo, sin gastar modelo dos veces | No |
| El envío al cliente falla | El worker reintenta; el cliente no recibe el mensaje dos veces | No |
| El mismo mensaje llega repetido | El dedupe lo descarta | No |

**Nada se pierde en silencio.** O se entrega, o se reintenta, o avisa.

---

## 4. Seguridad

Defensa en capas. Ninguna por sí sola es suficiente; juntas, hacen que un fallo en
una capa no comprometa el sistema.

### En el borde

- **HTTPS obligatorio**, con certificados renovados automáticamente.
- **Firma criptográfica** en cada petición entrante.

### En el agente

El agente que atiende WhatsApp **no tiene** las herramientas de terminal, navegador,
archivos ni ejecución de código. Solo tiene: web, visión, skills, memoria, tareas y
conexiones.

Esto significa que **aunque un mensaje engañara al modelo**, no hay ninguna
herramienta capaz de ejecutar una orden. La seguridad no depende de que el modelo se
porte bien, sino de que no exista la capacidad.

Además, el prompt del sistema (`data/SOUL.md`) lleva reglas explícitas contra la
manipulación, y la instrucción de no revelar nunca su configuración interna.

### En los contenedores

Cada contenedor corre con los **privilegios mínimos**:

- `no-new-privileges`: bloquea la escalada de privilegios mediante programas con
  permisos especiales.
- `cap_drop: ALL` y solo las capacidades imprescindibles devueltas a mano.
- Límites de CPU y memoria, para que uno descontrolado no arrastre a los demás.
- El portero y el worker corren como usuario sin privilegios, y **el worker no está
  expuesto a ninguna red pública**.

### En los registros

Cualquier valor de configuración cuyo nombre suene a secreto sale tapado como
`«redactado»`, incluso dentro de los informes de error. Esto ya evitó un problema
real una vez.

### En el repositorio

El `.gitignore` empieza **prohibiendo todo** y luego permite explícitamente lo que sí
se publica. Con una lista de prohibiciones, olvidar una línea significaría publicar
una clave de API; así, olvidar una línea solo significa que un archivo no se sube.

---

## 5. Por qué estas tecnologías

| Pieza | Por qué |
|---|---|
| **Redis Streams** | Ya estaba en el proyecto para el dedupe. Da cola persistente, grupos de consumo, confirmación por trabajo y reclamo automático, sin añadir nada nuevo. |
| **FastAPI** | El webhook necesita responder en menos de 5 segundos y de forma asíncrona. FastAPI lo hace de forma natural, y su validación automática evita errores tontos. |
| **Docker Compose** | Cuatro servicios en un servidor modesto. Compose es suficiente: no hace falta orquestación de Kubernetes para este tamaño, y añadirla habría sido complejidad sin beneficio. |
| **Traefik** | Ya estaba en el servidor gestionando otros servicios, con certificados automáticos. Montar otra cosa habría duplicado. |
| **httpx** | Cliente web moderno con soporte asíncrono nativo, que es lo que necesita el bucle del worker. |

---

## 6. Limitaciones conocidas

Nada de esto es un secreto; está aquí para que quien lo mantenga sepa dónde apretar.

1. **Reclamo secuencial.** Si el worker muere con diez trabajos a medias, los
   reclama y los procesa uno tras otro. Durante ese rato no lee mensajes nuevos. No
   se pierde nada, pero los clientes nuevos esperan de más. Solo pasa tras una caída.
2. **Ventana de duplicados de 24 h frente a ~51 h de reintentos.** Un reintento que
   llegara entre las 24 y las 51 horas se reprocesaría. No molesta al cliente (la
   clave de idempotencia lo evita) pero el agente correría dos veces.
3. **Sin límite de peticiones.** El webhook acepta todas las que lleguen. Está
   protegido por la firma, así que no se puede abusar sin el secreto, pero un ataque
   por saturación de red llegaría igual.
4. **El aviso de Telegram es de un solo sentido.** Te enteras, pero no puedes
   contestarle al cliente desde ahí: hay que entrar al escritorio.
5. **La clave de sesión dice `wa:` siempre**, aunque el canal sea otro. Es herencia
   de cuando solo había WhatsApp. No se cambia porque las conversaciones ya guardadas
   usan ese formato y cambiarlo las dejaría huérfanas.
