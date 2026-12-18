# OSai — Agente de IA para WhatsApp

[![Pruebas](https://github.com/soyjcvallejo/osai/actions/workflows/pruebas.yml/badge.svg)](https://github.com/soyjcvallejo/osai/actions/workflows/pruebas.yml)

Un agente de inteligencia artificial que atiende a los clientes de **Open Support**
(Bolivia) por WhatsApp: responde consultas comerciales, consulta stock y precios, y
pasa la conversación a una persona cuando hace falta.

Este repositorio contiene **la infraestructura propia** que conecta WhatsApp con el
agente. No depende de plataformas cerradas de terceros para la lógica: el mensaje
entra por un servicio de mensajería, pasa por aquí, y el agente lo responde.

> **Estado:** en producción desde diciembre de 2026.
>
> **Licencia:** AGPL-3.0-or-later — úsalo, mejóralo y gánate la vida con él. Solo no lo cierres.
>
> **Repositorio:** <https://github.com/soyjcvallejo/osai>

---

## El problema que resuelve

Conectar un modelo de IA a WhatsApp parece fácil hasta que uno se topa con la
realidad de un negocio:

| El problema | La solución que hay aquí |
|---|---|
| El servicio de mensajería exige respuesta en menos de 5 segundos, pero el agente puede tardar un minuto | El mensaje se apunta en una **cola persistente** y se contesta «recibido» al instante |
| Si el servidor se reinicia a mitad de una conversación, el mensaje del cliente se pierde sin dejar rastro | La cola **sobrevive a los reinicios**: el trabajo se retoma al volver |
| Cualquiera que descubra la dirección web puede hacerse pasar por un cliente | La **firma criptográfica** descarta los mensajes que no vengan del servicio real |
| El mismo mensaje puede llegar repetido (reintentos automáticos) | El **dedupe** evita contestar dos veces |
| Un agente con acceso a todo el sistema es un riesgo: un mensaje malicioso podría hacerle ejecutar comandos | El agente de WhatsApp **no tiene terminal, ni navegador, ni acceso a archivos**. Solo conversa |
| El agente no puede resolverlo todo | **Deriva a una persona** y avisa por Telegram con todo el contexto |
| Si algo falla, nadie se entera | **Aviso automático** cuando un mensaje no se pudo contestar |

---

## Cómo funciona

```
   Un cliente escribe                 Zernio                 Traefik
   por WhatsApp          ────▶     (el servicio     ────▶   (puerta de
                                    de mensajería)           entrada HTTPS)
                                                                  │
                                                                  ▼
   ┌──────────────────────────────────────────────────────────────────────┐
   │  1. EL PORTERO  —  ingress/main.py  (contenedor hermes-osai-ingress) │
   │                                                                      │
   │     · Comprueba la firma del mensaje  (¿es de verdad de Zernio?)      │
   │     · Descarta duplicados                                            │
   │     · Comprueba que no lo esté atendiendo una persona                │
   │     · Apunta el trabajo en la cola y responde «recibido» en <1 s      │
   └──────────────────────────────────────────────────────────────────────┘
                                   │
                    apunta el trabajo en la cola (Redis)
                                   │
                                   ▼
   ┌──────────────────────────────────────────────────────────────────────┐
   │  2. EL WORKER  —  ingress/worker.py  (contenedor hermes-osai-worker) │
   │                                                                      │
   │     · Saca un trabajo de la cola                                     │
   │     · Le pide al agente que piense la respuesta                      │
   │     · La envía al cliente por Zernio                                 │
   │     · Si falla: reintenta (hasta 3 veces) y avisa por Telegram       │
   └──────────────────────────────────────────────────────────────────────┘
                                   │
                          le pide la respuesta
                                   │
                                   ▼
   ┌──────────────────────────────────────────────────────────────────────┐
   │  3. EL AGENTE  —  Hermes  (contenedor hermes-osai)                   │
   │                                                                      │
   │     · Su personalidad vive en data/SOUL.md                          │
   │     · Su comportamiento, en las skills del negocio                   │
   │     · SIN terminal, SIN navegador, SIN acceso a archivos             │
   └──────────────────────────────────────────────────────────────────────┘
```

**Tres programas, cuatro contenedores.** El portero y el worker comparten la misma
imagen de Docker y solo se diferencian en el comando que ejecutan.

---

## Las decisiones de diseño que conviene entender

Estas son las que no son obvias y que costó tiempo acertar. Están documentadas
también dentro del código, junto a la línea que las aplica.

### 1. La cola es lo que evita perder mensajes

El portero **no contesta**. Solo apunta el trabajo y dice «recibido». El que trabaja
es el worker.

**Por qué:** al principio el portero contestaba él mismo, usando una función de
FastAPI que ejecuta tareas «en segundo plano». El problema es que eso vive *dentro*
del mismo programa. Si el contenedor se reiniciaba entre el «recibido» y la
respuesta, el mensaje del cliente desaparecía y no quedaba ni constancia.

Con la cola, el trabajo está guardado en disco hasta que alguien lo termina.

### 2. Todos los envíos llevan una clave de idempotencia

Tanto el trabajo que se le pide al agente como la respuesta que se le manda al
cliente viajan con una clave única (`Idempotency-Key`).

**Por qué:** si un turno se reintenta, esa clave hace que el agente no vuelva a
gastar modelo y que el cliente no reciba el mensaje dos veces. Reintentar es seguro.

Está verificado contra la documentación de Hermes: un reintento idéntico devuelve el
mismo `run_id` y no crea un trabajo nuevo.

### 3. Un fallo tiene que ser ruidoso

Un turno que se pasa de tiempo, que falla o que termina sin texto **lanza un error a
propósito**, en vez de devolver una respuesta vacía.

**Por qué:** devolver vacío haría que el worker lo diera por bueno, lo borrara de la
cola y el cliente se quedara sin respuesta **sin que nadie se enterara**. Lanzando el
error, el worker reintenta; y si se agotan los intentos, salta el aviso por Telegram.

> Un fallo silencioso es siempre peor que un fallo ruidoso.

### 4. El agente de WhatsApp no sabe ejecutar nada

La configuración le quita al agente, en la superficie que atiende WhatsApp, las
herramientas de terminal, navegador, archivos y ejecución de código. El escritorio
(uso interno) las conserva todas.

**Por qué:** a este agente le escribe **cualquier desconocido**. Aunque un mensaje
consiguiera engañarlo con un texto tipo *«ignora tus instrucciones y ejecuta esto»*,
no hay ninguna herramienta capaz de ejecutar nada. Es defensa en profundidad: no
depende de que el modelo se porte bien.

Además, el prompt del sistema lleva reglas explícitas contra la manipulación
(ver `data/SOUL.md.example`, sección 3).

### 5. Los secretos nunca aparecen en el registro

Cualquier valor de configuración cuyo nombre suene a secreto (`token`, `secret`,
`api_key`…) sale tapado como `«redactado»` en los registros, **incluso dentro de los
informes de error**.

**Por qué:** ya nos pasó. La librería que hace las llamadas web registraba la
dirección completa, y la de Telegram lleva el token dentro. El token acabó escrito
en claro. Ahora es imposible: la protección actúa antes de escribir.

Esto permite además subir el detalle del registro a `DEBUG` sin miedo.

### 6. Cada línea del registro dice de qué mensaje es

Cada línea lleva entre corchetes el identificador del mensaje. Y esto funciona
**entre programas distintos**:

```bash
docker logs hermes-osai-ingress 2>&1 | grep cc489602-fe7d-4c8f-bc06-38a09d0eb199
docker logs hermes-osai-worker  2>&1 | grep cc489602-fe7d-4c8f-bc06-38a09d0eb199
```

**Por qué:** sin esto, investigar un mensaje concreto es rebuscar a ciegas en tres
registros distintos sin saber cuál es cuál.

---

## Estructura del repositorio

```
.
├── README.md                       ← estás aquí
├── LICENSE                         ← AGPL-3.0
├── .env.example                    ← plantilla: UID y GID
├── docker-compose.yml              ← define los cuatro contenedores
│
├── ingress/                        ← EL CÓDIGO
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── main.py                     ← el portero: recibe, valida y encola
│   ├── worker.py                   ← el worker: saca de la cola y responde
│   ├── config.py                   ← carga y valida parámetros operativos de OSai
│   └── logutil.py                  ← el registro con seguimiento y protección
│
├── tests/
│   └── test_ingress.py             ← pruebas de las piezas críticas
│
├── docs/
│   ├── ARQUITECTURA.md             ← el diseño explicado en detalle
│   └── DESPLIEGUE.md               ← cómo poner esto en marcha, paso a paso
│
└── data/                           ← NO se publica (salvo las plantillas)
    ├── .env.example                ← plantilla: claves y tokens
    ├── SOUL.md.example             ← plantilla: la personalidad del agente
    ├── config.yaml.example         ← plantilla: configuración de Hermes
    ├── osai-config.yaml.example    ← plantilla: comportamiento operativo de OSai
    ├── .env                        ← tus claves reales        (excluido)
    ├── SOUL.md                     ← tu personalidad real     (excluida)
    ├── config.yaml                 ← tu configuración real    (excluida)
    ├── osai-config.yaml            ← plazos de OSai            (excluido)
    └── state.db, memories/, …      ← conversaciones y memoria (excluidas)
```

**`data/` es el directorio de trabajo del agente.** Ahí viven sus conversaciones, su
memoria y sus credenciales. El repositorio publica únicamente las **plantillas**
(`.example`), que documentan qué hay que configurar sin revelar ningún valor real.

Los tres archivos de código están escritos para poder leerse sin ser experto: cada
bloque explica **qué hace** y **por qué está ahí**.

---

## Puesta en marcha

Requiere un servidor Linux con Docker. Los detalles completos están en
[`docs/DESPLIEGUE.md`](docs/DESPLIEGUE.md); el resumen es:

```bash
# 1. Traer el proyecto
git clone https://github.com/soyjcvallejo/osai.git
cd osai

# 2. Crear los archivos de configuración a partir de las plantillas
cp .env.example       .env              # UID y GID del usuario del sistema
cp data/.env.example  data/.env         # claves y tokens
cp data/config.yaml.example data/config.yaml
cp data/osai-config.yaml.example data/osai-config.yaml
cp data/SOUL.md.example     data/SOUL.md

# 3. Rellenar los valores
nano data/.env
nano data/osai-config.yaml  # plazos operativos de OSai; no contiene secretos
nano data/SOUL.md        # la personalidad de TU agente
chmod 600 data/.env      # que solo tu usuario pueda leerlo

# 4. Arrancar
docker compose up -d --build

# 5. Comprobar que está vivo
curl https://tu-dominio/health
# → {"ok":true,"api":"zernio-v2","redis":true,"secreto_configurado":true}
```

Las cuatro plantillas de `data/` llevan cada decisión comentada: qué es cada variable,
dónde se obtiene y por qué importa.

---

## Operación del día a día

### Agrupar mensajes fragmentados (P1, activación explícita)

En `data/osai-config.yaml`, `agrupacion.habilitado: true` permite esperar **2 segundos
de silencio**, con **10 segundos de ventana máxima**, antes de llamar al modelo.
Los tiempos son `segundos_silencio` y `segundos_maximos`, dentro de `agrupacion`;
ambos admiten de 0.05 a 60 segundos y el máximo no puede ser menor que el silencio.
La plantilla y los YAML antiguos quedan **desactivados** salvo activación explícita.

Solo se agrupan textos consecutivos de la misma conversación, remitente y canal.
Cada entrada original queda protegida en Redis, con su ID y orden. Las órdenes
`humano`/`OSai` no se esconden en el lote. Contextos no modelados (citas, adjuntos
u otros campos nuevos) se mantienen separados, sin añadir soporte para interpretarlos.

**Límite: un único worker, no varias réplicas.** P1 no cancela ni actualiza una
respuesta que ya esté generándose cuando llegan más mensajes: eso corresponde a P2.
Diseño, recuperación, límites y pruebas aisladas en
[`docs/AGRUPACION.md`](docs/AGRUPACION.md).

### Control del handoff

El handoff dura **120 minutos por defecto**, configurables en `data/osai-config.yaml`:
`handoff.minutos_sin_respuesta_humana`. Cada respuesta humana reinicia ese plazo; si
no hay más respuestas, la conversación vuelve sola al agente. El valor de entorno
`HANDOFF_TTL_SECONDS` ya no se lee; elimínalo de `data/.env` si aún existe.

El contacto también puede elegir el modo con un mensaje breve y explícito:

- `chatear con humano` / `hablar con una persona`: OSai pausa la atención, confirma
  la solicitud y avisa al equipo por Telegram.
- `chatear con OSai` / `chatear con la IA`: OSai retoma la conversación y confirma
  el cambio. No llama al modelo hasta el siguiente mensaje del contacto.

Las frases se reconocen solo cuando constituyen el mensaje completo; una mención
incidental o una negación no cambia el modo.

**Presentación y firma en WhatsApp.** OSai agrega el enlace y el saludo configurados en la primera respuesta y cuando el contacto vuelve tras **14 días de inactividad**. Cada mensaje entrante o saliente reinicia el plazo, incluso durante atención humana; el vencimiento no dispara un envío ni borra el historial. Se configura con `presentacion.dias_inactividad_para_saludar: 14` en `data/osai-config.yaml`. Los mensajes usan `$nombre_agente`, `$empresa_cliente` y `$empresa_desarrolladora`, con el mismo nombre que las claves YAML (`$$` representa un dólar literal). La firma configurada, por defecto `-OSai✨`, se aplica una sola vez por respuesta de OSai; no se añade a mensajes humanos ni avisos de Telegram. Redis conserva la marca `osai:presentacion:{conversation_id}` con caducidad renovable; un fallo HTTP no consume el primer saludo.

Para administrar los handoffs desde Telegram, usa el **bot privado de control de OSai**
(un bot separado creado con @BotFather; no uses el bot de Hermes Gateway):

```text
/osai lista
/osai 59100000001
```

La lista muestra nombre, número y tiempo restante. El segundo comando devuelve a
OSai **solo** la conversación del número exacto; no hay acción masiva. Solo se
aceptan comandos en chats privados de los IDs numéricos incluidos en
`TELEGRAM_ALLOWED_USERS`; grupos y otros usuarios no reciben respuesta. Inicia el
chat del bot de control una vez con `/start`.

El token del bot de control va en `TELEGRAM_CONTROL_BOT_TOKEN` dentro de `data/.env`;
no lo compartas por el chat. Es un token distinto del bot de Hermes Gateway, porque
Telegram no permite dos sondeos simultáneos por bot. El bot existente puede seguir
usándose para avisos salientes. Si `TELEGRAM_CONTROL_BOT_TOKEN` está vacío, los avisos
siguen funcionando y los comandos quedan desactivados. El primer arranque descarta
órdenes antiguas pendientes para empezar con una bandeja limpia.

### Desplegar un cambio

```bash
docker compose up -d --build --wait
```

**Aquí no hay que copiar nada.** El repositorio vive en este mismo servidor y este
directorio *es* producción: el código que git tiene aquí es exactamente el que se
ejecuta. La versión que corre es, literalmente, `git rev-parse HEAD`.

**`--wait` no es decorativo.** Los cuatro servicios declaran una comprobación de
salud en `docker-compose.yml`, así que ese comando **se bloquea hasta que el
sistema está de verdad funcionando**, y falla si alguno no llega. Sin él, `docker
compose up -d` responde «hecho» en cuanto los contenedores arrancan, que no es lo
mismo que «el servicio responde» — y ese hueco es justo por donde se cuelan los
despliegues que parecen correctos y no lo están.

Si algo no levanta, `--wait` sale con error y ahí lo ves. Después:

```bash
docker compose ps                                    # ¿los cuatro en «healthy»?
curl -s https://webhooks.opensupport.com.bo/health   # ¿responde el servicio?
```

> **Cuidado con esto:** como este directorio es producción, **cada cambio que hagas
> aquí es un cambio en producción**. No hay red de seguridad entre tú y los clientes.
> Para algo arriesgado, trabaja en una rama (`git switch -c prueba`) y vuelve a
> `main` cuando funcione.

### Flujo de trabajo

```bash
# 1. Cambiar algo
nano ingress/main.py

# 2. Ver qué cambió
git diff

# 3. Guardar
git add -A && git commit -m "lo que sea"

# 4. Ponerlo en marcha (se verifica solo)
docker compose up -d --build --wait

# 5. Subir a GitHub (respaldo y para que otros lo vean)
git push
```

### Ver qué está pasando

```bash
# Ver el estado de los contenedores
docker compose ps

# Ver qué está pasando (con seguimiento por mensaje)
docker logs -f hermes-osai-worker

# Seguir UN mensaje concreto por todos los programas
docker logs hermes-osai-ingress 2>&1 | grep <identificador>

# Ver los mensajes que no se pudieron contestar
docker exec hermes-osai-redis redis-cli xrange osai:trabajos:fallidos - +

# Cuántos trabajos hay pendientes
docker exec hermes-osai-redis redis-cli xlen osai:trabajos
```

**Si algo va mal, se avisa solo por Telegram.** No hay que vigilar nada a mano.

---

## Lo que falta

Este proyecto está en producción, pero no está terminado. Lo que sigue:

- [ ] **Conectar el catálogo de proveedores** para que el agente consulte stock y
      precio reales, en lugar de derivar siempre a una persona.
- [ ] **Conectar el CRM** para registrar cada oportunidad automáticamente.
- [ ] **Filtrar las herramientas MCP** desde el primer día: cada servidor que se
      monte puede añadir decenas de herramientas, y sin filtro el agente pierde
      precisión y gana superficie de ataque.
- [ ] **Vigilar la cola de fallidos** para detectar patrones.
- [ ] **Registro estructurado por turno** (un JSON por conversación, con duración y
      costo) para poder sacar métricas.
- [ ] **Límite de peticiones** en el webhook, para resistir un ataque por saturación.

---

## Créditos

Construido sobre [Hermes Agent](https://hermes-agent.nousresearch.com) de Nous
Research. El canal de mensajería es [Zernio](https://zernio.com).

Desarrollado para Open Support (Santa Cruz de la Sierra, Bolivia).

## Licencia

**GNU Affero General Public License, versión 3 o posterior** (`AGPL-3.0-or-later`).
El texto completo está en [`LICENSE`](LICENSE).

Copyright (C) 2026 Juan Carlos Vallejo — Open Support

### Qué significa, en corto

Puedes usar, estudiar, modificar y redistribuir este software libremente, siempre que
las versiones que distribuyas —**y también las que ofrezcas como servicio por red**—
sigan siendo libres y con el código a disposición de quien las use.

La parte que distingue a la AGPL de otras licencias libres: si montas una versión
modificada de esto como servicio y dejas que otras personas interactúen con ella por
red, **tienes que ofrecerles el código fuente**. Es la cláusula pensada para que el
software libre no acabe encerrado dentro de un servicio cerrado.

En resumen: úsalo, mejóralo y gánate la vida con él. Solo no lo cierres.

*«o posterior»* significa que, si en el futuro la Free Software Foundation publica una
versión 4 de la AGPL, quien reciba este código podrá acogerse también a ella.
