# P1 — Agrupación durable de textos antes del modelo

## Qué cambia para el contacto

Si se activa, los fragmentos de una consulta se entregan juntos al modelo, en orden,
separados por una línea vacía. No se conserva solo el último. El código no añade
instrucciones de estilo al texto: el comportamiento conversacional pertenece al
SOUL de la instalación. Se preparó un candidato privado con la regla aprobada
(no repetir requisitos; preguntar directamente por lo que falta), sin alterar el
SOUL vivo. Su aplicación requiere un despliegue autorizado y comprobar que el
original no cambió. No modifica la presentación inicial ni la firma configuradas.

```yaml
# Solo en osai-config.yaml, nunca en el YAML de Hermes ni en .env.
agrupacion:
  habilitado: true
  segundos_silencio: 2
  segundos_maximos: 10
```

Ausente o `habilitado: false`: camino anterior, sin demora añadida. Los dos tiempos
admiten números finitos de 0.05 a 60 segundos, nunca booleanos ni cadenas; máximo
mayor o igual al silencio. Se validan al arrancar. La plantilla queda apagada:
activar no es una consecuencia de actualizar el código. No requiere dependencias nuevas.

## Glosario y recorrido

- **Stream:** cola ordenada de Redis; cada entrada conserva el evento normalizado.
- **Pendiente:** Redis lo entregó al grupo, pero nadie lo confirmó aún.
- **Manifiesto:** copia durable con todos los originales, IDs de stream, orden,
  ajustes al abrir la ventana, intentos, estado y evento combinado cuando se cierra.
- **ACK:** confirmación de trabajo terminado; no es borrar la entrada del stream.
- **Idempotencia:** repetir un encargo con la misma clave; depende también del
  contrato y la retención del proveedor, no equivale a «exactamente una vez» global.

1. El webhook no espera la ventana: sigue encolando cada entrada como antes.
2. El worker guarda el primer original en
   `{COLA}:agrupacion:{GRUPO}:activo`, **sin caducidad**. No hace ACK.
3. Mira el siguiente mediante `XRANGE`, sin reservar mensajes de otros contactos.
   Solo incorpora consecutivos compatibles; no salta sobre otro remitente para
   buscar más fragmentos. Esto sacrifica agrupación entre contactos intercalados
   para no acaparar sus trabajos ni introducir concurrencia (P3).
4. Un script Lua reserva ese siguiente y actualiza el manifiesto atómicamente.
   Distingue entradas nuevas de pendientes antiguos: `XREADGROUP >` para las nuevas,
   `XCLAIM` para pendientes. No avanza el cursor sobre un contacto distinto.
5. El silencio se reinicia con cada miembro, pero el máximo no. Ambos se calculan
   con los milisegundos del ID Redis original, **no** con la hora de procesamiento
   ni con el timestamp del proveedor. Un backlog no crea una ventana infinita ni
   reinicia el reloj al arrancar. El límite adicional es **100 entradas por lote**;
   el resto queda para la siguiente vuelta, sin truncar el texto.
6. Cierra la composición y la guarda **antes** de llamar al agente. Un lote de un
   único evento distinto conserva su `event_id`; varios usan `lote:` más SHA-256
   de la lista ordenada de IDs de evento. Repeticiones del mismo ID dentro del lote
   no duplican texto, pero sus entradas originales permanecen en el manifiesto.
7. Modelo y envío conservan el mecanismo existente: `Idempotency-Key: lote:...`
   para el run, `reply:lote:...` para Zernio. El registro anota ID de lote, IDs
   originales de evento y de stream, para mantener el rastreo tras el ACK.
8. Solo al completar se hace ACK de todos y se elimina el manifiesto, atómicamente.

## Compatibilidad y controles

Se exige el mismo `conversation_id`, `identidad` y `plataforma`, dirección entrante,
texto no vacío, tipo `message.received` y ausencia de standby. Un contexto no
modelado en el objeto o metadata se conserva opaco en `contexto_agrupacion` e impide
agrupar esa entrada. La lista de campos normales admitidos es explícita: un campo
nuevo falla hacia **no agrupar**, nunca hacia mezclar citas o adjuntos diferentes.
Los indicadores v2 `isEdited`, `isDeleted`, `isStoryMention` y
`noRenderableContent` solo se ignoran cuando son exactamente `false`;
`editCount` solo cuando es el entero `0`. Sus valores activos, tipos ambiguos
y banderas desconocidas siguen separando mensajes.
P1 solo agrupa el caso de cita compatible conocido: **sin cita**. Incluso dos citas
iguales quedan individuales; no se añade resolución de citas ni lectura de adjuntos.

Los comandos explícitos de humano/OSai mantienen su clasificación y efecto inmediato
en el ingreso. No pasan por debounce ni se concatenan con textos; si son el siguiente
mensaje, cierran el lote anterior. También se cierra antes de que unir textos
ordinarios fabrique una orden sintética (por ejemplo, «chatear con» + «humano»).
Sus confirmaciones continúan en la cola del worker:
no se promete adelantar envíos a una respuesta que ya esté generándose. Telegram
sigue en su tarea separada: la espera usa `asyncio.sleep`, no un Redis BLOCK largo en
el hilo del bucle. Los reintentos individuales del formato anterior se separan para
no cambiar una clave de idempotencia que ya pudo haberse usado.

## Caídas, reintentos y fallidos

**Un único worker por instalación.** No ejecutar réplicas ni dos versiones a la vez.
No hay bloqueo distribuido, fencing ni coordinación entre consumidores. Por eso el
arranque puede recuperar inmediatamente los pendientes del proceso anterior, sin
esperar `RECLAMO_MS`, y los atiende antes de leer entradas nuevas. El reclamo normal
continúa respetando ese plazo. Se reclama uno por vuelta. Sin manifiesto, cada pendiente se atiende individualmente
con su `event_id` original, incluso si no tiene contador `intentos`: el proceso
anterior pudo haber enviado ya su respuesta. Nunca se cambia su identidad a
`lote:...` durante una migración o recuperación. Solo un manifiesto existente
permite retomar un lote conocido.

- Caída durante agrupación: retoma el manifiesto y sus ajustes originales.
- Caída durante procesamiento o después del envío pero antes del ACK: retoma el
  evento combinado ya cerrado con **la misma composición y clave**. Los mensajes
  llegados durante el modelo quedan para otro turno; no se anexan al reintento.
- Error de modelo/envío: incrementa intentos en el manifiesto, sin ACK/reencolado
  que altere el orden. Mantiene `COLA_MAX_INTENTOS` existente.
- Agotamiento: guarda estado terminal y mueve **todo** el manifiesto a `FALLIDOS`,
  con el evento combinado y motivo. Guardar en fallidos, ACK conjunto y limpieza
  se realizan en Lua. `MULTI` no bastaría: Redis no revierte órdenes anteriores y
  seguiría ejecutando ACK tras un error de XADD. Si falla guardar, no confirma ni
  borra el manifiesto; recuperarlo no vuelve a gastar modelo. Luego intenta el
  aviso de Telegram existente, de mejor esfuerzo. No hay outbox de avisos: una
  caída después de mover a fallidos y antes de avisar puede perder el aviso.
- Si desactivas la opción tras una caída, primero se termina el manifiesto pendiente.

Las garantías de persistencia dependen de Redis y su AOF/volumen. No se promete
sobrevivir a perder el disco, borrar claves/grupos ni a la ventana de fsync de Redis.
El `MAXLEN` existente todavía puede recortar entradas **no incorporadas** si la cola
se desborda: P1 no rediseña la retención global. Las ya incorporadas tienen copia
completa en el manifiesto. Los caminos individuales conservan su tratamiento previo.
No se añaden garantías de exactamente-una-vez para herramientas ni efectos externos.

## Lo que P1 no hace

No cancela ni dirige runs, no introduce generaciones ni descarta una respuesta porque
lleguen más textos mientras se genera (P2); tampoco procesa contactos en paralelo
(P3). No cambia el SOUL privado, la identidad, las firmas ni el saludo configurado.
Regla de estilo a migrar por separado: avanzar a la información faltante sin resumir
lo que el cliente ya dijo, salvo confirmaciones críticas, ambigüedad o resumen pedido.

## Pruebas sin producción

Suite normal (los casos Redis se omiten si no hay dirección explícita):

```bash
docker run --rm --network none --user 0:0 \
  -v "$PWD:/src:ro" -w /src osai-ingress \
  python -m unittest discover -s tests -v
```

Integración con Redis **nuevo**, sin puertos y sin montar datos reales. Cambia el
sufijo si esos nombres ya existen: nunca reutilices un contenedor ajeno. La imagen
de pruebas debe tener las dependencias normales de ingress; no se reconstruye la
imagen de producción. Los montajes RO contienen únicamente código, tests y ejemplo.

```bash
# Ejecutar desde el repositorio. No usar docker compose ni REDIS_URL operativo.
red="osai-p1-test-red-manual"
redis="osai-p1-test-redis-manual"
docker network create --internal "$red"
docker run -d --name "$redis" --network "$red" redis:7-alpine \
  redis-server --appendonly yes
# Esperar a PONG antes de iniciar la suite.
docker exec "$redis" redis-cli ping
docker run --rm --network "$red" --user 0:0 \
  -e OSAI_REDIS_PRUEBAS="redis://$redis:6379/0" \
  -v "$PWD/ingress:/src/ingress:ro" \
  -v "$PWD/tests:/src/tests:ro" \
  -v "$PWD/data/osai-config.yaml.example:/src/data/osai-config.yaml.example:ro" \
  -w /src osai-ingress python -m unittest discover -s tests -v
# Eliminar SOLO los recursos creados arriba, también si falla una prueba.
docker rm -fv "$redis"
docker network rm "$red"
```

Cada caso utiliza claves propias con prefijo `osai-p1-test:` y solo limpia las suyas.
Incluye caída real de subprocesos durante agrupación/procesamiento, plazos/backlog,
separación de contactos/controles, pendientes múltiples, copia tras recorte, errores
de fallidos y cuerpos HTTP/idempotencia tras un 503. HTTP es simulado: no se llama
al modelo, Zernio ni Telegram reales. Los errores simulados aparecen en el registro
de pruebas y son esperados; el resultado de unittest debe ser OK.

### Timestamps de Zernio v2 y regresión de `sentAt`

`data.object.sentAt` es metadata temporal documentada del mensaje, como
`createdAt` y `updatedAt`: no es una cita ni un adjunto y no debe desactivar
la agrupación. Los límites del lote siguen basándose en la **recepción en
Redis**, no en `sentAt`; reconocer este campo no modifica el silencio ni el máximo.
Los campos semánticos desconocidos y las citas, adjuntos o ediciones activas
siguen impidiendo mezclar mensajes.

La fixture `tests/fixtures/zernio-v2-textos-sentat.json` reconstruye un caso
anonimizado a partir de la forma observada y los intervalos de recepción de una
prueba real, con identidades e IDs ficticios; no es un volcado del cliente.
La regresión atraviesa normalización → Redis real aislado → worker y comprueba
que, con 2s de silencio y 10s de máximo, se unen los mensajes separados por
1.974s, pero el tercero, recibido 4.386s después, se procesa aparte. También
verifica que añadir `sentAt` no anule la protección ante citas y adjuntos.
