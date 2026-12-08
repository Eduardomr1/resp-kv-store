# RESP Key-Value Storage Engine

Un motor de almacenamiento clave-valor en memoria compatible con el protocolo **RESP** (Redis Serialization Protocol) desarrollado en **TypeScript** sobre sockets TCP nativos, con **cero dependencias externas** (únicamente módulos estándar de Node.js 22).

Diseñado con estándares de **Systems & Backend Core Engineering**: seguridad binaria completa, compresión de memoria $O(1)$, concurrencia asíncrona no bloqueante, múltiples subsistemas de persistencia, replicación maestro-réplica y control optimista de transacciones.

---

## 🏛 Arquitectura del Sistema

```
                      +---------------------------------------+
                      |       Cliente RESP (redis-cli / TCP)  |
                      +-------------------+-------------------+
                                          | Sockets TCP (TCP_NODELAY)
                                          v
                      +---------------------------------------+
                      |         TCP Server & Dispatcher       |
                      +-------------------+-------------------+
                                          |
        +---------------------------------+---------------------------------+
        |                                 |                                 |
        v                                 v                                 v
+----------------+               +-----------------+               +-----------------+
|  RESP Parser   |               |   Transacciones |               |     Pub/Sub     |
| Streaming Ring |               |   MULTI / EXEC  |               |  Channels &     |
| Buffer O(1)    |               |   WATCH (OCC)   |               |  Glob Patterns  |
+----------------+               +-----------------+               +-----------------+
        |                                 |                                 |
        +---------------------------------+---------------------------------+
                                          |
                                          v
+-----------------------------------------------------------------------------------+
|                            Polymorphic Storage Engine                             |
|  - String (Buffer)                      - Hash (Map<string, Buffer>)              |
|  - List (Buffer[] + BlockingManager)    - Set (Set<string>)                       |
|  - Sorted Set (Probabilistic SkipList, p=0.25, MaxLevel=16)                       |
|  - TimeSeries (TSDB-TYPE) & Streams     - RedisJSON (ReJSON-RL + JSONPath)        |
|  - Probabilistic Modules (Bloom, CMS, Cuckoo, TopK, T-Digest, HyperLogLog)        |
+-----------------------------------------+-----------------------------------------+
        |                                 |                                 |
        v                                 v                                 v
+----------------+               +-----------------+               +-----------------+
|   Dual-Layer   |               | Memory Governor |               |   Replicación   |
|   TTL Engine   |               | 16-Candidate    |               | Circular Ring   |
| Passive Lazy + |               | Eviction Pool   |               | Backlog (1MB)   |
| Active 100ms   |               | Morris LFU / LRU|               | PSYNC2 Master / |
| Probabilistic  |               | Volatile-TTL    |               | Replica Stream  |
+----------------+               +-----------------+               +-----------------+
        |                                                           |
        +---------------------------------+-------------------------+
                                          |
                                          v
                      +---------------------------------------+
                      |        Persistencia de Datos          |
                      |  - AOF (Append-Only File + Rewrite)   |
                      |  - RDB (Snapshot Binario REDIS0011)   |
                      +---------------------------------------+
```

---

## ⚡ Principales Características Técnicas

### 1. Zero External Dependencies
- Construido estrictamente con las primitivas nativas de Node.js 22:
  - `node:net` para networking TCP de baja latencia con flags `TCP_NODELAY`.
  - `node:buffer` para manipulación de memoria binaria segura y layouts de bajo nivel.
  - `node:fs` y `node:fs/promises` para flujos I/O atómicos y durabilidad en disco.
  - `node:crypto` para identificadores pseudoaleatorios criptográficos (`replid`).
  - `node:events` y `node:perf_hooks` para señalización reactiva y telemetría de microsegundos.
  - `node:test` y `node:assert` para la suite integral de pruebas.
- Ejecución nativa de TypeScript con Node 22 mediante `--experimental-strip-types` (sin compiladores externos, Webpack o bundlers).

### 2. Parser y Serializador RESP2 Streaming de Alto Rendimiento
- **Cursor de lectura continuo**: Procesa chunks TCP fragmentados o pipelined en un buffer circular compacto amortizado $O(1)$.
- **Zero-Copy & Binary Safety**: Capaz de procesar payloads binarios arbitrarios conteniendo bytes nulos (`\0`) y secuencias CRLF (`\r\n`) en Bulk Strings sin desalinear el protocolo.
- **Buffers preasignados**: Respuestas comunes (`+OK\r\n`, `+PONG\r\n`, `+QUEUED\r\n`, `$-1\r\n`, `*-1\r\n`) se sirven desde buffers inmutables compartidos, reduciendo la presión del Garbage Collector.
- Soporta comandos inline tipo Telnet y comandos estructurados en Arrays RESP.

### 3. Motor Polimórfico de Almacenamiento & Sorted Sets (SkipList)
- Tipos de datos nativos:
  - **Strings**: Buffers binarios puros.
  - **Hashes**: `Map<string, Buffer>` con manipulación de campos a nivel byte.
  - **Lists**: `Buffer[]` con soporte para operaciones en cabecera/cola y colas bloqueantes.
  - **Sets**: `Set<string>` con unicidad estricta y cardinalidad $O(1)$.
  - **Sorted Sets (ZSet)**: Implementación de una estructura de datos probabilística **SkipList** ($p=0.25$, altura máxima 16 niveles) con índices de rango, desempate lexicográfico determinista e índice inverso de miembros en $O(\log N)$.
- Validación estricta de tipos devolviendo errores de protocolo `-WRONGTYPE Operation against a key holding the wrong kind of value`.

### 4. Ciclo de Vida y Dual-Layer TTL
- **Evicción Pasiva (Lazy)**: Al consultar cualquier clave, se verifica su marca de tiempo de expiración contra el reloj del sistema. Si ha expirado, se purga de inmediato y se devuelve `nil`.
- **Barredor Probabilístico Activo**: Cronjob adaptativo (ciclo de 100 ms) inspirado en el algoritmo interno de Redis. Muestrea 20 claves aleatorias del índice secundario denso de expiración. Si más del 25% están vencidas, itera inmediatamente dentro de un presupuesto de tiempo de 5 ms, mitigando la retención de memoria huérfana.
- **Índice Denso Swap-and-Pop**: El mantenimiento del índice secundario de expiración se realiza en un array continuo con técnica de eliminación *swap-and-pop* en $O(1)$, evitando huecos y fragmentación de memoria.

### 5. Memory Governor & Políticas de Evicción
- Control dinámico de memoria con umbral `maxmemory` configurable en tiempo de ejecución (`CONFIG SET maxmemory <bytes>`).
- **Pool de Evicción de 16 Candidatos**: Mantiene los mejores candidatos para ser purgados ordenados según la métrica de política seleccionada.
- Políticas soportadas:
  - `noeviction`: Lanza error `-OOM command not allowed when used memory > 'maxmemory'`.
  - `allkeys-lru` / `volatile-lru`: Evicción basada en tiempo de inactividad (*idle time*).
  - `allkeys-lfu` / `volatile-lfu`: Contador probabilístico logarítmico de Morris (0–255) con decaimiento temporal por minutos transcurridos.
  - `volatile-ttl`: Evicción prioritaria de claves con menor TTL restante.
  - `allkeys-random` / `volatile-random`: Muestreo aleatorio uniforme sin reemplazo.

### 6. Primitivas Bloqueantes Asíncronas (`BLPOP`, `BRPOP`)
- Soporte para colas distribuidas basadas en listas.
- Si la lista contiene elementos, realiza extracción inmediata.
- Si la lista está vacía, suspende el socket del cliente sin bloquear el Event Loop de Node.js mediante un registro de consumidores FIFO.
- Al producirse un `LPUSH` o `RPUSH`, el elemento se entrega directamente al consumidor bloqueado más antiguo (`signalPush`) sin escribir temporalmente en la lista.
- Soporte para timeouts de expiración devolviendo `*-1\r\n` y limpieza automática de registros en desconexión súbita del socket.

### 7. Persistencia Dual: AOF, Snapshots RDB Extendidos y `DUMP`/`RESTORE`
- **AOF (Append-Only File)**:
  - Registro de transacciones Write-Ahead Log serializado en formato nativo RESP.
  - Políticas de sincronización configurables: `always` (fsync por comando), `everysec` (flush asíncrono cada segundo), y `no` (delegado al OS).
  - Reescritura atómica en segundo plano (`BGREWRITEAOF`) mediante archivo temporal y renombrado atómico para compactación, preservando también estructuras probabilísticas (`MBbloom--`, `CMSketch-`, `Cuckoo---`, `TopK-`, `TDigest--`), series temporales (`TSDB-TYPE`), documentos JSON (`ReJSON-RL` compactados a `JSON.SET`) y `Streams` sin pérdida de estado.
  - Replay automático al reiniciar el servidor (incluyendo comandos `JSON.*` y `RESTORE` binarios).
- **RDB (Snapshot Binario `REDIS0011` para los 13 tipos de datos)**:
  - Volcado binario compacto con prefijos de longitud y soporte exhaustivo para:
    - Tipos base (`0x00`..`0x04`): Strings, Lists, Sets, Sorted Sets y Hashes.
    - Streams (`0x0F` / `TYPE_STREAM`): preservando entradas binarias y el `lastId` exacto incluso tras recorte `MAXLEN 0`.
    - Módulos Probabilísticos, Analíticos y Documentales (`0x07` / `TYPE_MODULE_2`): codecs binarios deterministas versionados para `MBbloom--` (Bloom Filter), `CMSketch-` (Count-Min Sketch), `Cuckoo---` (Cuckoo Filter), `TopK-` (HeavyKeeper + Min-Heap), `TDigest--` (Streaming Quantile Estimator), `TSDB-TYPE` (RedisTimeSeries con compresión Delta-of-Delta + ZigZag LEB128 varint) y `ReJSON-RL` (RedisJSON con payload UTF-8 enmarcado y validación estricta de longitud), con validación de cotas previa a la asignación de memoria.
  - Expiraciones en milisegundos (`0xFC`) libres de opcodes huérfanos, descarte automático de claves expiradas en carga e integridad asegurada mediante checksum de 64 bits (CRC64).
  - Operaciones síncronas (`SAVE`) y no bloqueantes en background (`BGSAVE`).
- **Migración y Serialización por Clave (`DUMP` / `RESTORE`)**:
  - `DUMP key`: serializa cualquier tipo soportado (incluidos Streams y estructuras probabilísticas) al formato binario oficial `[opcode][payload][uint16LE version=11][uint64LE CRC64]`.
  - `RESTORE key ttl serialized-value [REPLACE] [ABSTTL]`: valida versión y CRC64 antes de mutar el almacenamiento, aplica protección `-BUSYKEY`, soporta TTL relativo o absoluto en milisegundos, revierte memoria limpiamente ante `-OOM`, notifica `WATCH` (OCC) y se propaga en replicación maestro-réplica.

### 8. Replicación Maestro-Réplica (PSYNC v2)
- Replicación continua mediante backlog circular de 1 MB (`master_repl_offset`).
- Negociación de réplicas (`PING` -> `REPLCONF listening-port` -> `REPLCONF capa psync2` -> `PSYNC <replid> <offset>`).
- Soporte para **Sincronización Parcial** (`+CONTINUE`) si la réplica se reconecta dentro de la ventana del backlog, evitando descargas masivas innecesarias.
- Soporte para **Sincronización Completa** (`+FULLRESYNC`) si el offset cayó fuera de la ventana circular.
- Propagación en tiempo real de comandos mutadores a todos los sockets de réplicas conectadas.

### 9. Transacciones y Concurrencia Optimista (OCC)
- Bloques atómicos de ejecución secuencial: `MULTI`, `EXEC`, `DISCARD`.
- Bloqueo optimista mediante `WATCH` y `UNWATCH`: Rastreo de versiones por clave (`keyVersions`). Si una clave observada es modificada por otro cliente antes del `EXEC`, la transacción se aborta de forma segura devolviendo Null Array (`*-1\r\n`).

### 10. Motor de Pub/Sub & Keyspace Event Notifications
- Canales directos (`SUBSCRIBE`, `UNSUBSCRIBE`).
- Canales por patrón glob (`PSUBSCRIBE`, `PUNSUBSCRIBE`).
- Difusión de mensajes (`PUBLISH`) con entrega tanto a suscriptores directos como a patrones coincidentes.
- **Notificaciones de Eventos del Espacio de Claves (`notify-keyspace-events`)**: Emisión reactiva en tiempo real hacia `__keyspace@0__:<key>` y `__keyevent@0__:<event>` integrada con `StorageEngine`, expiración pasiva/activa TTL, evicción por `maxmemory` y mutaciones de colecciones, Streams y RedisJSON.
- Aislamiento estricto de contexto: sockets en modo Pub/Sub solo pueden invocar comandos de suscripción o finalización.

### 11. Redis Streams & Append-Only Message Log
- Log inmutable basado en IDs temporales monótonos (`<msTime>-<seqNumber>`).
- Inserción y generación de IDs (`XADD key [MAXLEN count] ID field value ...`) con autogeneración `*` y validación estricta de orden.
- Consultas de rango por límites inclusivos (`XRANGE`, `XREVRANGE`) con comodines `-` y `+` y paginación `COUNT`.
- Medición de tamaño (`XLEN`) y recorte adaptativo (`MAXLEN`).
- Streaming reactivo asíncrono (`XREAD [COUNT count] [BLOCK ms] STREAMS key id`):
  - Lectura de eventos posteriores a un ID (`$`).
  - Suspensión no bloqueante de sockets TCP cuando no hay eventos disponibles, con despacho reactivo inmediato en el instante en que un productor ejecuta `XADD`.

### 12. Escaneo Incremental de Claves & Cursors
- Iteración sin bloqueo del Event Loop:
  - `SCAN cursor [MATCH pattern] [COUNT count]`: Itera sobre el espacio global de claves sin congelar el hilo único de ejecución (a diferencia de `KEYS *`).
  - `HSCAN key cursor [MATCH pattern] [COUNT count]`: Paginación sobre campos y valores de Hashes.
  - `SSCAN key cursor [MATCH pattern] [COUNT count]`: Paginación sobre miembros de Sets.
  - `ZSCAN key cursor [MATCH pattern] [COUNT count]`: Paginación sobre miembros y puntuaciones de Sorted Sets.
- Retorna tuplas `[nextCursor, [elementos]]`, finalizando cuando el cursor retorna a `"0"`.

### 13. Telemetría de Latencia: Slowlog Engine
- Rastreador de consultas lentas en memoria en un buffer circular (`slowlog-max-len`).
- Umbral configurable en microsegundos (`slowlog-log-slower-than`).
- Comandos soportados:
  - `SLOWLOG GET [count]`: Retorna lista estructurada de comandos con ID secuencial, timestamp UNIX, tiempo de ejecución en microsegundos, argumentos del comando y dirección IP/puerto del socket.
  - `SLOWLOG LEN`: Cardinalidad actual del log de consultas lentas.
  - `SLOWLOG RESET`: Limpieza y reinicio del buffer circular.

### 14. Operaciones Bit a Bit & Bitmaps de Alta Densidad
- Direccionamiento de bits Big-Endian sobre cadenas binarias (Strings).
- Expansión dinámica del buffer según el offset sin alterar los datos precedentes.
- Comandos soportados:
  - `SETBIT key offset value`: Modifica el bit en el offset indicado ($0 \le offset \le 2^{32}-1$) y retorna el valor previo (0 o 1).
  - `GETBIT key offset`: Lee el bit en la posición indicada en tiempo $O(1)$.
  - `BITCOUNT key [start end]`: Algoritmo de conteo de bits (popcount) sobre rangos de bytes completos o negativos.
  - `BITPOS key bit [start [end]]`: Búsqueda eficiente del primer bit establecido en 0 o 1.
  - `BITOP AND|OR|XOR|NOT destkey srckey [srckey ...]`: Operaciones booleanas a nivel de bit sobre múltiples buffers con relleno automático de ceros.

### 15. HyperLogLog: Estimación de Cardinalidad Probabilística
- Estructura de datos probabilística para calcular cardinalidades masivas en espacio constante (12 KB por clave, 16,384 registros de 8 bits).
- Función hash Murmur/SHA-256 de 64 bits con extracción de índice de registro (14 bits) y conteo de ceros precedentes ($1 \le \rho \le 50$).
- Media armónica de Flajolet con corrección de sesgo mediante Linear Counting para rangos pequeños ($V > 0$).
- Margen de error teórico típico de $\approx 0.81\%$ ($1.04 / \sqrt{m}$).
- Comandos soportados:
  - `PFADD key element [element ...]`: Añade elementos al bosque de registros del HLL. Retorna 1 si al menos un registro fue actualizado.
  - `PFCOUNT key [key ...]`: Retorna la cardinalidad estimada. Para múltiples claves, realiza una unión en memoria sin alterar las claves fuente.
  - `PFMERGE destkey srckey [srckey ...]`: Fusiona los registros de múltiples fuentes en la clave destino computando el máximo por registro en $O(m)$.

### 16. Indexación Geoespacial & Búsqueda por Radio (Geohash 52-bit)
- Codificación entrelazada Morton de 52 bits sobre Sorted Sets (EPSG:3857) y cálculo de distancias ortodrómicas por fórmula de Haversine.
- Filtrado por vecindarios de 9 cuadrantes geohash para búsquedas espaciales en $O(\log N + K)$.
- Comandos soportados:
  - `GEOADD key longitude latitude member [longitude latitude member ...]`: Inserta ubicaciones geoespaciales como miembros de un sorted set.
  - `GEOPOS key member [member ...]`: Decodifica el hash de 52 bits y retorna las coordenadas geográficas `[lon, lat]`.
  - `GEODIST key member1 member2 [m|km|ft|mi]`: Calcula la distancia geodésica exacta en la unidad especificada.
  - `GEOSEARCH key FROMLONLAT lon lat BYRADIUS radius m|km|ft|mi`: Búsqueda de miembros dentro de un radio circular.

### 17. Filtros de Bloom Probabilísticos (RedisBloom)
- Estructura probabilística compacta para verificación de pertenencia a conjuntos con cero falsos negativos.
- Doble función hash Kirsch-Mitzenmacher (FNV-1a + Murmur) sobre arrays de bits empaquetados.
- Comandos soportados:
  - `BF.RESERVE key error_rate capacity`: Inicializa un filtro con tasa de error y capacidad estimadas.
  - `BF.ADD key item`: Agrega un elemento al filtro. Retorna 1 si es nuevo, 0 si ya estaba presente.
  - `BF.MADD key item [item ...]`: Inserción por lotes.
  - `BF.EXISTS key item`: Comprueba si el elemento posiblemente pertenece al filtro.
  - `BF.MEXISTS key item [item ...]`: Comprobación por lotes.
  - `BF.INFO key`: Retorna metadatos de capacidad, tamaño en bytes y recuento de inserciones.

### 18. Count-Min Sketch (CMS): Estimación de Frecuencia Probabilística Sublineal (RedisBloom)
- Estructura probabilística sublineal para conteo de frecuencias de eventos en flujos masivos de streaming (heavy hitters y top-K).
- Matriz bidimensional de contadores en `Uint32Array` de dimensiones $w \times d$ indexada por doble hash Kirsch-Mitzenmacher:
  - $w = \lceil 2 / \epsilon \rceil$ (ancho por fila para cota de sobrestimación $\epsilon \cdot N$).
  - $d = \lceil \ln(1 / \delta) / \ln(2) \rceil$ (profundidad de filas para probabilidad de confianza $1 - \delta$).
- Garantía matemática formal: nunca subestima la frecuencia real ($\hat{a}_i \ge a_i$) y el error de sobrestimación está acotado por $\hat{a}_i \le a_i + \epsilon \cdot N$ con probabilidad $\ge 1 - \delta$.
- Comandos soportados:
  - `CMS.INITBYDIM key width depth`: Inicializa un Count-Min Sketch con dimensiones explícitas de ancho y profundidad.
  - `CMS.INITBYPROB key error probability`: Inicializa el sketch derivando automáticamente $w$ y $d$ a partir del error admisible y nivel de certeza.
  - `CMS.INCRBY key item increment [item increment ...]`: Incrementa contadores de uno o varios elementos en lote y devuelve el valor mínimo actualizado.
  - `CMS.QUERY key item [item ...]`: Consulta la estimación de frecuencia de múltiples elementos en tiempo constante $O(d)$.
  - `CMS.INFO key`: Retorna metadatos de ancho, profundidad y total de eventos registrados.
  - `CMS.MERGE destKey numKeys srcKey [srcKey ...] [WEIGHTS weight [weight ...]]`: Fusiona sketches homogéneos con ponderaciones multiplicativas enteras.

### 19. Filtro de Cuckoo Probabilístico con Soporte de Eliminación Dinámica (RedisBloom)
- Estructura probabilística basada en **Cuckoo Hashing** que supera a los Filtros de Bloom al permitir la **eliminación dinámica** de elementos sin reconstruir la estructura y manteniendo una tasa predecible de falsos positivos.
- **Hashing de Desplazamiento Parcial**:
  - Emplea huellas binarias compactas (*fingerprints*) y resolución de doble bucket mediante la propiedad involutiva:
    $$i_2 = (i_1 \oplus \text{hash}(fp)) \pmod m$$
  - Almacena $b=4$ entradas por bucket con desplazamiento en cascada (*kickout eviction chain*) con cota máxima de saltos (500) para garantizar operaciones amortizadas en $O(1)$.
- Comandos soportados:
  - `CF.RESERVE key capacity [BUCKETSIZE size] [MAXITERATIONS max] [EXPANSION exp]`: Inicializa un Cuckoo Filter reservando la potencia de 2 óptima de buckets para minimizar colisiones.
  - `CF.ADD key item`: Inserta un elemento en el filtro, desplazando recursivamente entradas existentes si ambos buckets candidatos están saturados.
  - `CF.ADDNX key item`: Inserción condicional únicamente si el elemento no existe previamente en la estructura.
  - `CF.INSERT key [CAPACITY cap] [NOCREATE] ITEMS item [item ...]`: Inserción de múltiples elementos por lotes con inicialización dinámica opcional.
  - `CF.EXISTS key item`: Verifica la posible membresía de un elemento examinando los dos buckets candidatos.
  - `CF.MEXISTS key item [item ...]`: Comprobación de membresía en lote.
  - `CF.DEL key item`: Elimina una instancia de la huella del elemento en tiempo $O(1)$. Retorna 1 si se eliminó o 0 si no se encontró.
  - `CF.COUNT key item`: Retorna el número de ocurrencias almacenadas de la huella del elemento.
  - `CF.INFO key`: Retorna metadatos de capacidad, tamaño en bytes, número de buckets, filtros y recuento de inserciones y eliminaciones.

### 20. Top-K Heavy Hitters (HeavyKeeper + Min-Heap)
- Estructura probabilística de flujo continuo para identificar los $k$ elementos más frecuentes (*heavy hitters*) en espacio sublineal $O(d \cdot w + k)$, combinando el algoritmo **HeavyKeeper** con un **Min-Heap** acotado de tamaño $k$ e índice inverso $O(1)$.
- **Count-with-Exponential-Decay**:
  - Matriz $d \times w$ de celdas `(fingerprint_32bit, count_32bit)` respaldada por `Uint32Array`.
  - Ante colisiones de huella, los contadores existentes decaen probabilísticamente según $p = \text{decay}^{\text{count}}$, protegiendo a los *elephants* frecuentes mientras descarta rápidamente el ruido de baja frecuencia (*mice*).
- Comandos soportados:
  - `TOPK.RESERVE key topk [width depth decay]`: Inicializa un monitor Top-K (valores por defecto: `width=8`, `depth=7`, `decay=0.9`).
  - `TOPK.ADD key item [item ...]`: Registra elementos con incremento unitario y retorna un array alineado con el nombre del elemento expulsado del Top-K (o `nil` si no hubo desplazamiento).
  - `TOPK.INCRBY key item increment [item increment ...]`: Incrementa frecuencias en lote con enteros positivos y retorna los elementos desplazados.
  - `TOPK.QUERY key item [item ...]`: Verifica en $O(1)$ si cada elemento pertenece actualmente al conjunto Top-K.
  - `TOPK.COUNT key item [item ...]`: Retorna la frecuencia estimada de cada elemento.
  - `TOPK.LIST key [WITHCOUNT]`: Lista el Top-K ordenado de forma descendente por frecuencia, con conteos opcionales.
  - `TOPK.INFO key`: Retorna los parámetros de configuración (`k`, `width`, `depth`, `decay`).

### 21. T-Digest Streaming Quantile Estimator (Escala $k_1$ / p99 y p99.9)
- Estructura probabilística de flujo continuo basada en **Merging T-Digest** de Dunning para estimar percentiles extremos (`p95`, `p99`, `p99.9`), rangos y distribuciones acumuladas en memoria estrictamente acotada $O(\text{compression})$.
- **Función de Escala $k_1$ (Arcsin) & Buffer Flushing**:
  - Emplea $k_1(q, \delta) = \frac{\delta}{2\pi} \arcsin(2q - 1)$, concentrando mayor densidad de centroides en las colas ($q \to 0, q \to 1$) mientras comprime la región central ($q \approx 0.5$).
  - Mantiene un buffer de muestras no fusionadas (`unmerged`) que ejecuta pasadas alternadas izquierda-derecha y derecha-izquierda al vaciarse (`compress`), evitando deriva de cuantización incluso sobre streams ordenados, y registra `min`, `max`, `totalWeight` y `unmergedCount` exactos.
- Comandos soportados:
  - `TDIGEST.CREATE key [COMPRESSION compression]`: Crea un T-Digest con factor de compresión configurable (por defecto `100`).
  - `TDIGEST.ADD key value [value ...]`: Inserta observaciones numéricas en streaming dentro del buffer de centroides.
  - `TDIGEST.QUANTILE key quantile [quantile ...]`: Estima valores para uno o varios cuantiles en $[0, 1]$ (p. ej. `0.5`, `0.99`, `0.999`).
  - `TDIGEST.CDF key value [value ...]`: Estima la función de distribución acumulada empírica para cada valor.
  - `TDIGEST.MIN key` / `TDIGEST.MAX key`: Retornan el mínimo y máximo exactos observados (`nan` si está vacío).
  - `TDIGEST.RANK key value [value ...]` / `TDIGEST.REVRANK key value [value ...]`: Estiman el rango ascendente o descendente de cada valor (`-2` si está vacío, `-1` fuera de límite inferior/superior).
  - `TDIGEST.BYRANK key rank [rank ...]` / `TDIGEST.BYREVRANK key rank [rank ...]`: Estiman el valor asociado a uno o varios rangos enteros no negativos.
  - `TDIGEST.TRIMMED_MEAN key low_cut_quantile high_cut_quantile`: Calcula la media recortada (*trimmed mean*) descartando colas fuera de `[low, high]`.
  - `TDIGEST.RESET key`: Reinicia centroides, buffer y estadísticas manteniendo la compresión configurada.
  - `TDIGEST.INFO key`: Retorna metadatos completos (`Compression`, `Capacity`, `Merged nodes`, `Unmerged nodes`, `Merged weight`, `Unmerged weight`, `Observations`, `Total compressions`, `Memory usage`).
  - `TDIGEST.MERGE destination-key numkeys source-key [source-key ...] [COMPRESSION compression] [OVERRIDE]`: Fusiona múltiples T-Digests conservando exactitud en colas.

### 22. RedisTimeSeries (`TS.*` / `TSDB-TYPE`): Motor de Series Temporales en Memoria
- Motor analítico de series temporales de muestras `(timestamp_ms, float64)` estrictamente ordenadas con búsqueda binaria $O(\log N)$ y agregaciones en ventanas temporales en una sola pasada $O(K)$.
- **Retención Deslizante, Políticas de Duplicados e Índice Secundario de Etiquetas**:
  - Ventana de retención configurable (`RETENTION`) relativa al último timestamp registrado, con poda automática de muestras vencidas y rechazo de muestras fuera de ventana.
  - Seis políticas de resolución ante timestamps duplicados: `BLOCK`, `FIRST`, `LAST`, `MIN`, `MAX` y `SUM` (con anulación puntual por inserción vía `ON_DUPLICATE`).
  - Índice secundario invertido de etiquetas (`label -> value -> Set<key>`) sincronizado automáticamente con `DEL`, `SET`, `FLUSHALL`, expiración TTL, `RESTORE` y carga RDB, soportando filtros `=`, `!=`, existencia (`label!=`, `label=`) y pertenencia a conjunto (`label=(v1,v2)`, `label!=(v1,v2)`).
  - Serialización binaria compacta mediante **Delta-of-Delta + ZigZag LEB128 varint** para timestamps (compresión hasta 1 byte por muestra en cadencias regulares) y `float64` sin pérdida para valores.
- Comandos soportados:
  - `TS.CREATE key [RETENTION ms] [DUPLICATE_POLICY policy] [LABELS label value ...]`: Crea una serie temporal configurada.
  - `TS.ADD key timestamp value [RETENTION ms] [ON_DUPLICATE policy] [DUPLICATE_POLICY policy] [LABELS label value ...]`: Inserta una muestra (`*` genera el epoch actual en ms) con creación automática opcional.
  - `TS.MADD key timestamp value [key timestamp value ...]`: Inserción por lotes sobre múltiples series existentes reportando resultados o errores individuales por entrada.
  - `TS.INCRBY key value [TIMESTAMP ts] [RETENTION ms] [LABELS label value ...]` / `TS.DECRBY ...`: Incrementa o decrementa la última muestra de la serie (actualización in-place si el timestamp coincide).
  - `TS.GET key`: Retorna la última muestra `[timestamp, value]` (o array vacío si no tiene muestras).
  - `TS.RANGE key from to [COUNT count] [ALIGN align] [AGGREGATION type bucketDuration]` / `TS.REVRANGE ...`: Consultas de rango ascendentes o descendentes con agregación por buckets (`avg`, `sum`, `min`, `max`, `count`, `first`, `last`, `range`).
  - `TS.QUERYINDEX filter [filter ...]`: Consulta el índice secundario de etiquetas devolviendo las claves coincidentes ordenadas.
  - `TS.MRANGE from to [COUNT count] [ALIGN align] [AGGREGATION type bucketDuration] [WITHLABELS | SELECTED_LABELS label ...] FILTER filter [filter ...]`: Consulta multi-serie por filtros de etiquetas con proyección de etiquetas y agregaciones.
  - `TS.INFO key`: Retorna metadatos completos (`totalSamples`, `memoryUsage`, `firstTimestamp`, `lastTimestamp`, `retentionTime`, `duplicatePolicy`, `labels`).

### 23. RedisJSON (`JSON.*` / `ReJSON-RL`): Almacén de Documentos JSON con JSONPath
- Motor de documentos JSON en memoria con navegación **JSONPath normalizada (`$`)** sobre rutas con notación punto y corchetes (`$.user.tags[0]`, `$.items[-1]`, `$.items[0:2]`, `$..price`), protección contra contaminación de prototipos (`__proto__`) y reversión atómica ante errores de desbordamiento o `OOM` (`maxmemory`).
- **Serialización Binaria Versionada & Persistencia Dual**:
  - Codificación binaria compacta `RJSN` (`toBinary`/`fromBinary`) integrada en `TYPE_MODULE_2` (`ReJSON-RL`) para snapshots RDB v11 y `DUMP`/`RESTORE`, además de replay completo de mutaciones `JSON.*` en AOF y compactación directa a `JSON.SET key $ <json>` en `BGREWRITEAOF`.
- Comandos soportados:
  - `JSON.SET key path value [NX | XX]` / `JSON.GET key [INDENT s] [NEWLINE s] [SPACE s] [path ...]` / `JSON.MGET key [key ...] path`: Creación, actualización condicional, consulta recursiva y formateo JSON.
  - `JSON.DEL key [path]` (alias `JSON.FORGET`) / `JSON.CLEAR key [path]` / `JSON.TYPE key [path]`: Eliminación de subrutas o clave raíz, limpieza idempotente de contenedores/números e inspección de tipos (`object`, `array`, `string`, `integer`, `number`, `boolean`, `null`).
  - `JSON.NUMINCRBY key path value` / `JSON.NUMMULTBY key path value` / `JSON.TOGGLE key [path]`: Aritmética atómica con verificación de finitud e inversión booleana.
  - `JSON.STRAPPEND key [path] value` / `JSON.STRLEN key [path]`: Concatenación y longitud de cadenas JSON.
  - `JSON.ARRAPPEND key path value ...` / `JSON.ARRINSERT key path index value ...` / `JSON.ARRLEN key [path]` / `JSON.ARRPOP key [path [index]]` / `JSON.ARRINDEX key path value [start [stop]]` / `JSON.ARRTRIM key path start stop`: Manipulación completa de arrays con indexación negativa y comparación estructural profunda.
  - `JSON.OBJKEYS key [path]` / `JSON.OBJLEN key [path]`: Inspección de llaves y cardinalidad de objetos JSON.

### 24. Diagnóstico de Memoria y Codificación
- `MEMORY USAGE key`: Estimación de memoria en bytes consumida por una clave y su estructura interna.
- `OBJECT ENCODING key`: Retorna el tipo de representación interna en memoria (`embstr`, `raw`, `hashtable`, `skiplist`, `quicklist`, `bloomfilter`, `count-min-sketch`, `cuckoofilter`, `topk`, `tdigest`, `timeseries`, `rejson-rl`).
- `DBSIZE`: Retorna el número total de claves presentes en la base de datos.

### 25. Keyspace Event Notifications (`notify-keyspace-events`) & `CONFIG`
- Enrutador de eventos **`KeyspaceNotifier`** acoplado a `PubSubHub` y `StorageEngine` para observar mutaciones, expiraciones y evicciones en tiempo real sin polling:
  - **Canales Keyspace (`K`)**: `__keyspace@0__:<key>` recibe como payload el nombre del evento (`set`, `del`, `expire`, `expired`, `evicted`, `hset`, `lpush`, `json.set`, etc.).
  - **Canales Keyevent (`E`)**: `__keyevent@0__:<event>` recibe como payload el nombre de la clave afectada.
- **Flags soportados y normalización canónica** (deshabilitado `""` por defecto):
  - `K` (Keyspace), `E` (Keyevent), `g` (comandos genéricos: `del`, `expire`, `persist`, `restore`), `$` (Strings/Bitmaps/HLL), `l` (Lists), `s` (Sets), `h` (Hashes), `z` (Sorted Sets), `x` (expiraciones TTL pasivas y activas -> `expired`), `e` (evicciones por `maxmemory` -> `evicted`), `m` (fallos de lectura -> `missed`), y `A` (alias equivalente a `g$lshzxe`; excluye `K`, `E` y `m`).
  - Los strings de configuración se validan y normalizan canónicamente (p. ej. `mAKE` -> `KEAm`, `KEg$lshzxe` -> `KEA`) y omiten eventos durante el replay AOF de arranque y rollbacks `OOM`.
- **Configuración dinámica en tiempo de ejecución (`CONFIG`)**:
  - `CONFIG GET pattern [pattern ...]`: Soporta búsqueda exacta y patrones glob (`*`, `notify-*`, `maxmemory*`) sobre `maxmemory`, `maxmemory-policy` y `notify-keyspace-events`.
  - `CONFIG SET param value [param value ...]`: Validación atómica multiparámetro en vivo sin reinicio (y variable de entorno `NOTIFY_KEYSPACE_EVENTS` al iniciar desde `src/index.ts`).

---

## 🚀 Inicio Rápido

### Requisitos
- **Node.js**: v22.0.0 o superior (con soporte nativo para `--experimental-strip-types`).

### Instalación
No se requiere instalar paquetes npm externos. Clona o ubícate en el directorio del proyecto:

```bash
cd scratch/resp-kv-store
```

### Iniciar el Servidor
```bash
npm start
# O directamente:
node --experimental-strip-types src/index.ts
```

Por defecto, el servidor escuchará en `127.0.0.1:6379`. Puedes configurar variables de entorno para puerto, host y notificaciones keyspace:
```bash
PORT=6380 HOST=0.0.0.0 NOTIFY_KEYSPACE_EVENTS=KEA npm start
```

### Conexión con `redis-cli`
Puedes interactuar con el motor utilizando el cliente oficial de Redis o herramientas de red:

```bash
redis-cli -p 6379 PING
# Salida: PONG

redis-cli -p 6379 SET user:100 "Alice" EX 60
# Salida: OK

redis-cli -p 6379 GET user:100
# Salida: "Alice"

redis-cli -p 6379 XADD events * sensor "thermostat" temp "21.5"
# Salida: "1710000000000-0"

redis-cli -p 6379 XRANGE events - +
# Salida: 1) 1) "1710000000000-0" 2) 1) "sensor" 2) "thermostat" 3) "temp" 4) "21.5"

redis-cli -p 6379 SCAN 0 MATCH user:* COUNT 10
# Salida: 1) "0" 2) 1) "user:100"

redis-cli -p 6379 SLOWLOG LEN
# Salida: (integer) 0

# Bitmaps
redis-cli -p 6379 SETBIT user:active:flags 10 1
# Salida: (integer) 0
redis-cli -p 6379 GETBIT user:active:flags 10
# Salida: (integer) 1
redis-cli -p 6379 BITCOUNT user:active:flags
# Salida: (integer) 1

# HyperLogLog
redis-cli -p 6379 PFADD unique_visitors "192.168.1.1" "192.168.1.2" "192.168.1.1"
# Salida: (integer) 1
redis-cli -p 6379 PFCOUNT unique_visitors
# Salida: (integer) 2

# Count-Min Sketch (CMS)
redis-cli -p 6379 CMS.INITBYPROB page_views 0.001 0.99
# Salida: OK
redis-cli -p 6379 CMS.INCRBY page_views "/docs" 42 "/blog" 15
# Salida: 1) (integer) 42  2) (integer) 15
redis-cli -p 6379 CMS.QUERY page_views "/docs" "/blog" "/missing"
# Salida: 1) (integer) 42  2) (integer) 15  3) (integer) 0

# Cuckoo Filter
redis-cli -p 6379 CF.RESERVE blacklist 10000
# Salida: OK
redis-cli -p 6379 CF.ADD blacklist "bad_ip_192.168.1.1"
# Salida: (integer) 1
redis-cli -p 6379 CF.EXISTS blacklist "bad_ip_192.168.1.1"
# Salida: (integer) 1
redis-cli -p 6379 CF.DEL blacklist "bad_ip_192.168.1.1"
# Salida: (integer) 1
redis-cli -p 6379 CF.EXISTS blacklist "bad_ip_192.168.1.1"
# Salida: (integer) 0

# Top-K Heavy Hitters (HeavyKeeper)
redis-cli -p 6379 TOPK.RESERVE trending_endpoints 3 32 5 0.9
# Salida: OK
redis-cli -p 6379 TOPK.INCRBY trending_endpoints "/api/auth" 120 "/api/orders" 85 "/api/search" 40
# Salida: 1) (nil)  2) (nil)  3) (nil)
redis-cli -p 6379 TOPK.LIST trending_endpoints WITHCOUNT
# Salida: 1) "/api/auth" 2) (integer) 120 3) "/api/orders" 4) (integer) 85 5) "/api/search" 6) (integer) 40

# T-Digest Streaming Quantile Estimator (p99 / p99.9)
redis-cli -p 6379 TDIGEST.CREATE api:latency_ms COMPRESSION 100
# Salida: OK
redis-cli -p 6379 TDIGEST.ADD api:latency_ms 12.4 18.1 24.0 41.2 185.7 420.5
# Salida: OK
redis-cli -p 6379 TDIGEST.QUANTILE api:latency_ms 0.5 0.95 0.99
# Salida: 1) "32.6"  2) "373.54"  3) "420.5"
redis-cli -p 6379 TDIGEST.CDF api:latency_ms 25 200
# Salida: 1) "0.5174418604651163"  2) "0.8400334448160535"
redis-cli -p 6379 TDIGEST.TRIMMED_MEAN api:latency_ms 0.1 0.9
# Salida: "67.25"
redis-cli -p 6379 TDIGEST.INFO api:latency_ms
# Salida: Compression 100, Capacity 200, Observations 6, ...

# RedisTimeSeries (TSDB-TYPE)
redis-cli -p 6379 TS.CREATE sensor:temp:1 RETENTION 60000 DUPLICATE_POLICY LAST LABELS metric temp region us-east
# Salida: OK
redis-cli -p 6379 TS.ADD sensor:temp:1 1000 21.5
# Salida: (integer) 1000
redis-cli -p 6379 TS.ADD sensor:temp:1 1500 23.5
# Salida: (integer) 1500
redis-cli -p 6379 TS.RANGE sensor:temp:1 - + AGGREGATION avg 1000
# Salida: 1) 1) (integer) 1000  2) "22.5"
redis-cli -p 6379 TS.QUERYINDEX metric=temp region=us-east
# Salida: 1) "sensor:temp:1"
redis-cli -p 6379 TS.MRANGE - + WITHLABELS FILTER metric=temp
# Salida: 1) 1) "sensor:temp:1"  2) 1) 1) "metric" 2) "temp" ...

# RedisJSON (ReJSON-RL + JSONPath)
redis-cli -p 6379 JSON.SET user:1 $ '{"name":"Ada","tags":["sys","net"],"items":[{"price":10},{"price":25}],"active":true}'
# Salida: OK
redis-cli -p 6379 JSON.GET user:1 $.tags[0] $.items[-1].price
# Salida: "{\"$.tags[0]\":[\"sys\"],\"$.items[-1].price\":[25]}"
redis-cli -p 6379 JSON.NUMINCRBY user:1 '$..price' 5
# Salida: "[15,30]"
redis-cli -p 6379 JSON.ARRAPPEND user:1 $.tags '"resp"'
# Salida: 1) (integer) 3
redis-cli -p 6379 JSON.OBJKEYS user:1 $
# Salida: 1) 1) "name" 2) "tags" 3) "items" 4) "active"
redis-cli -p 6379 JSON.TOGGLE user:1 $.active
# Salida: 1) (integer) 0

# Keyspace Event Notifications & CONFIG
redis-cli -p 6379 CONFIG SET notify-keyspace-events KEA
# Salida: OK
redis-cli -p 6379 CONFIG GET notify-keyspace-events
# Salida: 1) "notify-keyspace-events"  2) "KEA"
redis-cli -p 6379 PSUBSCRIBE '__keyspace@0__:*' '__keyevent@0__:*'

# Serialización binaria por clave (DUMP / RESTORE) y snapshot RDB
redis-cli -p 6379 DUMP trending_endpoints
redis-cli -p 6379 RESTORE trending_endpoints_backup 60000 "<payload-binario>" REPLACE

redis-cli -p 6379 SAVE
redis-cli -p 6379 INFO
```

---

## 🧪 Pruebas Unitarias y de Integración

El proyecto incluye 29 archivos de pruebas (45 suites) con **227 pruebas automatizadas** que cubren todas las ramas del sistema:

```bash
npm test
```

### Desglose de Cobertura de Suites:
1. `tests/resp.test.ts`: Parser, serializer, chunking TCP, pipelining, telnet inline, cadenas binarias.
2. `tests/storage.test.ts`: Operaciones CRUD, NX/XX, evicción pasiva y barredor activo TTL.
3. `tests/skiplist.test.ts`: Inserción, desempate lexicográfico, eliminación y slicing de rangos.
4. `tests/polymorphic.test.ts`: Hashes, Lists, Sets y Sorted Sets con validación `-WRONGTYPE`.
5. `tests/aof.test.ts`: Escritura síncrona/asíncrona, fsync y atomic background rewrite (`BGREWRITEAOF`).
6. `tests/transactions.test.ts`: `MULTI`, `EXEC`, `DISCARD`, `WATCH`, abortos CAS por dirty flag y concurrencia.
7. `tests/pubsub.test.ts`: Canales directos, patrones glob, difusión múltiple y limpieza de sockets.
8. `tests/replication.test.ts`: Handshake, circular ring buffer, sincronización parcial vs completa y propagación.
9. `tests/eviction.test.ts`: Pool de 16 candidatos, Morris LFU, temporal decay, LRU y volatile-TTL.
10. `tests/blocking.test.ts`: `BLPOP`/`BRPOP`, entrega FIFO reactiva a clientes suspendidos y expiración de timeouts.
11. `tests/rdb.test.ts`: Codificación binaria, CRC64, persistencia en disco atómica, `SAVE` y `BGSAVE`.
12. `tests/streams.test.ts`: `XADD`, `XRANGE`, `XREVRANGE`, `XLEN`, y `XREAD` con timeout y bloqueo reactivo.
13. `tests/scan.test.ts`: `SCAN`, `HSCAN`, `SSCAN`, `ZSCAN` con paginación cursor, `MATCH` y `COUNT`.
14. `tests/slowlog.test.ts`: Buffer circular, filtrado de umbral de microsegundos y comandos `SLOWLOG`.
15. `tests/integration.test.ts`: Ciclo de vida completo end-to-end sobre sockets TCP reales.
16. `tests/bitmap.test.ts`: Direccionamiento de bits Big-Endian, popcount 8-bit, bitpos y operaciones booleanas (`AND`, `OR`, `XOR`, `NOT`).
17. `tests/hll.test.ts`: Estimación probabilística HLL, linear counting, convergencia de error $< 2\%$, unión y fusión de registros.
18. `tests/bloom.test.ts`: Filtros de Bloom probabilísticos, inserciones masivas MADD y verificación de falso positivo.
19. `tests/cms.test.ts`: Count-Min Sketch, convergencia de frecuencias, merges ponderados y telemetría.
20. `tests/geo.test.ts`: Indexación geoespacial, geohashes de 52 bits y búsqueda por radio geodésico Haversine.
21. `tests/cuckoo.test.ts`: Cuckoo Filter con hashing de desplazamiento parcial, eliminación dinámica y comandos RESP en vivo.
22. `tests/topk.test.ts`: Top-K HeavyKeeper (decaimiento exponencial, Min-Heap, ciclo de vida en `StorageEngine`, persistencia/compactación AOF, transacciones OCC y comandos `TOPK.*` en vivo).
23. `tests/rdb_extended.test.ts`: Codecs binarios deterministas, snapshots RDB v11 para `TYPE_STREAM` y `TYPE_MODULE_2` (`BloomFilter`, `CountMinSketch`, `CuckooFilter`, `TopK`), detección de corrupción/opcodes huérfanos, comandos `DUMP`/`RESTORE` (con `REPLACE`, `ABSTTL`, `-BUSYKEY`, rollback OOM, `WATCH` OCC), compactación AOF probabilística y replicación TCP en vivo.
24. `tests/tdigest.test.ts`: T-Digest Streaming Quantile Estimator (escala $k_1$, precisión en colas p99/p99.9 con memoria acotada, `CDF`/`RANK`/`BYRANK`/`TRIMMED_MEAN`/`MERGE`, serialización binaria, ciclo de vida en `StorageEngine`, persistencia RDB/DUMP/RESTORE/AOF y suite completa `TDIGEST.*` sobre socket TCP en vivo).
25. `tests/timeseries.test.ts`: RedisTimeSeries (`TSDB-TYPE`): ventana de retención, 6 políticas de duplicados, 8 agregaciones por bucket y modos `ALIGN`, filtros e índice secundario de etiquetas, serialización binaria Delta-of-Delta varint, ciclo de vida en `StorageEngine`, persistencia RDB/DUMP/RESTORE/AOF y suite completa `TS.*` sobre socket TCP en vivo.
26. `tests/json.test.ts`: RedisJSON (`ReJSON-RL`): resolución JSONPath normalizada (`$`, punto/corchetes, índices negativos, slices, uniones, descenso recursivo `$..`), operaciones sobre números/booleanos/strings/arrays/objetos, codec binario `RJSN`, ciclo de vida en `StorageEngine` con `OOMError` rollback, persistencia RDB/DUMP/RESTORE/AOF y suite completa `JSON.*` sobre socket TCP en vivo con transacciones OCC.
27. `tests/keyspace.test.ts`: Keyspace Event Notifications (`notify-keyspace-events`): parser/normalizador de flags (`K`, `E`, `g`, `$`, `l`, `s`, `h`, `z`, `x`, `e`, `m`, `A`), filtrado por categoría en `KeyspaceNotifier`, emisión en `StorageEngine` (strings, colecciones, Streams, JSON, expiración TTL pasiva/activa `expired` y evicción `evicted`), exclusión en replay AOF y pruebas end-to-end TCP con `CONFIG GET`/`CONFIG SET` y `PSUBSCRIBE`.

**Resultado de ejecución**: `227 pass, 0 fail (100% éxito)`.

---

## 📊 Benchmarks de Rendimiento

Puedes ejecutar el arnés de benchmark nativo incluido en el proyecto:

```bash
npm run bench
```

### Resultados Obtenidos (Entorno de Referencia Node.js 22 sobre Windows Loopback):

| Operación | Volumen Evaluado | Tiempo Total | Rendimiento (Throughput) | Latencia Media |
| :--- | :--- | :--- | :--- | :--- |
| **PING** | 10,000 comandos | 544 ms | **18,383 ops/sec** | ~54 µs / op |
| **GET** | 10,000 comandos | 676 ms | **14,784 ops/sec** | ~67 µs / op |
| **SET** | 10,000 comandos | 1,023 ms | **9,767 ops/sec** | ~102 µs / op |
| **HSET** | 10,000 comandos | 666 ms | **15,011 ops/sec** | ~66 µs / op |
| **PIPELINE (Batch 100)** | 50,000 comandos | 1,422 ms | **35,152 ops/sec** | ~28 µs / op |

---

## 📁 Estructura del Código

```
resp-kv-store/
├── benchmarks/
│   └── bench.ts                 # Arnés de pruebas de rendimiento sobre TCP
├── src/
│   ├── index.ts                 # Punto de entrada principal y servidor CLI
│   ├── server.ts                # Servidor TCP, despacho de comandos y ciclo de vida
│   ├── blocking/                # Subsistema de operaciones bloqueantes (BLPOP, BRPOP)
│   │   ├── manager.ts
│   │   └── types.ts
│   ├── eviction/                # Gobernador de memoria, políticas LRU/LFU y pool de candidatos
│   │   ├── governor.ts
│   │   ├── lfu.ts
│   │   ├── pool.ts
│   │   └── types.ts
│   ├── pubsub/                  # Engine de mensajería Pub/Sub, patrones glob y keyspace notifications
│   │   ├── hub.ts
│   │   ├── keyspace.ts          # Parser de flags notify-keyspace-events y KeyspaceNotifier
│   │   └── types.ts
│   ├── replication/             # Replicación Maestro-Réplica, circular backlog y PSYNC2
│   │   ├── backlog.ts
│   │   ├── manager.ts
│   │   └── types.ts
│   ├── resp/                    # Parser streaming y serializador del protocolo RESP2
│   │   ├── parser.ts
│   │   ├── serializer.ts
│   │   └── types.ts
│   ├── storage/                 # Engine en memoria, SkipList, persistencia AOF y RDB
│   │   ├── aof.ts
│   │   ├── bitmap.ts            # Manipulación de bits, popcount y operaciones booleanas
│   │   ├── bloom.ts             # Filtro de Bloom probabilístico (Kirsch-Mitzenmacher)
│   │   ├── cms.ts               # Count-Min Sketch probabilístico sublineal
│   │   ├── cuckoo.ts            # Filtro de Cuckoo probabilístico con eliminación dinámica y kickouts
│   │   ├── engine.ts            # Motor de almacenamiento polimórfico y TTL
│   │   ├── geo.ts               # Indexación geoespacial con codificación Geohash 52-bit
│   │   ├── hll.ts               # HyperLogLog de 16,384 registros y media armónica
│   │   ├── json.ts              # RedisJSON (ReJSON-RL) con JSONPath, mutaciones atómicas y codec binario
│   │   ├── rdb.ts               # Encoder/Decoder RDB v11 (core, TYPE_STREAM, TYPE_MODULE_2) y DUMP/RESTORE
│   │   ├── rdb_types.ts         # Constantes, opcodes RDB v11 y etiquetas de módulos probabilísticos
│   │   ├── skiplist.ts
│   │   ├── stream.ts
│   │   ├── tdigest.ts           # T-Digest Streaming Quantile Estimator (escala k1 arcsin)
│   │   ├── timeseries.ts        # RedisTimeSeries (retención, agregaciones, etiquetas y Delta-of-Delta)
│   │   ├── topk.ts              # Top-K HeavyKeeper con decaimiento exponencial y Min-Heap acotado
│   │   └── types.ts
│   ├── telemetry/               # Telemetría de latencia y monitoreo de Slowlog
│   │   └── slowlog.ts
│   └── transactions/            # Engine de transacciones MULTI/EXEC y bloqueo optimista WATCH
│       ├── manager.ts
│       └── types.ts
├── tests/                       # 29 archivos de pruebas unitarias y de integración (227 tests)
├── package.json
└── tsconfig.json
```

---

## 📄 Licencia

MIT

