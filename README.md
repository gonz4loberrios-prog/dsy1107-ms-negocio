# dsy1107-ms-negocio — Procesador 2 (Kafka Streams)

Consume `ventas-validadas`, deduplica, calcula el total de cada venta y publica dos salidas:

```
ventas-validadas
      │
      ▼
  deduplicar (eventId, state store 7 días)
      │
      ├──► ventas-procesadas   (1 venta final por evento, key = correlationId)
      │
      └──► ventanas 60 s (gracia 120 s) por tienda y eventTime
                └──► ventas-agregadas   (total + cantidad por tienda y ventana)
```

## Decisiones de diseño

### Deduplicación por `eventId`
- `VentaProcessor` guarda cada `eventId` en un **state store `KeyValue` persistente con changelog** (RocksDB), replicado con **RF=2** (topics internos).
- Alcance de **7 días** (`app.idempotencia.retencion-horas=168`).
- Purga periódica cada 10 minutos por **wall-clock time** (`PunctuationType.WALL_CLOCK_TIME`) para acotar el crecimiento del store.
- Como el evento siempre lleva la misma clave (`storeId`), cae en la misma partición y el store local detecta el duplicado.
- **Límite declarado:** un duplicado más viejo que el alcance de retención ya no se detecta y pasaría.

### `eventTime` como tiempo de la ventana
- Extractor propio (`EventTimeExtractor`) que lee `eventTime` del JSON.
- Se adjunta explícitamente a la fuente: `Consumed.with(...).withTimestampExtractor(...)`.
- Si no se puede leer, cae al timestamp del registro.
- Ventanas de **60 s con 120 s de gracia**, configurables.

### Tardíos
- Dentro de la gracia: entran al agregado.
- Más allá de la gracia: la venta **igual se procesa** (sale a `ventas-procesadas`), pero **no altera** el agregado ya emitido. Streams lo registra como `Skipping record for expired window` (dropped-records).

### `exactly_once_v2`
- `processing.guarantee: exactly_once_v2`: no se pierden ni duplican salidas al reintentar.
- Los topics internos usan RF=2 (`spring.kafka.streams.replication-factor`), y el compose ya define `transaction.state.log.replication.factor=2`.

### Regla de negocio de ejemplo
- **10 % de descuento si el subtotal ≥ 50.000** (`app.negocio.*`). Cambiable por configuración.

### Observabilidad
- Métricas Micrometer: `ventas.procesadas` y `ventas.duplicadas`, expuestas en `/actuator/metrics`.

### Agregado
- Acumulador `"cantidad;total"` en texto, sin serde propio; el total sale de la venta ya procesada.
- `suppress(untilWindowCloses)`: el agregado de una ventana se emite recién cuando la ventana cierra (fin + gracia).
- Salida de `ventas-agregadas` (clave = `storeId`):

```json
{"schemaVersion":1,"storeId":"tienda-01","windowStart":"...","windowEnd":"...","count":2,"totalAmount":55000.00}
```

- El stream time avanza **por partición/tarea**: un evento de otra tienda que cae en otra partición no cierra ventanas de esta.

## Código

| Archivo | Rol |
|---|---|
| `EventTimeExtractor` | usa `eventTime` del JSON como tiempo de la ventana |
| `VentaProcessor` | dedup por `eventId` + subtotal/descuento/total + métricas |
| `NegocioTopology` | topología: `ventas-procesadas` y `ventas-agregadas` |
| `VentaTopologyTest` | pruebas de topología con `TopologyTestDriver` |

## Configuración

| Variable | Default |
|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092,localhost:9093` |
| `SERVER_PORT` | `8083` |
| `STATE_DIR` | `./state` |
| `TOPIC_VALIDADAS` | `ventas-validadas` |
| `TOPIC_PROCESADAS` | `ventas-procesadas` |
| `TOPIC_AGREGADAS` | `ventas-agregadas` |

En `application.yml`: `app.negocio.descuento-umbral`, `app.negocio.descuento-porcentaje`, `app.idempotencia.retencion-horas`, `app.ventana.tamano-segundos`, `app.ventana.gracia-segundos`.

## Ejecutar

```powershell
# 1) Infra (Kafka + ZooKeeper + Postgres) y topics
cd ..\dsy1107-infra
docker compose up -d
powershell -ExecutionPolicy Bypass -File .\scripts\create-topics.ps1

# 2) Servicio
cd ..\dsy1107-ms-negocio
.\mvnw.cmd spring-boot:run
```

El estado local de Streams queda en `state/` (ignorado por git).

## Reset tras cambios de topología

Kafka Streams conserva el estado de los stores internos en sus topics `*-changelog`.
Si cambia la topología (nodos, stores o agregados) y se reutiliza el mismo `application-id`,
puede restaurar estado viejo (por ejemplo, el buffer de `suppress`).

En desarrollo, después de un cambio así:

1. Detener el servicio (idealmente con `Ctrl+C`, para un shutdown limpio).
2. Borrar los topics internos `ms-negocio-*`.
3. Borrar la carpeta `state/`.
4. Volver a arrancar.

Los offsets de `ventas-validadas` ya están commiteados, así que no se reprocesa el histórico.

## Pruebas

```powershell
.\mvnw.cmd test
```

- `VentaTopologyTest`: total, descuento en el umbral, clave `correlationId`, dedup por `eventId`, cierre de ventana y tardío fuera de gracia.
- `MsNegocioApplicationTests`: carga del contexto Spring sin arrancar Streams.
