# Guia de Aprendizaje: Medallion Lakehouse (`Bronze → Silver → Gold`)

Esta guia resume los conceptos de **Ingenieria de Datos** implementados en este proyecto y responde **6 preguntas reales de entrevista tecnica** basadas directamente en la arquitectura de **Banco Andino Digital**.

---

## 1. Arquitectura Medallion

- **Bronze (Crudo e Inmutable):** Aterriza cada evento exactamente como llega del origen (`CSV`/`JSON`), agregando metadatos tecnicos (`batch_id`, `source_name`, `batch_row_num`, `ingested_at`, `row_hash`). En este proyecto se protege con triggers SQLite `BEFORE UPDATE` y `BEFORE DELETE` que lanzan `RAISE(ABORT, ...)`.
- **Silver (Limpio y Confiable):** Aplica validacion de **Data Contracts**, canonizacion (mayusculas/minusculas, fechas ISO-8601 UTC, montos redondeados) y deduplicacion por clave de negocio (`tx_id`, `dispute_id`). Los registros invalidos no se pierden ni rompen el pipeline: se enrutan a `silver_quarantine`.
- **Gold (Analitico y Agregado):** Construye *data marts* orientados al negocio (`gold_daily_channel_kpis`, `gold_customer_360`, `gold_dispute_summary`) que reconcilian al centavo contra Silver (`$0.00 COP` de diferencia).

## 2. Data Contracts Declarativos

Un **Data Contract** define explicitamente que se considera un registro valido antes de entrar a Silver:
- Campos obligatorios no nulos ni vacios (`tx_id`, `customer_id`, `event_timestamp`, `amount_cop`, `currency`, `channel`, `merchant_category`, `status`).
- Regla de negocio financiera: `0 < amount_cop < 500_000_000` y `currency = 'COP'`.
- Catalogos cerrados: canales permitidos (`app_movil`, `web`, `cajero`, `corresponsal`, `pos`) y estados validos (`APPROVED`, `DECLINED`, `PENDING`).
- Formato temporal ISO-8601 valido.

Cuando un registro falla una regla, se almacena en `silver_quarantine` junto con `contract_rule`, `rejection_reason` y `raw_payload` para diagnostico y reprocesamiento.

## 3. Idempotencia

Un pipeline es **idempotente** si ejecutar el mismo lote *N* veces produce exactamente el mismo estado final en la base de datos:
- **Bronze:** clave unica `(batch_id, source_name, batch_row_num)` con `INSERT OR IGNORE`.
- **Silver:** clave primaria `tx_id` / `dispute_id` con `INSERT ... ON CONFLICT(...) DO UPDATE`.
- **Quarantine:** clave unica `(batch_id, entity_type, row_hash, contract_rule)` con `INSERT OR IGNORE`.
- **Gold:** reconstruccion atomica dentro de la transaccion SQLite (`DELETE` + `INSERT ... SELECT`).

## 4. Linaje y Observabilidad (`etl_lineage_runs`)

Cada ejecucion registra una fila por `(lote, capa, entidad)` con `rows_in`, `rows_valid`, `rows_deduped`, `rows_quarantined`, `rows_out`, `duration_ms` y `sla_ok`. Esto permite auditar exactamente donde entro, se filtro o se duplico cada registro.

---

## 5. Seis Preguntas de Entrevista Tecnica (con respuestas basadas en este proyecto)

### P1. ¿Por que no eliminar los datos sucios directamente en la ingesta en lugar de usar Bronze + Quarantine?
**Respuesta:** Porque eliminarlos destruye la trazabilidad. En banca y auditoria financiera necesitas demostrar que ocurrio con cada evento recibido. Al guardar el crudo inmutable en `bronze_*` y aislar violaciones en `silver_quarantine` con `contract_rule` y `raw_payload`, el equipo puede corregir reglas o bugfixes del productor y reprocesar sin perder informacion.

### P2. ¿Como garantizaste la idempotencia si un orquestador (como Airflow) reintenta el mismo lote?
**Respuesta:** Con restricciones unicas y upserts deterministas en cada capa: en Bronze `(batch_id, source_name, batch_row_num)` con `INSERT OR IGNORE` (preserva reintentos legitimos dentro del mismo lote pero ignora re-ejecuciones completas), en Silver `ON CONFLICT(tx_id) DO UPDATE`, y en Gold recomputacion atomica desde Silver. La prueba `test_strict_idempotency_on_rerun` comprueba 0 filas extra y exactamente el mismo volumen total en COP.

### P3. ¿Cual es la diferencia entre deduplicar por `row_hash` vs por clave de negocio (`tx_id`)?
**Respuesta:** `row_hash` detecta filas identicas byte a byte, mientras que la clave de negocio (`tx_id`) tambien captura actualizaciones de estado (por ejemplo, una transaccion que llega primero `PENDING` y luego `APPROVED`). Por eso Silver hace deduplicacion y `ON CONFLICT(tx_id) DO UPDATE` sobre `tx_id`, mientras conserva `row_hash` para auditoria y cuarentena.

### P4. ¿Como verificas que tus tablas Gold no tienen errores de agregacion o *fan-out* por `JOIN`?
**Respuesta:** Separando las agregaciones en CTEs antes de hacer el `JOIN` (`tx_agg` y `dsp_agg` por `(event_date, channel)` en `gold_daily_channel_kpis`), y ejecutando una prueba de reconciliacion automatica (`test_gold_reconciles_exactly_with_silver`) que exige `SUM(gold.total_volume_cop) == SUM(silver.amount_cop)` con diferencia de `$0.00 COP`.

### P5. ¿Por que los triggers de inmutabilidad en SQLite estan en `bronze_*` y no en `silver_*`?
**Respuesta:** Bronze representa la fuente historica auditable (*append-only*): nunca debe mutar una vez aterrizada. Silver, en cambio, representa el estado canonico actual de cada entidad y si necesita `UPSERT` cuando llegan actualizaciones o correcciones de lotes posteriores.

### P6. ¿Como evitas vulnerabilidades de seguridad comunes en pipelines ETL y reportes?
**Respuesta:** Parametrizando el 100% de las consultas SQL con marcadores `?` (previene inyeccion SQL), escapando todo valor dinamico en HTML con `html.escape(..., quote=True)` (previene XSS), evitando `assert` en codigo de produccion y ejecutando `bandit -r src main.py -ll` automaticamente en GitHub Actions.
