# Pipeline ETL Medallion Lakehouse (`Bronze → Silver → Gold`)

![CI](https://img.shields.io/badge/CI-GitHub%20Actions-2088FF?logo=githubactions&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![SQLite](https://img.shields.io/badge/SQL-SQLite3-003B57?logo=sqlite&logoColor=white)
![Tests](https://img.shields.io/badge/pytest-8%20passed-34d399?logo=pytest&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-fbbf24)

Pipeline deterministico de **Ingenieria de Datos** con arquitectura **Medallion Lakehouse (`Bronze → Silver → Gold`)** en **Python + SQLite**, **Data Contracts declarativos**, **inmutabilidad en Bronze**, **idempotencia estricta** y **auditoria/linaje completo** para el caso sintetico **Banco Andino Digital** (moneda `COP`, cero PII real).

---

## Arquitectura

```mermaid
flowchart LR
    A["3 Lotes Crudos\n(CSV + JSON, 6,000 eventos)"] --> B["CAPA BRONZE\nbronze_transactions\nbronze_disputes\n(Inmutable / Append-Only)"]
    B --> C{"DataContractValidator\n(Reglas declarativas)"}
    C -->|"Validos"| D["CAPA SILVER\nsilver_transactions\nsilver_disputes\n(Dedup + UPSERT Idempotente)"]
    C -->|"Invalidos"| Q["silver_quarantine\n(rule + reason + raw_payload)"]
    D --> E["CAPA GOLD\ngold_daily_channel_kpis\ngold_customer_360\ngold_dispute_summary"]
    B -.-> L["etl_lineage_runs\n(Auditoria y SLA)"]
    D -.-> L
    E -.-> L
```

---

## Metricas Verificadas de Ejecucion (`seed=42`)

| Metrica | Valor verificado |
|---|---|
| Lotes incrementales procesados | 3 (`batch_2026_12_26`, `batch_2026_12_27`, `batch_2026_12_28`) |
| Eventos crudos en **Bronze** | **6,000** (`5,700` transacciones + `300` disputas) |
| Registros limpios unicos en **Silver** | **5,292** (`5,040` transacciones + `252` disputas) |
| Duplicados eliminados (reintentos) | **384** (`360` transacciones + `24` disputas) |
| Registros aislados en **Quarantine** | **324** (`300` transacciones + `24` disputas) |
| Filas generadas en **Gold Marts** | **494** (`15` daily channel KPIs + `420` Customer 360 + `59` dispute summary) |
| Volumen total en **Silver** | `$1,522,173,096.76 COP` |
| Volumen total en **Gold** | `$1,522,173,096.76 COP` |
| Diferencia de reconciliacion (`Silver - Gold`) | **`$0.00 COP`** |
| Cumplimiento de SLA por etapa (`<= 5,000 ms`) | **13 / 13 etapas OK** |
| Suite de pruebas (`pytest -v`) | **8 / 8 passed** |

---

## Resultados Visuales

### 1. Embudo Medallion (`Bronze → Silver → Gold`)
![Embudo Medallion](./docs/img/01_embudo_medallion_bronze_silver_gold.png)

### 2. Violaciones de Data Contracts por Regla y Lote
![Violaciones Data Contracts](./docs/img/02_violaciones_data_contracts.png)

### 3. Gold Mart KPIs por Canal Bancario
![Gold KPIs por Canal](./docs/img/03_kpis_gold_por_canal.png)

---

## Desglose de Gold Mart: Totales por Canal

| Canal | Transacciones | Volumen Total (COP) | Aprobacion | Disputas | Tasa de Disputa |
|---|---:|---:|---:|---:|---:|
| `web` | 1,163 | $588,850,924.76 | 86.59% | 67 | 5.76% |
| `app_movil` | 2,164 | $531,581,855.14 | 87.43% | 99 | 4.57% |
| `cajero` | 544 | $186,876,617.82 | 85.48% | 24 | 4.41% |
| `pos` | 771 | $146,726,630.22 | 87.81% | 39 | 5.06% |
| `corresponsal` | 398 | $68,137,068.82 | 87.94% | 23 | 5.78% |

---

## Desglose de Segmentos (`gold_customer_360`)

| Segmento | Clientes | Gasto Total (COP) | Ticket Promedio (COP) |
|---|---:|---:|---:|
| `VIP` | 211 | $976,225,316.61 | $333,424.33 |
| `Preferente` | 184 | $512,021,181.87 | $277,337.69 |
| `Masivo` | 25 | $33,926,598.28 | $219,958.06 |

---

## Seguridad y Calidad de Codigo

- Consultas SQL **100% parametrizadas** (`?` placeholders) — cero interpolacion de datos en SQL.
- Escape estricto en reportes HTML con `html.escape(..., quote=True)`.
- Sin sentencias `assert` en `src/` ni `main.py` (se lanzan excepciones explicitas).
- Pipeline CI con `permissions: contents: read`, analisis estatico **Bandit** (`-ll`), ejecucion completa del ETL y `pytest -v`.
- Datos **100% sinteticos** (`Banco Andino Digital`, sin PII ni credenciales).

---

## Uso Rapido

```bash
# Ejecutar pipeline completo (SQLite + JSON + HTML + 3 graficos PNG)
python main.py --output-dir reports

# Ejecutar suite de pruebas
python -m pytest -v
```

---

## Estructura del Proyecto

```text
pipeline-etl-medallion-sql/
├── src/
│   ├── data_generator.py   # Generador deterministico de 3 lotes (CSV + JSON)
│   ├── medallion_db.py     # Esquema SQLite Bronze/Silver/Gold + triggers inmutables
│   ├── pipeline.py         # DataContractValidator, ETL idempotente y linaje
│   ├── charts.py           # 3 visualizaciones dark-theme de alta resolucion
│   └── html_report.py      # Reporte ejecutivo HTML con html.escape
├── tests/
│   └── test_medallion.py   # 8 pruebas de inmutabilidad, contratos, idempotencia y SQL
├── docs/img/               # Graficos PNG embebidos en este README
├── reports/
│   └── resumen_medallion.json  # Resumen estructurado versionado
├── main.py                 # CLI principal (--output-dir)
├── GUIA_APRENDIZAJE.md      # Guia tecnica + 6 preguntas de entrevista
└── requirements.txt
```

## Licencia

MIT License — Copyright (c) 2026 Orlando Mo Chen.
