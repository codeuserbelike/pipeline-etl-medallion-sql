"""Punto de entrada CLI para el pipeline ETL Medallion Lakehouse."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from src.charts import generate_medallion_charts
from src.data_generator import generate_synthetic_batches, persist_raw_batches
from src.html_report import render_html_report
from src.pipeline import fetch_analytics_payload, run_medallion_pipeline


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Ejecuta el pipeline Medallion Lakehouse (Bronze -> Silver -> Gold) para Banco Andino Digital."
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("reports"),
        help="Directorio de salida para SQLite, JSON y reporte HTML (por defecto: reports).",
    )
    parser.add_argument(
        "--img-dir",
        type=Path,
        default=Path("docs/img"),
        help="Directorio de salida para los graficos PNG (por defecto: docs/img).",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Semilla deterministica para la generacion de lotes sinteticos.",
    )
    parser.add_argument(
        "--skip-charts",
        action="store_true",
        help="Omite la generacion de graficos PNG (util en pruebas rapidas).",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    output_dir: Path = args.output_dir
    output_dir.mkdir(parents=True, exist_ok=True)

    db_path = output_dir / "medallion_lakehouse.db"
    raw_dir = output_dir / "raw"
    json_path = output_dir / "resumen_medallion.json"
    html_path = output_dir / "reporte_medallion.html"

    batches = generate_synthetic_batches(seed=args.seed)
    persist_raw_batches(batches, raw_dir)

    summary = run_medallion_pipeline(db_path=db_path, batches=batches)
    payload = fetch_analytics_payload(db_path=db_path, summary=summary)

    with json_path.open("w", encoding="utf-8") as fh:
        json.dump(payload, fh, ensure_ascii=False, indent=2)

    render_html_report(payload, html_path)

    if not args.skip_charts:
        generate_medallion_charts(payload, args.img_dir)

    s = payload["summary"]
    print(
        f"[OK] Medallion ETL completado | run_id={s['run_id']} | "
        f"Bronze={s['bronze_total_events']} | Silver={s['silver_total_valid']} | "
        f"Dedup={s['deduped_total']} | Quarantine={s['silver_quarantine']} | "
        f"Diff={s['reconciliation_diff_cop']:.2f} COP | "
        f"Duracion={s['total_duration_ms']:.2f} ms"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
