"""Generador del reporte ejecutivo HTML autocontenido con escape estricto contra XSS."""

from __future__ import annotations

import html
from pathlib import Path
from typing import Any


def _esc(value: Any) -> str:
    return html.escape(str(value), quote=True)


def render_html_report(payload: dict[str, Any], output_path: Path | str) -> Path:
    """Genera `reporte_medallion.html` con escaping estricto via `html.escape(..., quote=True)`."""
    s = payload["summary"]
    target = Path(output_path)
    target.parent.mkdir(parents=True, exist_ok=True)

    channel_rows_html = "\n".join(
        f"<tr>"
        f"<td>{_esc(row['channel'])}</td>"
        f"<td>{int(row['total_transactions']):,}</td>"
        f"<td>${float(row['total_volume_cop']):,.2f}</td>"
        f"<td>{float(row['approval_rate_pct']):.2f}%</td>"
        f"<td>{int(row['dispute_count']):,}</td>"
        f"<td>{float(row['dispute_rate_pct']):.2f}%</td>"
        f"</tr>"
        for row in payload["channel_totals"]
    )

    quarantine_rows_html = "\n".join(
        f"<tr>"
        f"<td>{_esc(row['batch_id'])}</td>"
        f"<td><code>{_esc(row['contract_rule'])}</code></td>"
        f"<td>{int(row['violation_count']):,}</td>"
        f"</tr>"
        for row in payload["quarantine_breakdown"]
    )

    lineage_rows_html = "\n".join(
        f"<tr>"
        f"<td>{_esc(row['batch_id'])}</td>"
        f"<td>{_esc(row['layer']).upper()}</td>"
        f"<td>{_esc(row['entity_type'])}</td>"
        f"<td>{int(row['rows_in']):,}</td>"
        f"<td>{int(row['rows_valid']):,}</td>"
        f"<td>{int(row['rows_deduped']):,}</td>"
        f"<td>{int(row['rows_quarantined']):,}</td>"
        f"<td>{int(row['rows_out']):,}</td>"
        f"<td>{float(row['duration_ms']):.2f} ms</td>"
        f"<td>{'OK' if int(row['sla_ok']) == 1 else 'ALERTA'}</td>"
        f"</tr>"
        for row in payload["lineage_runs"]
    )

    doc = f"""<!DOCTYPE html>
<html lang="es">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Reporte Medallion Lakehouse — {_esc(payload['bank_name'])}</title>
  <style>
    body {{
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      background: #0b1120;
      color: #f1f5f9;
      margin: 0;
      padding: 2rem;
      line-height: 1.5;
    }}
    .container {{ max-width: 1120px; margin: 0 auto; }}
    h1 {{ margin: 0 0 0.35rem 0; color: #38bdf8; }}
    .subtitle {{ color: #94a3b8; margin-bottom: 1.8rem; }}
    .grid {{
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(195px, 1fr));
      gap: 1rem;
      margin-bottom: 2rem;
    }}
    .card {{
      background: #111a2e;
      border: 1px solid #23324f;
      border-radius: 10px;
      padding: 1rem 1.2rem;
    }}
    .card-label {{ color: #94a3b8; font-size: 0.85rem; }}
    .card-value {{ font-size: 1.55rem; font-weight: 700; margin-top: 0.3rem; color: #f8fafc; }}
    h2 {{
      margin-top: 2rem;
      padding-bottom: 0.4rem;
      border-bottom: 1px solid #23324f;
      color: #e2e8f0;
    }}
    table {{
      width: 100%;
      border-collapse: collapse;
      margin-top: 0.8rem;
      background: #111a2e;
      border-radius: 8px;
      overflow: hidden;
    }}
    th, td {{
      padding: 0.65rem 0.85rem;
      border-bottom: 1px solid #1e293b;
      text-align: left;
      font-size: 0.92rem;
    }}
    th {{ background: #17243f; color: #93c5fd; font-weight: 600; }}
    code {{ color: #fbbf24; font-family: Consolas, monospace; font-size: 0.86rem; }}
    .footer {{ margin-top: 2.5rem; color: #64748b; font-size: 0.85rem; }}
  </style>
</head>
<body>
  <div class="container">
    <h1>Medallion Lakehouse Report — {_esc(payload['bank_name'])}</h1>
    <div class="subtitle">
      Run ID: <code>{_esc(s['run_id'])}</code> &middot;
      Lotes: {_esc(', '.join(s['batches_processed']))} &middot;
      Moneda: {_esc(payload['currency'])} &middot;
      SLA Global: {'OK' if s['all_sla_ok'] else 'ALERTA'}
    </div>

    <div class="grid">
      <div class="card">
        <div class="card-label">Bronze Raw Events</div>
        <div class="card-value">{int(s['bronze_total_events']):,}</div>
      </div>
      <div class="card">
        <div class="card-label">Silver Valid Rows</div>
        <div class="card-value">{int(s['silver_total_valid']):,}</div>
      </div>
      <div class="card">
        <div class="card-label">Silver Deduplicated</div>
        <div class="card-value">{int(s['deduped_total']):,}</div>
      </div>
      <div class="card">
        <div class="card-label">Silver Quarantine</div>
        <div class="card-value">{int(s['silver_quarantine']):,}</div>
      </div>
      <div class="card">
        <div class="card-label">Reconciliacion (Silver-Gold)</div>
        <div class="card-value">${float(s['reconciliation_diff_cop']):,.2f}</div>
      </div>
      <div class="card">
        <div class="card-label">Tiempo Total ETL</div>
        <div class="card-value">{float(s['total_duration_ms']):.1f} ms</div>
      </div>
    </div>

    <h2>Gold Mart: Totales por Canal</h2>
    <table>
      <thead>
        <tr>
          <th>Canal</th>
          <th>Transacciones</th>
          <th>Volumen Total (COP)</th>
          <th>Aprobacion</th>
          <th>Disputas</th>
          <th>Tasa Disputa</th>
        </tr>
      </thead>
      <tbody>
        {channel_rows_html}
      </tbody>
    </table>

    <h2>Silver Quarantine: Violaciones de Data Contracts</h2>
    <table>
      <thead>
        <tr>
          <th>Lote</th>
          <th>Regla de Contrato</th>
          <th>Registros</th>
        </tr>
      </thead>
      <tbody>
        {quarantine_rows_html}
      </tbody>
    </table>

    <h2>Auditoria y Linaje ETL (etl_lineage_runs)</h2>
    <table>
      <thead>
        <tr>
          <th>Lote</th>
          <th>Capa</th>
          <th>Entidad</th>
          <th>In</th>
          <th>Valid</th>
          <th>Dedup</th>
          <th>Quarantine</th>
          <th>Out</th>
          <th>Duracion</th>
          <th>SLA</th>
        </tr>
      </thead>
      <tbody>
        {lineage_rows_html}
      </tbody>
    </table>

    <div class="footer">
      Datos 100% sinteticos para fines educativos y de portafolio. Generado automaticamente por <code>main.py</code>.
    </div>
  </div>
</body>
</html>
"""
    target.write_text(doc, encoding="utf-8")
    return target
