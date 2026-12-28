"""Generacion de 3 graficos dark-theme de alta resolucion para el Lakehouse Medallion."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import matplotlib
import numpy as np

matplotlib.use("Agg")
import matplotlib.pyplot as plt

BG_DARK = "#0b1120"
PANEL_DARK = "#111a2e"
GRID_COLOR = "#23324f"
TEXT_PRIMARY = "#f1f5f9"
TEXT_MUTED = "#94a3b8"
ACCENT_BLUE = "#38bdf8"
ACCENT_EMERALD = "#34d399"
ACCENT_AMBER = "#fbbf24"
ACCENT_ROSE = "#fb7185"
ACCENT_VIOLET = "#a78bfa"

RULE_LABELS: dict[str, str] = {
    "positive_amount_cop": "Monto <= 0",
    "max_amount_cop_limit": "Monto >= 500M COP",
    "allowed_channel": "Canal invalido",
    "valid_iso8601_timestamp": "Timestamp malformado",
    "required_non_null.customer_id": "customer_id nulo",
    "valid_currency": "Moneda != COP",
}

CHANNEL_LABELS: dict[str, str] = {
    "app_movil": "App Movil",
    "web": "Banca Web",
    "cajero": "Cajero",
    "corresponsal": "Corresponsal",
    "pos": "POS",
}


def _apply_dark_style() -> None:
    plt.rcParams.update(
        {
            "figure.facecolor": BG_DARK,
            "axes.facecolor": PANEL_DARK,
            "axes.edgecolor": GRID_COLOR,
            "axes.labelcolor": TEXT_PRIMARY,
            "xtick.color": TEXT_MUTED,
            "ytick.color": TEXT_MUTED,
            "text.color": TEXT_PRIMARY,
            "grid.color": GRID_COLOR,
            "grid.linestyle": "--",
            "grid.alpha": 0.45,
            "font.family": "DejaVu Sans",
        }
    )


def _chart_funnel(payload: dict[str, Any], out_path: Path) -> None:
    s = payload["summary"]
    labels = [
        "Bronze Raw\n(TX + Disputas)",
        "Silver Valid\n(Limpios Unicos)",
        "Silver Dedup\n(Reintentos)",
        "Silver Cuarentena\n(Contratos)",
        "Gold Marts\n(Filas Agregadas)",
    ]
    values = [
        int(s["bronze_total_events"]),
        int(s["silver_total_valid"]),
        int(s["deduped_total"]),
        int(s["silver_quarantine"]),
        int(s["gold_daily_channel_rows"])
        + int(s["gold_customer_360_rows"])
        + int(s["gold_dispute_summary_rows"]),
    ]
    colors = [ACCENT_BLUE, ACCENT_EMERALD, ACCENT_AMBER, ACCENT_ROSE, ACCENT_VIOLET]

    fig, ax = plt.subplots(figsize=(11.2, 6.2))
    y_pos = np.arange(len(labels))[::-1]
    bars = ax.barh(y_pos, values, color=colors, height=0.58, edgecolor="#1e293b", linewidth=1.0)

    total_bronze = max(int(s["bronze_total_events"]), 1)
    max_val = max(values) if values else 1
    for bar, val, idx in zip(bars, values, range(len(values))):
        pct_text = f" ({100.0 * val / total_bronze:.1f}%)" if idx < 4 else " (3 marts)"
        ax.text(
            val + max_val * 0.018,
            bar.get_y() + bar.get_height() / 2.0,
            f"{val:,}{pct_text}",
            va="center",
            ha="left",
            fontsize=10.5,
            fontweight="bold",
            color=TEXT_PRIMARY,
        )

    ax.set_yticks(y_pos)
    ax.set_yticklabels(labels, fontsize=10.5, color=TEXT_PRIMARY)
    ax.set_xlim(0, max_val * 1.24)
    ax.set_xlabel("Cantidad de registros", fontsize=11, labelpad=10)
    ax.set_title(
        "Embudo Medallion: Bronze -> Silver -> Gold (Banco Andino Digital)",
        fontsize=13.5,
        fontweight="bold",
        pad=16,
        loc="left",
    )
    fig.text(
        0.06,
        0.02,
        (
            f"3 lotes diarios (seed=42) | Reconciliacion Silver vs Gold: "
            f"${s['reconciliation_diff_cop']:,.2f} COP | SLA: {'OK' if s['all_sla_ok'] else 'ALERTA'}"
        ),
        fontsize=9,
        color=TEXT_MUTED,
    )
    ax.grid(axis="x")
    ax.set_axisbelow(True)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)

    plt.subplots_adjust(left=0.22, right=0.95, top=0.86, bottom=0.14)
    fig.savefig(out_path, dpi=180, facecolor=BG_DARK)
    plt.close(fig)


def _chart_contract_violations(payload: dict[str, Any], out_path: Path) -> None:
    rows = payload["quarantine_breakdown"]
    batches = sorted({str(r["batch_id"]) for r in rows})
    rule_totals: dict[str, int] = {}
    for r in rows:
        key = str(r["contract_rule"])
        rule_totals[key] = rule_totals.get(key, 0) + int(r["violation_count"])
    rules = [k for k, _ in sorted(rule_totals.items(), key=lambda item: item[1], reverse=True)]

    fig, ax = plt.subplots(figsize=(11.4, 6.4))
    x = np.arange(len(rules))
    bottom = np.zeros(len(rules), dtype=float)
    batch_colors = [ACCENT_BLUE, ACCENT_AMBER, ACCENT_ROSE]

    for idx, batch_id in enumerate(batches):
        vals = np.array(
            [
                sum(
                    int(r["violation_count"])
                    for r in rows
                    if r["batch_id"] == batch_id and r["contract_rule"] == rule
                )
                for rule in rules
            ],
            dtype=float,
        )
        short_label = batch_id.replace("batch_", "")
        ax.bar(
            x,
            vals,
            bottom=bottom,
            width=0.60,
            color=batch_colors[idx % len(batch_colors)],
            label=f"Lote {short_label}",
            edgecolor=BG_DARK,
            linewidth=0.8,
        )
        bottom += vals

    max_h = float(np.max(bottom)) if len(bottom) else 1.0
    for xi, total_h in zip(x, bottom):
        ax.text(
            xi,
            total_h + max_h * 0.025,
            f"{int(total_h)}",
            ha="center",
            va="bottom",
            fontsize=10.5,
            fontweight="bold",
            color=TEXT_PRIMARY,
        )

    display_labels = [RULE_LABELS.get(r, r) for r in rules]
    ax.set_xticks(x)
    ax.set_xticklabels(display_labels, rotation=18, ha="right", fontsize=10, color=TEXT_PRIMARY)
    ax.set_ylim(0, max_h * 1.20)
    ax.set_ylabel("Registros en cuarentena", fontsize=11, labelpad=10)
    ax.set_title(
        "Violaciones de Data Contracts por Regla y Lote (Silver Quarantine)",
        fontsize=13.5,
        fontweight="bold",
        pad=16,
        loc="left",
    )
    ax.legend(
        frameon=True,
        facecolor=BG_DARK,
        edgecolor=GRID_COLOR,
        fontsize=9.5,
        loc="upper right",
    )
    ax.grid(axis="y")
    ax.set_axisbelow(True)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)

    total_q = int(payload["summary"]["silver_quarantine"])
    fig.text(
        0.06,
        0.02,
        f"Total registros aislados en cuarentena: {total_q:,} (transacciones + disputas invalidas)",
        fontsize=9,
        color=TEXT_MUTED,
    )

    plt.subplots_adjust(left=0.09, right=0.96, top=0.86, bottom=0.22)
    fig.savefig(out_path, dpi=180, facecolor=BG_DARK)
    plt.close(fig)


def _chart_gold_channel_kpis(payload: dict[str, Any], out_path: Path) -> None:
    channel_totals = payload["channel_totals"]
    channels = [str(r["channel"]) for r in channel_totals]
    labels = [CHANNEL_LABELS.get(ch, ch) for ch in channels]
    volumes_m = [float(r["total_volume_cop"]) / 1_000_000.0 for r in channel_totals]
    approval_pct = [float(r["approval_rate_pct"]) for r in channel_totals]
    dispute_pct = [float(r["dispute_rate_pct"]) for r in channel_totals]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12.2, 6.0))
    x = np.arange(len(labels))

    # Panel izquierdo: Volumen total COP (millones)
    bars1 = ax1.bar(x, volumes_m, color=ACCENT_BLUE, width=0.58, edgecolor=BG_DARK)
    max_v = max(volumes_m) if volumes_m else 1.0
    for bar, v in zip(bars1, volumes_m):
        ax1.text(
            bar.get_x() + bar.get_width() / 2.0,
            v + max_v * 0.025,
            f"${v:,.1f}M",
            ha="center",
            va="bottom",
            fontsize=9.5,
            fontweight="bold",
            color=TEXT_PRIMARY,
        )
    ax1.set_xticks(x)
    ax1.set_xticklabels(labels, rotation=16, ha="right", fontsize=10, color=TEXT_PRIMARY)
    ax1.set_ylim(0, max_v * 1.22)
    ax1.set_ylabel("Volumen total (Millones COP)", fontsize=10.5)
    ax1.set_title("Volumen Acumulado por Canal", fontsize=12, fontweight="bold", pad=12)
    ax1.grid(axis="y")
    ax1.set_axisbelow(True)
    ax1.spines["top"].set_visible(False)
    ax1.spines["right"].set_visible(False)

    # Panel derecho: Tasa de aprobacion y disputa (%)
    width = 0.34
    offset = 0.20
    b_app = ax2.bar(x - offset, approval_pct, width=width, color=ACCENT_EMERALD, label="Aprobacion %")
    ax2_twin = ax2.twinx()
    b_dsp = ax2_twin.bar(x + offset, dispute_pct, width=width, color=ACCENT_ROSE, label="Disputa %")

    for bar, val in zip(b_app, approval_pct):
        ax2.text(
            bar.get_x() + bar.get_width() / 2.0,
            val + 1.8,
            f"{val:.1f}%",
            ha="center",
            va="bottom",
            fontsize=7.6,
            color=ACCENT_EMERALD,
            fontweight="bold",
        )
    max_d = max(dispute_pct) if dispute_pct else 1.0
    for bar, val in zip(b_dsp, dispute_pct):
        ax2_twin.text(
            bar.get_x() + bar.get_width() / 2.0,
            val + max_d * 0.05,
            f"{val:.2f}%",
            ha="center",
            va="bottom",
            fontsize=7.6,
            color=ACCENT_ROSE,
            fontweight="bold",
            bbox={"facecolor": PANEL_DARK, "edgecolor": "none", "pad": 1.2, "alpha": 0.85},
        )

    ax2.set_xticks(x)
    ax2.set_xticklabels(labels, rotation=16, ha="right", fontsize=10, color=TEXT_PRIMARY)
    ax2.set_xlim(-0.55, len(labels) - 0.45)
    ax2.set_ylim(0, 110)
    ax2_twin.set_ylim(0, max(max_d * 1.48, 4.0))
    ax2.set_ylabel("Tasa de aprobacion (%)", fontsize=10.5, color=ACCENT_EMERALD)
    ax2_twin.set_ylabel("Tasa de disputa (%)", fontsize=10.5, color=ACCENT_ROSE)
    ax2.set_title("Aprobacion vs Tasa de Disputa", fontsize=12, fontweight="bold", pad=12)
    ax2.grid(axis="y")
    ax2.set_axisbelow(True)
    ax2.spines["top"].set_visible(False)
    ax2_twin.spines["top"].set_visible(False)

    handles = [b_app[0], b_dsp[0]]
    ax2.legend(
        handles,
        ["Aprobacion (%)", "Disputa (%)"],
        facecolor=BG_DARK,
        edgecolor=GRID_COLOR,
        fontsize=9,
        loc="upper right",
    )

    fig.suptitle(
        "Gold Mart KPIs por Canal Bancario (gold_daily_channel_kpis)",
        fontsize=14,
        fontweight="bold",
        y=0.96,
    )
    fig.text(
        0.05,
        0.02,
        "Datos consolidados sobre 3 dias operativos (2026-12-26 a 2026-12-28) en moneda local COP.",
        fontsize=9,
        color=TEXT_MUTED,
    )

    plt.subplots_adjust(left=0.08, right=0.92, top=0.83, bottom=0.19, wspace=0.30)
    fig.savefig(out_path, dpi=180, facecolor=BG_DARK)
    plt.close(fig)


def generate_medallion_charts(payload: dict[str, Any], img_dir: Path | str) -> list[Path]:
    """Genera los 3 PNGs de visualizacion en `img_dir` y retorna sus rutas."""
    _apply_dark_style()
    target_dir = Path(img_dir)
    target_dir.mkdir(parents=True, exist_ok=True)

    p1 = target_dir / "01_embudo_medallion_bronze_silver_gold.png"
    p2 = target_dir / "02_violaciones_data_contracts.png"
    p3 = target_dir / "03_kpis_gold_por_canal.png"

    _chart_funnel(payload, p1)
    _chart_contract_violations(payload, p2)
    _chart_gold_channel_kpis(payload, p3)
    return [p1, p2, p3]
