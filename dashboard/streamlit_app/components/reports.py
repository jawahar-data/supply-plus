"""Executive Disruption Brief generator: PDF (fpdf2), HTML, Markdown, and CSV.

Clearly separates REAL live external APIs (Open-Meteo weather/marine, ECB FX)
from SIMULATED supply-chain scenarios and prescriptive/trade estimates.
"""

from __future__ import annotations

import html
import io
from datetime import datetime, timezone
from typing import Any

import pandas as pd


def _utc_stamp() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).strftime("%Y-%m-%d %H:%M UTC")


def _pdf_safe(text: Any) -> str:
    """Convert Unicode text safely to Latin-1 for core fpdf2 Helvetica fonts."""
    s = str(text if text is not None else "")
    replacements = {
        "\u2014": "-",
        "\u2013": "-",
        "\u2018": "'",
        "\u2019": "'",
        "\u201c": '"',
        "\u201d": '"',
        "\u2022": "*",
        "\u2192": "->",
        "\u2264": "<=",
        "\u2265": ">=",
        "\u00b0": " deg",
    }
    for k, v in replacements.items():
        s = s.replace(k, v)
    return s.encode("latin-1", errors="replace").decode("latin-1")


def _summary_metrics(risk_df: pd.DataFrame | None, recs_df: pd.DataFrame | None, trade_orders: list[dict[str, Any]] | None) -> dict[str, Any]:
    if risk_df is None or risk_df.empty:
        return {
            "total_rows": 0,
            "high_composite": 0,
            "escalations": 0,
            "high_priority": 0,
            "avg_score": 0.0,
            "max_score": 0.0,
            "rec_count": len(recs_df) if recs_df is not None else 0,
            "trade_count": len(trade_orders) if trade_orders else 0,
            "trade_usd": sum(float(o.get("total_landed_usd_sim", 0.0)) for o in (trade_orders or [])),
        }
    return {
        "total_rows": int(len(risk_df)),
        "high_composite": int(risk_df["risk_category"].isin(["HIGH", "CRITICAL"]).sum()),
        "escalations": int(risk_df["critical_supplier_escalation"].sum()),
        "high_priority": int(risk_df["operational_priority"].isin(["HIGH", "CRITICAL"]).sum()),
        "avg_score": round(float(risk_df["risk_score"].mean()), 1),
        "max_score": round(float(risk_df["risk_score"].max()), 1),
        "rec_count": int(len(recs_df)) if recs_df is not None else 0,
        "trade_count": int(len(trade_orders)) if trade_orders else 0,
        "trade_usd": round(sum(float(o.get("total_landed_usd_sim", 0.0)) for o in (trade_orders or [])), 2),
    }


def build_markdown_report(
    *,
    title: str,
    analyst: str,
    scenario: str,
    risk_df: pd.DataFrame | None,
    recs_df: pd.DataFrame | None,
    wx_df: pd.DataFrame | None = None,
    fx_rates: dict[str, float] | None = None,
    fx_as_of: str = "",
    marine_df: pd.DataFrame | None = None,
    trade_orders: list[dict[str, Any]] | None = None,
) -> str:
    stamp = _utc_stamp()
    m = _summary_metrics(risk_df, recs_df, trade_orders)
    lines = [
        f"# {title}",
        "",
        f"- **Generated:** {stamp}",
        f"- **Prepared by:** {analyst or 'SupplyPulse Automated Brief'}",
        f"- **Scenario Scope (Simulated Ops):** `{scenario}`",
        "",
        "> **Data Provenance Disclaimer:** Weather observations, marine wave metrics, and ECB FX rates are **REAL** live/latest external API values. Shipments, inventory, suppliers, warehouse events, disruption-risk outcomes, recommendations, and trade cost estimates are **SIMULATED** for decision-support demonstration and never represent real business disruptions.",
        "",
        "## Executive KPI Summary",
        "",
        "| Metric | Value |",
        "| --- | --- |",
        f"| Hub-Scenario Rows | {m['total_rows']} |",
        f"| High/Critical (Composite) | {m['high_composite']} |",
        f"| Critical Supplier Escalations | {m['escalations']} |",
        f"| High/Critical (Operational Priority) | {m['high_priority']} |",
        f"| Avg / Max Risk Score | {m['avg_score']:.1f} / {m['max_score']:.1f} |",
        f"| Actionable Recommendations | {m['rec_count']} |",
        f"| Queued Simulated Trade Orders | {m['trade_count']} (${m['trade_usd']:,.2f} est.) |",
        "",
    ]

    if risk_df is not None and not risk_df.empty:
        esc = risk_df[risk_df["critical_supplier_escalation"].astype(bool)]
        if not esc.empty:
            lines += ["## Critical Tier-1 Supplier Escalations (Simulated)", ""]
            for _, r in esc.iterrows():
                lines.append(
                    f"- **`{r['location_id']}` ({r['city']}, `{r['scenario']}`):** "
                    f"Composite `{float(r['risk_score']):.1f}` (`{r['risk_category']}`) -> "
                    f"Operational Priority **`{r['operational_priority']}`**. "
                    f"Reason: {r['escalation_reason']}"
                )
            lines.append("")

        top_risk = risk_df.sort_values(["critical_supplier_escalation", "risk_score"], ascending=[False, False]).head(10)
        lines += [
            "## Top Hub-Scenario Risk Outcomes (Simulated)",
            "",
            "| Hub | Scenario | Risk Score | Category | Op. Priority | Escalation | Primary Driver | Weather Status |",
            "| --- | --- | --- | --- | --- | --- | --- | --- |",
        ]
        for _, r in top_risk.iterrows():
            lines.append(
                f"| `{r['location_id']}` | `{r['scenario']}` | {float(r['risk_score']):.1f} | "
                f"{r['risk_category']} | **{r['operational_priority']}** | {bool(r['critical_supplier_escalation'])} | "
                f"{r['primary_driver']} | {r['weather_data_status']} |"
            )
        lines.append("")

    if recs_df is not None and not recs_df.empty:
        lines += [
            "## Prioritized Action Plan (Prescriptive Recommendations)",
            "",
            "| Priority | Hub | Category | Trigger Metric | Recommended Action |",
            "| --- | --- | --- | --- | --- |",
        ]
        for _, r in recs_df.head(15).iterrows():
            lines.append(
                f"| **{r['priority']}** | `{r['location_id']}` | {r['category']} | "
                f"`{r['trigger_metric']}` | {r['recommended_action']} |"
            )
        lines.append("")

    if fx_rates:
        lines += [f"## Live FX Rates — REAL (Frankfurter / ECB, as of `{fx_as_of or 'latest'}`)", ""]
        lines.append("| Pair | Rate |")
        lines.append("| --- | --- |")
        for ccy, rate in sorted(fx_rates.items()):
            lines.append(f"| USD/{ccy} | {float(rate):.4f} |")
        lines.append("")

    if wx_df is not None and not wx_df.empty:
        lines += [
            "## Latest REAL Open-Meteo Weather Snapshot",
            "",
            "| Hub | Country | Temp (C) | Wind Gust (km/h) | Precip (mm) | Severity Hint |",
            "| --- | --- | --- | --- | --- | --- |",
        ]
        for _, w in wx_df.iterrows():
            lines.append(
                f"| `{w['location_id']}` | {w['country']} | {w['temp_c']} | "
                f"{w['wind_gust_kmh']} | {w['precip_mm']} | {w['severity_hint']} |"
            )
        lines.append("")

    if marine_df is not None and not marine_df.empty:
        coastal = marine_df[marine_df["status"] == "coastal"]
        if not coastal.empty:
            lines += [
                "## Latest REAL Open-Meteo Marine Port Snapshot",
                "",
                "| Hub | Wave (m) | Swell (m) | Sea Risk |",
                "| --- | --- | --- | --- |",
            ]
            for _, mr in coastal.iterrows():
                lines.append(
                    f"| `{mr['location_id']}` | {mr['wave_height_m']} | {mr['swell_wave_height_m']} | {mr['sea_risk']} |"
                )
            lines.append("")

    if trade_orders:
        lines += [
            "## Queued Inter-Hub Trade / Rebalancing Orders (Simulated)",
            "",
            "| Order ID | SKU | Route | Qty | Mode | ETA (d) | Est. Total (USD) |",
            "| --- | --- | --- | --- | --- | --- | --- |",
        ]
        for o in trade_orders:
            lines.append(
                f"| `{o.get('order_id','')}` | `{o.get('sku_id','')}` | "
                f"{o.get('source_hub','')} -> {o.get('dest_hub','')} | {o.get('quantity',0)} | "
                f"{str(o.get('mode','')).upper()} | {o.get('eta_days','-')} | ${float(o.get('total_landed_usd_sim',0)):,.2f} |"
            )
        lines.append("")

    return "\n".join(lines)


def build_html_report(
    *,
    title: str,
    analyst: str,
    scenario: str,
    risk_df: pd.DataFrame | None,
    recs_df: pd.DataFrame | None,
    wx_df: pd.DataFrame | None = None,
    fx_rates: dict[str, float] | None = None,
    fx_as_of: str = "",
    marine_df: pd.DataFrame | None = None,
    trade_orders: list[dict[str, Any]] | None = None,
) -> str:
    stamp = _utc_stamp()
    m = _summary_metrics(risk_df, recs_df, trade_orders)
    esc = html.escape

    def _table(headers: list[str], rows: list[list[Any]]) -> str:
        th = "".join(f"<th>{esc(h)}</th>" for h in headers)
        body = "".join(
            "<tr>" + "".join(f"<td>{esc(str(cell))}</td>" for cell in row) + "</tr>"
            for row in rows
        )
        return f"<table><thead><tr>{th}</tr></thead><tbody>{body}</tbody></table>"

    sections = []
    if risk_df is not None and not risk_df.empty:
        top_risk = risk_df.sort_values(["critical_supplier_escalation", "risk_score"], ascending=[False, False]).head(12)
        sections.append(
            "<h2>Top Hub-Scenario Risk Outcomes <span class='tag sim'>SIMULATED</span></h2>"
            + _table(
                ["Hub", "Scenario", "Score", "Category", "Op. Priority", "Escalation", "Primary Driver"],
                [
                    [r["location_id"], r["scenario"], f"{float(r['risk_score']):.1f}", r["risk_category"], r["operational_priority"], "YES" if r["critical_supplier_escalation"] else "NO", r["primary_driver"]]
                    for _, r in top_risk.iterrows()
                ],
            )
        )

    if recs_df is not None and not recs_df.empty:
        sections.append(
            "<h2>Prioritized Action Plan <span class='tag presc'>PRESCRIPTIVE</span></h2>"
            + _table(
                ["Priority", "Hub", "Category", "Trigger Stat", "Recommended Action"],
                [
                    [r["priority"], r["location_id"], r["category"], r["trigger_metric"], r["recommended_action"]]
                    for _, r in recs_df.head(15).iterrows()
                ],
            )
        )

    if fx_rates:
        sections.append(
            f"<h2>Live Exchange Rates (ECB / Frankfurter, {esc(fx_as_of or 'latest')}) <span class='tag real'>REAL</span></h2>"
            + _table(["Pair", "Rate"], [[f"USD/{k}", f"{float(v):.4f}"] for k, v in sorted(fx_rates.items())])
        )

    if wx_df is not None and not wx_df.empty:
        sections.append(
            "<h2>Latest Open-Meteo Weather <span class='tag real'>REAL</span></h2>"
            + _table(
                ["Hub", "Country", "Temp (°C)", "Wind Gust (km/h)", "Precip (mm)", "Severity"],
                [
                    [w["location_id"], w["country"], w["temp_c"], w["wind_gust_kmh"], w["precip_mm"], w["severity_hint"]]
                    for _, w in wx_df.iterrows()
                ],
            )
        )

    if marine_df is not None and not marine_df.empty:
        coastal = marine_df[marine_df["status"] == "coastal"]
        if not coastal.empty:
            sections.append(
                "<h2>Coastal Port Wave Conditions <span class='tag real'>REAL</span></h2>"
                + _table(
                    ["Hub", "Wave (m)", "Swell (m)", "Sea Risk"],
                    [[mr["location_id"], mr["wave_height_m"], mr["swell_wave_height_m"], mr["sea_risk"]] for _, mr in coastal.iterrows()],
                )
            )

    if trade_orders:
        sections.append(
            "<h2>Queued Inter-Hub Trade Orders <span class='tag sim'>SIMULATED</span></h2>"
            + _table(
                ["Order ID", "SKU", "Route", "Qty", "Mode", "ETA (d)", "Est. Total USD"],
                [
                    [o.get("order_id", ""), o.get("sku_id", ""), f"{o.get('source_hub','')} → {o.get('dest_hub','')}", o.get("quantity", 0), str(o.get("mode", "")).upper(), o.get("eta_days", "-"), f"${float(o.get('total_landed_usd_sim', 0)):,.2f}"]
                    for o in trade_orders
                ],
            )
        )

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<title>{esc(title)}</title>
<style>
  body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; color: #0f172a; margin: 0; background: #f8fafc; }}
  .hero {{ background: linear-gradient(120deg, #0b192c 0%, #163a5f 100%); color: #f8fafc; padding: 28px 36px; }}
  .hero h1 {{ margin: 0 0 6px; font-size: 26px; }}
  .hero p {{ margin: 0; opacity: 0.85; font-size: 13px; }}
  .wrap {{ max-width: 1080px; margin: 20px auto; padding: 0 24px 40px; }}
  .notice {{ background: #eff6ff; border-left: 4px solid #0284c7; padding: 10px 14px; font-size: 12.5px; border-radius: 4px; margin-bottom: 18px; }}
  .kpis {{ display: grid; grid-template-columns: repeat(4, 1fr); gap: 12px; margin-bottom: 22px; }}
  .kpi {{ background: #ffffff; border: 1px solid #e2e8f0; border-top: 3px solid #0284c7; border-radius: 8px; padding: 12px 14px; }}
  .kpi .lbl {{ font-size: 11px; text-transform: uppercase; color: #64748b; letter-spacing: 0.04em; }}
  .kpi .val {{ font-size: 22px; font-weight: 700; margin-top: 4px; }}
  h2 {{ font-size: 16px; border-bottom: 1px solid #cbd5e1; padding-bottom: 5px; margin-top: 24px; }}
  table {{ width: 100%; border-collapse: collapse; background: #ffffff; font-size: 12px; border-radius: 6px; overflow: hidden; box-shadow: 0 1px 2px rgba(0,0,0,0.04); }}
  th {{ background: #0f172a; color: #f8fafc; text-align: left; padding: 8px 10px; font-weight: 600; }}
  td {{ padding: 7px 10px; border-bottom: 1px solid #e2e8f0; vertical-align: top; }}
  tr:nth-child(even) td {{ background: #f8fafc; }}
  .tag {{ font-size: 10px; padding: 2px 6px; border-radius: 4px; margin-left: 6px; vertical-align: middle; }}
  .tag.real {{ background: #dcfce7; color: #166534; }}
  .tag.sim {{ background: #fef3c7; color: #92400e; }}
  .tag.presc {{ background: #e0f2fe; color: #075985; }}
  @media print {{ body {{ background: #fff; }} .wrap {{ max-width: none; margin: 0; padding: 10px; }} }}
</style>
</head>
<body>
  <div class="hero">
    <h1>{esc(title)}</h1>
    <p>Generated {esc(stamp)} &bull; Prepared by {esc(analyst or 'SupplyPulse')} &bull; Scenario Scope: {esc(scenario)}</p>
  </div>
  <div class="wrap">
    <div class="notice"><strong>Data Provenance:</strong> Weather, marine wave metrics, and ECB FX rates are <b>REAL</b> external API values. Shipments, inventory, suppliers, risk scores, recommendations, and trade cost estimates are <b>SIMULATED</b> for analytics demonstration &mdash; never real business disruptions.</div>
    <div class="kpis">
      <div class="kpi"><div class="lbl">Hub-Scenario Rows</div><div class="val">{m['total_rows']}</div></div>
      <div class="kpi" style="border-top-color:#dc2626"><div class="lbl">Supplier Escalations</div><div class="val">{m['escalations']}</div></div>
      <div class="kpi" style="border-top-color:#ea580c"><div class="lbl">High/Critical Op. Priority</div><div class="val">{m['high_priority']}</div></div>
      <div class="kpi" style="border-top-color:#059669"><div class="lbl">Avg / Max Risk</div><div class="val">{m['avg_score']:.1f} / {m['max_score']:.1f}</div></div>
      <div class="kpi"><div class="lbl">Recommendations</div><div class="val">{m['rec_count']}</div></div>
      <div class="kpi"><div class="lbl">Trade Orders Queued</div><div class="val">{m['trade_count']}</div></div>
      <div class="kpi" style="grid-column: span 2"><div class="lbl">Est. Trade Value (Simulated USD)</div><div class="val">${m['trade_usd']:,.2f}</div></div>
    </div>
    {''.join(sections)}
  </div>
</body>
</html>"""


def build_pdf_report(
    *,
    title: str,
    analyst: str,
    scenario: str,
    risk_df: pd.DataFrame | None,
    recs_df: pd.DataFrame | None,
    wx_df: pd.DataFrame | None = None,
    fx_rates: dict[str, float] | None = None,
    fx_as_of: str = "",
    marine_df: pd.DataFrame | None = None,
    trade_orders: list[dict[str, Any]] | None = None,
) -> bytes:
    """Render a compact, styled binary PDF executive brief using lightweight fpdf2."""
    from fpdf import FPDF

    stamp = _utc_stamp()
    m = _summary_metrics(risk_df, recs_df, trade_orders)

    pdf = FPDF(orientation="P", unit="mm", format="A4")
    pdf.set_auto_page_break(auto=True, margin=14)
    pdf.add_page()

    # Header banner
    pdf.set_fill_color(11, 25, 44)
    pdf.rect(0, 0, 210, 30, style="F")
    pdf.set_xy(12, 7)
    pdf.set_text_color(248, 250, 252)
    pdf.set_font("Helvetica", "B", 16)
    pdf.cell(0, 8, _pdf_safe(title), ln=1)
    pdf.set_x(12)
    pdf.set_font("Helvetica", "", 9)
    pdf.set_text_color(186, 230, 253)
    pdf.cell(
        0,
        6,
        _pdf_safe(f"Generated: {stamp}   |   Analyst: {analyst or 'SupplyPulse'}   |   Scenario: {scenario}"),
        ln=1,
    )

    pdf.set_y(36)
    # Provenance box
    pdf.set_fill_color(239, 246, 255)
    pdf.set_draw_color(2, 132, 199)
    pdf.set_text_color(15, 23, 42)
    pdf.set_font("Helvetica", "I", 8)
    pdf.multi_cell(
        0,
        4.5,
        _pdf_safe(
            "PROVENANCE: Weather, marine waves, and ECB FX rates are REAL API observations. "
            "Shipments, inventory, suppliers, risk outcomes, recommendations, and trade cost estimates "
            "are SIMULATED automotive-electronics scenario data - never real business disruptions."
        ),
        border=1,
        fill=True,
    )
    pdf.ln(4)

    # KPI row (4 boxes)
    kpis = [
        ("Hub-Scenario Rows", str(m["total_rows"])),
        ("Supplier Escalations", str(m["escalations"])),
        ("High/Crit Op. Priority", str(m["high_priority"])),
        ("Avg / Max Risk", f"{m['avg_score']:.1f} / {m['max_score']:.1f}"),
    ]
    start_x = 10
    box_w = 45
    y0 = pdf.get_y()
    for idx, (lbl, val) in enumerate(kpis):
        x = start_x + idx * (box_w + 3.3)
        pdf.set_fill_color(248, 250, 252)
        pdf.set_draw_color(203, 213, 225)
        pdf.rect(x, y0, box_w, 16, style="DF")
        pdf.set_xy(x + 2, y0 + 2.5)
        pdf.set_font("Helvetica", "", 7)
        pdf.set_text_color(100, 116, 139)
        pdf.cell(box_w - 4, 4, _pdf_safe(lbl.upper()))
        pdf.set_xy(x + 2, y0 + 7.5)
        pdf.set_font("Helvetica", "B", 12)
        pdf.set_text_color(15, 23, 42)
        pdf.cell(box_w - 4, 6, _pdf_safe(val))
    pdf.set_y(y0 + 21)

    def _mc(height: float, text: str, **kw: Any) -> None:
        pdf.set_x(pdf.l_margin)
        w = pdf.w - pdf.l_margin - pdf.r_margin
        pdf.multi_cell(w, height, _pdf_safe(text), **kw)

    def _section_heading(text: str) -> None:
        pdf.set_x(pdf.l_margin)
        pdf.set_font("Helvetica", "B", 11)
        pdf.set_text_color(11, 25, 44)
        pdf.cell(0, 7, _pdf_safe(text), ln=1)
        pdf.set_draw_color(2, 132, 199)
        pdf.line(10, pdf.get_y(), 200, pdf.get_y())
        pdf.ln(2)

    if risk_df is not None and not risk_df.empty:
        _section_heading("Top Hub-Scenario Risk Outcomes (SIMULATED)")
        pdf.set_font("Helvetica", "B", 7.5)
        pdf.set_fill_color(15, 23, 42)
        pdf.set_text_color(255, 255, 255)
        cols = [(22, "Hub"), (36, "Scenario"), (18, "Score"), (24, "Category"), (24, "Priority"), (18, "Esc."), (48, "Primary Driver")]
        for w, h in cols:
            pdf.cell(w, 6, _pdf_safe(h), border=1, fill=True)
        pdf.ln()
        pdf.set_font("Helvetica", "", 7.2)
        pdf.set_text_color(15, 23, 42)
        top_risk = risk_df.sort_values(["critical_supplier_escalation", "risk_score"], ascending=[False, False]).head(12)
        for i, (_, r) in enumerate(top_risk.iterrows()):
            pdf.set_fill_color(248, 250, 252 if i % 2 else 255)
            vals = [
                r["location_id"],
                r["scenario"],
                f"{float(r['risk_score']):.1f}",
                r["risk_category"],
                r["operational_priority"],
                "YES" if r["critical_supplier_escalation"] else "NO",
                str(r["primary_driver"])[:30],
            ]
            for (w, _), v in zip(cols, vals):
                pdf.cell(w, 5.5, _pdf_safe(v), border=1)
            pdf.ln()
        pdf.ln(3)

    if recs_df is not None and not recs_df.empty:
        _section_heading(f"Prioritized Recommendations (top 12 of {len(recs_df)} - PRESCRIPTIVE)")
        for _, r in recs_df.head(12).iterrows():
            pdf.set_x(pdf.l_margin)
            pdf.set_font("Helvetica", "B", 8)
            pdf.set_text_color(15, 23, 42)
            pdf.cell(0, 4.8, _pdf_safe(f"[{r['priority']}] {r['location_id']} | {r['category']} ({r['trigger_metric']})"), ln=1)
            pdf.set_font("Helvetica", "", 7.6)
            pdf.set_text_color(51, 65, 85)
            _mc(4.2, f"Action: {r['recommended_action']}")
            pdf.ln(1)
        pdf.ln(2)

    if fx_rates or (wx_df is not None and not wx_df.empty) or (marine_df is not None and not marine_df.empty):
        _section_heading("Live External API Snapshot (REAL)")
        pdf.set_font("Helvetica", "", 8)
        pdf.set_text_color(15, 23, 42)
        if fx_rates:
            fx_str = "   ".join(f"USD/{k}: {float(v):.4f}" for k, v in sorted(fx_rates.items()))
            _mc(4.6, f"ECB FX ({fx_as_of or 'latest'}): {fx_str}")
        if wx_df is not None and not wx_df.empty:
            wx_summary = "; ".join(
                f"{w['location_id']} {w['temp_c']}C/{w['wind_gust_kmh']}kmh ({w['severity_hint']})"
                for _, w in wx_df.head(10).iterrows()
            )
            _mc(4.6, f"Open-Meteo Weather: {wx_summary}")
        if marine_df is not None and not marine_df.empty:
            coastal = marine_df[marine_df["status"] == "coastal"]
            if not coastal.empty:
                mar_summary = "; ".join(
                    f"{mr['location_id']} {mr['wave_height_m']}m ({mr['sea_risk']})"
                    for _, mr in coastal.head(9).iterrows()
                )
                _mc(4.6, f"Open-Meteo Marine: {mar_summary}")
        pdf.ln(2)

    if trade_orders:
        _section_heading(f"Queued Inter-Hub Trade Orders ({len(trade_orders)} orders - SIMULATED)")
        pdf.set_font("Helvetica", "", 7.6)
        for o in trade_orders:
            _mc(
                4.4,
                f"- {o.get('order_id','')} | {o.get('sku_id','')} | {o.get('source_hub','')} -> {o.get('dest_hub','')} | "
                f"Qty {o.get('quantity',0)} via {str(o.get('mode','')).upper()} | ETA {o.get('eta_days','-')}d | "
                f"Est. ${float(o.get('total_landed_usd_sim',0)):,.2f}",
            )

    if hasattr(pdf, "epw"):
        out = pdf.output()
    else:
        out = pdf.output(dest="S")
    if isinstance(out, (bytes, bytearray)):
        return bytes(out)
    return out.encode("latin-1")


def build_csv_bundle(recs_df: pd.DataFrame | None) -> str:
    if recs_df is None or recs_df.empty:
        return "priority,location_id,scenario,category,trigger_metric,recommended_action,expected_impact,provenance\n"
    buf = io.StringIO()
    recs_df.to_csv(buf, index=False)
    return buf.getvalue()
