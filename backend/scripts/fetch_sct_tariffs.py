#!/usr/bin/env python3
"""
Caso 6, etapa 8: tarifas vigentes de autopistas de cuota (SCT, SIBUAC).

Descarga el "Reporte de Tarifa Vigente" de la SCT para cada vía (CAPUFE y
concesionadas) y lo convierte en una tabla: una fila por tramo de cobro con su
longitud, fecha de vigencia y tarifa con IVA por tipo de vehículo.

El reporte solo da la tarifa vigente al momento de la consulta; no hay histórico.

Salida (data/casetas/):
  tarifas_sct/via_<id>.html   páginas descargadas (caché; --refresh las vuelve a bajar)
  tarifas_sct.csv             tabla de tarifas
"""
from __future__ import annotations

import argparse
import html
import re
import time
from pathlib import Path

import pandas as pd
import requests

ROOT = Path(__file__).resolve().parents[2]
OUT_DIR = ROOT / "data" / "casetas"
CACHE = OUT_DIR / "tarifas_sct"

URL = "http://app.sct.gob.mx/sibuac_internet/ControllerUI"
HEADERS = {"User-Agent": "fleet-analysis-phd/1.0 (research)"}
MAX_VIA_ID = 400
STOP_AFTER_EMPTY = 60          # deja de consultar tras esta cantidad de vías vacías seguidas
DELAY_S = 1.0

# columnas del reporte después de Vía, Long (km) y Vigente desde
CLASSES = ["M", "A", "B2", "B3", "B4", "C2", "C3", "C4", "C5", "C6", "C7", "C8", "C9"]


def fetch(via_id: int, refresh: bool) -> str:
    path = CACHE / f"via_{via_id}.html"
    if path.exists() and not refresh:
        return path.read_text(encoding="latin-1")
    resp = requests.get(URL, params={"action": "CmdTarifaRep1", "radioSel": 1, "selectVia": via_id},
                        headers=HEADERS, timeout=60)
    resp.raise_for_status()
    path.write_text(resp.content.decode("latin-1"), encoding="latin-1")
    time.sleep(DELAY_S)
    return path.read_text(encoding="latin-1")


def _num(text: str) -> float | None:
    text = text.replace(",", "").strip()
    try:
        return float(text)
    except ValueError:
        return None


def parse(page: str, via_id: int) -> list[dict]:
    page = re.sub(r"<script.*?</script>|<style.*?</style>", "", page, flags=re.S | re.I)
    rows = []
    for tr in re.findall(r"<tr.*?</tr>", page, flags=re.S | re.I):
        cells = [html.unescape(re.sub(r"<[^>]+>", "", c)).strip()
                 for c in re.findall(r"<t[dh].*?</t[dh]>", tr, flags=re.S | re.I)]
        cells = [c for c in cells if c]
        if len(cells) != 3 + len(CLASSES) or not re.match(r"\d{2}/\d{2}/\d{4}$", cells[2]):
            continue
        row = {"via_id": via_id, "tramo": re.sub(r"\s+", " ", cells[0]), "long_km": _num(cells[1]),
               "vigente_desde": pd.to_datetime(cells[2], format="%d/%m/%Y").date()}
        row.update({c: _num(v) for c, v in zip(CLASSES, cells[3:])})
        rows.append(row)
    # la primera fila es la vía completa; las siguientes son los tramos que cobra cada plaza
    for i, row in enumerate(rows):
        row["via"] = rows[0]["tramo"]
        row["es_via_completa"] = i == 0
    return rows


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--refresh", action="store_true", help="volver a descargar las páginas")
    args = parser.parse_args()

    CACHE.mkdir(parents=True, exist_ok=True)
    rows, empty = [], 0
    for via_id in range(1, MAX_VIA_ID + 1):
        found = parse(fetch(via_id, args.refresh), via_id)
        rows.extend(found)
        empty = 0 if found else empty + 1
        if via_id % 25 == 0:
            print(f"  vía {via_id}: {len(rows)} tramos")
        if empty >= STOP_AFTER_EMPTY:
            break

    table = pd.DataFrame(rows)
    cols = ["via_id", "via", "tramo", "es_via_completa", "long_km", "vigente_desde"] + CLASSES
    table[cols].to_csv(OUT_DIR / "tarifas_sct.csv", index=False)
    print(f"{table['via_id'].nunique()} vías, {len(table)} tramos -> {OUT_DIR / 'tarifas_sct.csv'}")


if __name__ == "__main__":
    main()
