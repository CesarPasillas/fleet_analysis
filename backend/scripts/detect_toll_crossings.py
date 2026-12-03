#!/usr/bin/env python3
"""
Caso 6: cruces por casetas de peaje (o aduanas con --tipo aduanas) desde la línea
de comandos. La lógica está en backend/app/toll_crossings.py (la misma que usa la
API /tolls/*); los resultados quedan en data/casetas/<etiqueta>/ y, para casetas y
aduanas, también se calculan las demoras del caso 3 (app/toll_delays.py).

Modos:
  --client-id C --asset-id A   todas las casetas por las que pasó una pareja
                               (A puede ser una lista separada por comas)
  --plaza-id P [--max-assets N] todos los vehículos que pasaron por una plaza

Con --viajes (viajes.csv de detect_route_turnarounds.py) cada cruce se liga a su
viaje base→base; sin --viajes se buscan los viajes de los assets en docs/*/viajes.csv
y data/viajes/*/viajes.csv (app.toll_crossings.find_trips).
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import duckdb
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "backend"))

from app.analytics_store import get_default_duckdb_path  # noqa: E402
from app.toll_crossings import find_trips, run_crossings, write_outputs  # noqa: E402
from app.toll_delays import write_delays  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--client-id", type=int)
    parser.add_argument("--asset-id", type=lambda v: [int(x) for x in v.split(",")],
                        help="uno o varios assets separados por comas")
    parser.add_argument("--plaza-id", type=int)
    parser.add_argument("--tipo", choices=["casetas", "aduanas"], default="casetas",
                        help="catálogo de build_toll_catalog.py: casetas de peaje o aduanas (caso 3)")
    parser.add_argument("--max-assets", type=int, default=None,
                        help="modo --plaza-id: limitar a los N assets con más posiciones junto a la plaza")
    parser.add_argument("--viajes", type=Path, default=None,
                        help="viajes.csv de detect_route_turnarounds.py (por omisión, se buscan en docs/ y data/viajes/)")
    args = parser.parse_args()
    if args.plaza_id is None and (args.client_id is None or args.asset_id is None):
        parser.error("usa --plaza-id o --client-id junto con --asset-id")

    trips = None
    if args.viajes is not None:
        trips = pd.read_csv(args.viajes)
        trips.attrs["fuentes"] = [str(args.viajes)]
    elif args.plaza_id is None:
        trips = find_trips(args.client_id, args.asset_id)

    con = duckdb.connect(str(get_default_duckdb_path()), read_only=True)
    result = run_crossings(con, args.tipo, client_id=args.client_id, asset_ids=args.asset_id,
                           plaza_id=args.plaza_id, max_assets=args.max_assets, trips=trips)
    if result is None:
        print("Sin cruces detectados.")
        return
    out = write_outputs(result)
    if result["viajes_fuente"]:
        print(f"  viajes tomados de: {', '.join(result['viajes_fuente'])}")
    ev = write_delays(out)
    print(f"  {len(result['cruces'])} cruces en {result['cruces']['plaza_id'].nunique()} plazas -> {out}")
    print("  severidad caso 3:", ev["severidad"].value_counts().to_dict())


if __name__ == "__main__":
    main()
