#!/usr/bin/env python3
"""
Rutas inicio/fin con corte en el punto de retorno, viajes base→base y escalas, desde
la línea de comandos. La lógica está en backend/app/route_trips.py (la misma que usa
la API /trips/*).
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "backend"))

from app.analytics_store import get_default_duckdb_path  # noqa: E402
from app.route_trips import run_trips, select_pairs, write_outputs  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[1])
    parser.add_argument("--db", default=str(get_default_duckdb_path()))
    parser.add_argument("--assets-file", default=str(ROOT / "data" / "asset_id"))
    parser.add_argument("--client-id", type=int, help="analizar todos los assets de este cliente (ignora --assets-file)")
    parser.add_argument("--asset-id", type=int, nargs="+", help="con --client-id: analizar solo estas parejas (asset, cliente)")
    parser.add_argument("--out-dir", default=str(ROOT / "docs" / "rutas_inicio_fin"))
    parser.add_argument("--workers", type=int, default=4, help="procesos en paralelo (cada uno usa ~1.5 GB)")
    parser.add_argument("--poi", action="store_true",
                        help="consultar POIs de OSM (stop_detection) en las escalas de cada viaje (requiere red)")
    args = parser.parse_args()

    with duckdb.connect(args.db, read_only=True) as con:
        try:
            pairs, scope = select_pairs(con, args.client_id, args.asset_id, Path(args.assets_file))
        except ValueError as exc:
            parser.error(str(exc))
    result = run_trips(pairs, scope, args.db, args.workers, args.poi, log=lambda m: print(f"  {m}", flush=True))
    if result is None:
        print("Sin rutas detectadas.")
        return
    print(f"Listo: {write_outputs(result, Path(args.out_dir))}")


if __name__ == "__main__":
    main()
