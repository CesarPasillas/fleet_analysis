#!/usr/bin/env python3
"""
Validación de rutas/escalas contra los eventos de entrega del propio GPS, desde la línea
de comandos. La lógica está en backend/app/delivery_validation.py (la misma que usa la
API /trips/deliveries*).

Uso: primero detect_route_turnarounds.py --client-id C --asset-id ... --out-dir D, luego
     validate_delivery_events.py --client-id C --out-dir D
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "backend"))

from app.analytics_store import get_default_duckdb_path  # noqa: E402
from app.delivery_validation import run_validation, write_outputs  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[1])
    parser.add_argument("--db", default=str(get_default_duckdb_path()))
    parser.add_argument("--client-id", type=int, required=True)
    parser.add_argument("--out-dir", required=True, help="carpeta con la salida de detect_route_turnarounds.py")
    args = parser.parse_args()
    out = Path(args.out_dir)
    with duckdb.connect(args.db, read_only=True) as con:
        result = run_validation(con, out, args.client_id, log=lambda m: print(f"  {m}", flush=True))
    write_outputs(result, out)
    print((out / "validacion_entregas.md").read_text(encoding="utf-8"))


if __name__ == "__main__":
    main()
