#!/usr/bin/env python3
"""
Caso 3: vuelve a calcular las demoras anómalas de una carpeta de cruces ya
existente (data/casetas/<carpeta>/cruces.csv). La lógica está en
backend/app/toll_delays.py; detect_toll_crossings.py ya la corre al terminar.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "backend"))

from app.toll_crossings import OUT_DIR  # noqa: E402
from app.toll_delays import write_delays  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("carpeta", nargs="?", default="cliente_64_16_assets",
                        help="carpeta de data/casetas con cruces.csv")
    args = parser.parse_args()

    folder = OUT_DIR / args.carpeta
    ev = write_delays(folder)
    sev = ev["severidad"].value_counts()
    print(f"{len(ev)} cruces · {int(ev['evaluable'].sum())} evaluables · "
          f"{int(ev['severidad'].notna().sum())} con referencia suficiente")
    print("severidad:", sev.to_dict())
    alerts = ev[ev["severidad"].isin(["elevada", "extrema"])]
    print("motivos:", (alerts["motivo"] + alerts["lugar_detencion"].map(lambda v: f" ({v})" if v else ""))
          .value_counts().to_dict())
    print(f"-> {folder}")


if __name__ == "__main__":
    main()
