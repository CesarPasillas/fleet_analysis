#!/usr/bin/env python3
"""
Caso 3: demoras anómalas en el cruce de casetas de peaje.

Usa los cruces de detect_toll_crossings.py (cruces.csv), que ya traen el tiempo
en la geocerca de 2 km repartido en detenido, lento, circulación y no clasificable.

1. Cruces evaluables: estado_registro completo y no dudosos. Las estancias de más
   de una hora dentro de la geocerca (pernocta, instalación ajena) se evalúan y se
   reportan, pero no forman parte de las referencias: no son tiempo de cruce.
2. Patrón histórico por plaza, sentido y franja horaria; si la franja tiene menos
   de MIN_REF_FRANJA cruces se usa plaza y sentido (MIN_REF como mínimo). El cruce
   evaluado se excluye de su propia referencia.
3. Umbrales: P95 (demora elevada) con al menos MIN_REF_P95 cruces de referencia y
   P99 (extrema) con al menos MIN_REF_P99; con menos historial se usan
   p75 + 1.5·IQR y p75 + 3·IQR (el umbral extremo nunca queda por debajo del
   elevado). Una demora además debe superar la mediana por MIN_EXCESS_S. Se
   informa la diferencia contra la mediana.
4. Motivo: el exceso sobre la mediana se compara componente por componente
   (detenido, lento, no clasificable) contra la mediana de cada componente. Si
   el motivo es la detención, se indica si ocurrió junto a la plaza (fila o
   cobro, a menos de STOP_AT_PLAZA_M de las casetas) o fuera de ella (parador,
   gasolinera u otra instalación dentro de la geocerca).
5. Recurrencia: plaza, sentido y franja con al menos RECUR_MIN_ALERTS demoras que
   son al menos RECUR_MIN_SHARE de sus cruces.
6. Indicadores de flujo: cruces y unidades distintas por plaza y semana.

Salida (en la carpeta de los cruces): caso3_demoras.csv (un cruce por fila con su
referencia, umbral, severidad y motivo), caso3_patrones.csv, caso3_recurrencia.csv
y caso3_flujo_semanal.csv.
"""
from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
OUT_DIR = ROOT / "data" / "casetas"

FRANJAS = [(0, 6, "madrugada"), (6, 12, "mañana"), (12, 18, "tarde"), (18, 24, "noche")]
MIN_REF = 8
MIN_REF_FRANJA = 20
MIN_REF_P95 = 20
MIN_REF_P99 = 100
MIN_EXCESS_S = 120           # una demora debe superar la mediana por al menos esto (evita alertas triviales
                             # cuando la referencia es muy estable y el IQR es de segundos)
RECUR_MIN_ALERTS = 3
RECUR_MIN_SHARE = 0.2
COMPONENTS = ("t_detenido_s", "t_lento_s", "t_no_clasificable_s")
STOP_AT_PLAZA_M = 500.0      # detención a más de esto de las casetas = fuera de la plaza (parador, gasolinera...)
COMPONENT_LABEL = {"t_detenido_s": "detención", "t_lento_s": "circulación lenta",
                   "t_no_clasificable_s": "datos insuficientes"}


def franja(hour: int) -> str:
    return next(name for lo, hi, name in FRANJAS if lo <= hour < hi)


def evaluate(ev: pd.DataFrame) -> pd.DataFrame:
    ev = ev.copy()
    ev["franja"] = pd.to_datetime(ev["t_cross"]).dt.hour.map(franja)   # t_cross siempre existe
    ev["evaluable"] = (ev["estado_registro"] == "completo") & ~ev["cruce_dudoso"] & ev["entorno_s"].notna()
    ref_ok = ev["evaluable"] & ~ev["estancia_larga"]
    cols = ["lugar_detencion", "referencia", "n_ref", "mediana_s", "umbral_elevada_s", "umbral_extrema_s", "metodo_umbral",
            "exceso_s", "severidad", "motivo"] + [f"mediana_{c}" for c in COMPONENTS]
    for c in cols:
        ev[c] = None
    for i in ev.index[ev["evaluable"]]:
        row = ev.loc[i]
        same = (ev["plaza_id"] == row.plaza_id) & (ev["sentido"] == row.sentido) & ref_ok
        same.loc[i] = False
        ref, scope = ev[same & (ev["franja"] == row.franja)], "plaza, sentido y franja"
        if len(ref) < MIN_REF_FRANJA:
            ref, scope = ev[same], "plaza y sentido"
        if len(ref) < MIN_REF:
            ev.at[i, "referencia"] = "historial insuficiente"
            ev.at[i, "n_ref"] = len(ref)
            continue
        x = ref["entorno_s"].astype(float)
        p25, p50, p75, p95, p99 = np.percentile(x, [25, 50, 75, 95, 99])
        iqr = p75 - p25
        high = p95 if len(ref) >= MIN_REF_P95 else p75 + 1.5 * iqr
        extreme = max(p99 if len(ref) >= MIN_REF_P99 else p75 + 3 * iqr, high)
        method = ("P95/P99" if len(ref) >= MIN_REF_P99 else
                  "P95 / p75+3·IQR" if len(ref) >= MIN_REF_P95 else "p75+1.5·IQR / p75+3·IQR")
        total = float(row.entorno_s)
        sev = ("estancia" if row.estancia_larga else
               "normal" if total - p50 < MIN_EXCESS_S else
               "extrema" if total > extreme else "elevada" if total > high else "normal")
        med_comp = {c: float(ref[c].median()) for c in COMPONENTS}
        motive = None
        if sev in ("elevada", "extrema"):
            excess = {c: float(row[c]) - med_comp[c] for c in COMPONENTS}
            main = sorted((v, c) for c, v in excess.items() if v > 0)[::-1]
            if not main:
                motive = "sin componente dominante"
            elif len(main) > 1 and main[1][0] >= 0.5 * main[0][0]:
                both = sorted((main[0][1], main[1][1]), key=COMPONENTS.index)
                motive = f"{COMPONENT_LABEL[both[0]]} y {COMPONENT_LABEL[both[1]]}"
            else:
                motive = f"principalmente {COMPONENT_LABEL[main[0][1]]}"
            if "detención" in motive and pd.notna(row.dist_detencion_caseta_m):
                ev.at[i, "lugar_detencion"] = ("junto a la plaza" if row.dist_detencion_caseta_m <= STOP_AT_PLAZA_M
                                               else "fuera de la plaza")
        elif sev == "estancia":
            motive = "detención de más de una hora dentro de la geocerca"
        ev.loc[i, ["referencia", "n_ref", "mediana_s", "umbral_elevada_s", "umbral_extrema_s", "metodo_umbral",
                   "exceso_s", "severidad", "motivo"]] = [
            scope, len(ref), round(p50), round(high), round(extreme), method, round(total - p50), sev, motive]
        for c in COMPONENTS:
            ev.at[i, f"mediana_{c}"] = round(med_comp[c])
    ev.loc[~ev["evaluable"], "referencia"] = "no evaluable"
    return ev


def patterns(ev: pd.DataFrame) -> pd.DataFrame:
    ref = ev[ev["evaluable"] & ~ev["estancia_larga"]]
    rows = []
    for (pid, sentido), g in ref.groupby(["plaza_id", "sentido"]):
        x = g["entorno_s"].astype(float)
        all_g = ev[(ev["plaza_id"] == pid) & (ev["sentido"] == sentido)]
        row = {"plaza_id": pid, "name": g["name"].iloc[0], "sentido": sentido, "n_validos": len(g),
               "n_total": len(all_g), "pct_no_evaluables": round(100 * (1 - len(g) / len(all_g)), 1),
               "n_assets": g["assetId"].nunique()}
        for q in (25, 50, 75, 95, 99):
            row[f"entorno_p{q}_s"] = round(float(np.percentile(x, q)))
        row["entorno_iqr_s"] = row["entorno_p75_s"] - row["entorno_p25_s"]
        for c in COMPONENTS:
            row[f"{c}_mediana"] = round(float(g[c].median()))
            row[f"{c}_p75"] = round(float(g[c].quantile(0.75)))
        rows.append(row)
    return pd.DataFrame(rows).sort_values("n_validos", ascending=False)


def recurrence(ev: pd.DataFrame) -> pd.DataFrame:
    rated = ev[ev["severidad"].notna()]
    g = rated.groupby(["plaza_id", "name", "sentido", "franja"], dropna=False)
    out = g.agg(n_cruces=("severidad", "size"),
                n_demoras=("severidad", lambda s: int(s.isin(["elevada", "extrema"]).sum())),
                n_extremas=("severidad", lambda s: int((s == "extrema").sum())),
                exceso_mediano_s=("exceso_s", lambda s: float(pd.to_numeric(s).median()))).reset_index()
    out["pct_demoras"] = (100 * out["n_demoras"] / out["n_cruces"]).round(1)
    out["recurrente"] = (out["n_demoras"] >= RECUR_MIN_ALERTS) & (out["pct_demoras"] >= 100 * RECUR_MIN_SHARE)
    return out.sort_values(["recurrente", "n_demoras"], ascending=False)


def weekly_flow(ev: pd.DataFrame) -> pd.DataFrame:
    ev = ev.assign(semana=pd.to_datetime(ev["t_cross"]).dt.to_period("W").astype(str))
    return (ev[~ev["cruce_dudoso"]].groupby(["plaza_id", "name", "semana"], dropna=False)
            .agg(cruces=("assetId", "size"), unidades=("assetId", "nunique"),
                 entorno_mediana_s=("entorno_s", "median")).reset_index())


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("carpeta", nargs="?", default="cliente_64_16_assets",
                        help="carpeta de data/casetas con cruces.csv")
    args = parser.parse_args()

    folder = OUT_DIR / args.carpeta
    ev = evaluate(pd.read_csv(folder / "cruces.csv"))
    keep = ["plaza_id", "name", "sentido", "assetId", "clientId", "viaje_n", "t_entry", "t_cross", "t_exit",
            "franja", "estado_registro", "evaluable", "entorno_s", "t_detenido_s", "t_lento_s", "t_circulacion_s",
            "t_no_clasificable_s", "dist_detencion_caseta_m", "max_server_delay_s", "referencia", "n_ref", "mediana_s", "umbral_elevada_s",
            "umbral_extrema_s", "metodo_umbral", "exceso_s", "severidad", "motivo", "lugar_detencion"] + \
           [f"mediana_{c}" for c in COMPONENTS]
    ev.reindex(columns=keep).to_csv(folder / "caso3_demoras.csv", index=False)
    patterns(ev).to_csv(folder / "caso3_patrones.csv", index=False)
    rec = recurrence(ev)
    rec.to_csv(folder / "caso3_recurrencia.csv", index=False)
    weekly_flow(ev).to_csv(folder / "caso3_flujo_semanal.csv", index=False)

    sev = ev["severidad"].value_counts()
    print(f"{len(ev)} cruces · {int(ev['evaluable'].sum())} evaluables · "
          f"{int(ev['severidad'].notna().sum())} con referencia suficiente")
    print("severidad:", sev.to_dict())
    alerts = ev[ev["severidad"].isin(["elevada", "extrema"])]
    print("motivos:", (alerts["motivo"] + alerts["lugar_detencion"].map(lambda v: f" ({v})" if v else ""))
          .value_counts().to_dict())
    print(f"{int(rec['recurrente'].sum())} combinaciones plaza-sentido-franja con demoras recurrentes -> {folder}")


if __name__ == "__main__":
    main()
