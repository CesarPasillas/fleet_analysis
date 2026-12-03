#!/usr/bin/env python3
"""
Caso 6, etapa 8: relación automática plaza de cobro → tramo de la SCT que cobra.

Usa tarifas_sct.csv (fetch_sct_tariffs.py), catalogo_casetas.csv
(build_toll_catalog.py), las localidades de OSM y los cruces ya detectados
(para conocer el eje de circulación de cada plaza).

1. Ubica los extremos de cada tramo ("Tepeji del Río - Palmillas") en las
   localidades de OSM. Hay muchos homónimos; se eligen parejas cuya distancia en
   línea recta es compatible con la longitud oficial del tramo y, entre ellas, la
   que tiene una caseta del catálogo en su corredor (un tramo de cuota pasa por
   alguna plaza), luego la de localidades mayores. Primero se ubica la vía
   completa ("Guadalajara - Colima"); los extremos de sus tramos deben quedar a
   menos de VIA_CORRIDOR_KM (o VIA_CORRIDOR_FRAC de su longitud) de ella. Los extremos "Ent. X"
   (entronques) no se pueden ubicar y esos tramos se omiten.
2. Un tramo es candidato para una plaza si la plaza cae en su corredor (distancia
   al segmento entre extremos <= CORRIDOR_MIN_M o CORRIDOR_FRAC·longitud) y el
   segmento es paralelo al eje de circulación observado en la plaza.
3. Se prefiere el tramo "directo": la plaza queda en su interior (no junto a un
   extremo); entre esos, el más corto. Si no hay, el tramo con un extremo más
   cercano a la plaza (plazas nombradas por la localidad donde termina el tramo).
   La tarifa de la vía completa solo se usa si la vía no tiene tramos.

Es una aproximación: en sistemas cerrados la tarifa depende de la entrada y la
salida. casetas_plaza_tarifa.csv (revisado a mano) tiene prioridad sobre esta tabla.

Salida: data/casetas/plaza_tarifa_auto.csv y, con --validar, la comparación con
la tabla manual.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(Path(__file__).resolve().parent))

from build_toll_catalog import OUT_DIR  # noqa: E402
from detect_toll_crossings import PLAZA_TARIFFS, _norm  # noqa: E402

CORRIDOR_MIN_M = 4000.0
CORRIDOR_FRAC = 0.15
ALIGN_MAX_DEG = 45.0
ENDPOINT_NEAR_M = 6000.0     # plaza a menos de esto de un extremo = plaza "de extremo", no interior
STRAIGHT_MIN, STRAIGHT_MAX = 0.3, 2.0   # distancia en línea recta / longitud oficial del tramo
                                        # (holgado: hay longitudes copiadas por error en la SCT)
VIA_CORRIDOR_KM = 30.0
VIA_CORRIDOR_FRAC = 0.25
CROSSING_DIRS = ("asset_64_2728", "plaza_17", "cliente_64_16_assets")
STOPWORDS = r"\b(ENT|ENTRONQUE|AUT|AUTOPISTA|LIB|LIBRAMIENTO|CARR|CARRETERA|PUENTE|CERRADO|II|I|III)\b"


def load_places() -> pd.DataFrame:
    rows = []
    for name in ("localidades_osm.json", "localidades_menores_osm.json"):
        path = OUT_DIR / name
        if not path.exists():
            continue
        for el in json.loads(path.read_text())["elements"]:
            tags = el.get("tags", {})
            if "name" in tags and "lat" in el:
                rows.append({"name": tags["name"], "norm": _norm(tags["name"]), "lat": el["lat"], "lon": el["lon"],
                             "mayor": tags.get("place") in ("city", "town")})
    return pd.DataFrame(rows).drop_duplicates(["norm", "lat", "lon"])


def _is_junction(text: str) -> bool:
    """'Ent. Ameca' es el entronque con el camino a Ameca, no Ameca: no se puede ubicar."""
    return bool(re.match(r"\s*(ent\b|entronque\b|ent\.)", text, flags=re.I))


def _clean_endpoint(text: str) -> str:
    text = re.sub(r"\(.*?\)", " ", text)
    key = _norm(text)
    key = re.sub(r"^CD\b", "CIUDAD", key)
    key = re.sub(STOPWORDS, " ", key)
    return re.sub(r"\s+", " ", key).strip()


def _km(lat1, lon1, lat2, lon2):
    dx = (np.asarray(lon2) - lon1) * np.cos(np.radians((np.asarray(lat2) + lat1) / 2)) * 111.32
    dy = (np.asarray(lat2) - lat1) * 110.57
    return np.hypot(dx, dy)


def _seg_dist_km(alat, alon, blat, blon, plat, plon):
    """Distancia (km) de cada punto (plat, plon) a cada segmento a→b; forma (segmentos, puntos)."""
    k = np.array([111.32 * np.cos(np.radians(23.0)), 110.57])
    a = np.column_stack([alon, alat]) * k
    b = np.column_stack([blon, blat]) * k
    pt = np.column_stack([plon, plat]) * k
    d = b - a
    dd = np.maximum(np.einsum("ij,ij->i", d, d), 1e-9)
    u = np.clip(((pt[None, :, :] - a[:, None, :]) * d[:, None, :]).sum(-1) / dd[:, None], 0, 1)
    proj = a[:, None, :] + d[:, None, :] * u[..., None]
    return np.hypot(*(proj - pt[None, :, :]).transpose(2, 0, 1))


def geocode_tramos(tariffs: pd.DataFrame, places: pd.DataFrame, plazas: pd.DataFrame) -> pd.DataFrame:
    groups = {k: (g[["lat", "lon"]].to_numpy(), g["mayor"].to_numpy()) for k, g in places.groupby("norm")}
    plaza_lat, plaza_lon = plazas["lat"].to_numpy(), plazas["lon"].to_numpy()

    def lookup(key: str):
        # nombre exacto y, si es suficientemente largo, nombres que lo contienen
        # ('ACATLAN' -> 'Acatlán de Juárez'); primero las localidades mayores
        hits = [groups[key]] if key in groups else []
        if len(key) >= 5:
            hits += [v for k, v in groups.items() if k != key and re.search(rf"\b{re.escape(key)}\b", k)]
        if not hits:
            return None
        pts, big = np.vstack([h[0] for h in hits]), np.concatenate([h[1] for h in hits])
        order = np.argsort(~big, kind="stable")
        return pts[order], big[order]

    out, vias = [], {}
    # primero las vías completas: sus tramos se buscan cerca de ellas
    tariffs = tariffs.sort_values("es_via_completa", ascending=False)
    for row in tariffs.itertuples():
        parts = [p for p in re.split(r"\s+-\s+", row.tramo) if p.strip()]
        if len(parts) != 2 or not row.long_km or any(_is_junction(p) for p in parts):
            continue
        cands = [lookup(_clean_endpoint(part)) for part in parts]
        if any(c is None for c in cands):
            continue
        (a, a_big), (b, b_big) = cands
        via = vias.get(row.via_id)
        if via is not None and not row.es_via_completa:
            lim = max(VIA_CORRIDOR_KM, VIA_CORRIDOR_FRAC * via[4])
            a_in = _seg_dist_km([via[0]], [via[1]], [via[2]], [via[3]], a[:, 0], a[:, 1])[0] <= lim
            b_in = _seg_dist_km([via[0]], [via[1]], [via[2]], [via[3]], b[:, 0], b[:, 1])[0] <= lim
            a, a_big, b, b_big = a[a_in], a_big[a_in], b[b_in], b_big[b_in]
            if len(a) == 0 or len(b) == 0:
                continue
        a, a_big, b, b_big = a[:3000], a_big[:3000], b[:3000], b_big[:3000]
        d = _km(a[:, None, 0], a[:, None, 1], b[None, :, 0], b[None, :, 1])
        ratio = d / row.long_km
        ii, jj = np.nonzero((ratio >= STRAIGHT_MIN) & (ratio <= STRAIGHT_MAX))
        if len(ii) == 0:
            continue
        if len(ii) > 20000:   # nombres demasiado comunes en ambos extremos: no se puede decidir
            continue
        corridor_km = max(CORRIDOR_MIN_M, CORRIDOR_FRAC * row.long_km * 1000) / 1000
        near = _seg_dist_km(a[ii, 0], a[ii, 1], b[jj, 0], b[jj, 1], plaza_lat, plaza_lon).min(axis=1)
        small = 2 - a_big[ii].astype(int) - b_big[jj].astype(int)
        score = np.where(near <= corridor_km, small + np.abs(ratio[ii, jj] - 0.8), np.inf)
        if not np.isfinite(score).any():
            continue
        k = int(np.argmin(score))
        i, j = ii[k], jj[k]
        if row.es_via_completa:
            vias[row.via_id] = (a[i, 0], a[i, 1], b[j, 0], b[j, 1], row.long_km)
        out.append({**row._asdict(), "a_lat": a[i, 0], "a_lon": a[i, 1], "b_lat": b[j, 0], "b_lon": b[j, 1]})
    return pd.DataFrame(out).drop(columns="Index")


def plaza_axes() -> dict[int, float]:
    """Eje de circulación (0-180°) de cada plaza según los rumbos de sus cruces."""
    frames = [pd.read_csv(OUT_DIR / d / "cruces.csv", usecols=["plaza_id", "bearing"])
              for d in CROSSING_DIRS if (OUT_DIR / d / "cruces.csv").exists()]
    if not frames:
        return {}
    ev = pd.concat(frames)
    axes = {}
    for pid, g in ev.groupby("plaza_id"):
        theta = np.radians(g["bearing"].to_numpy())
        axes[int(pid)] = float(np.degrees(np.angle(np.exp(2j * theta).mean()) / 2) % 180)
    return axes


def assign(plazas: pd.DataFrame, tramos: pd.DataFrame, axes: dict[int, float]) -> pd.DataFrame:
    has_sections = tramos.groupby("via_id")["es_via_completa"].apply(lambda s: (~s).any())
    lat0 = 23.0
    kx, ky = 111320 * np.cos(np.radians(lat0)), 110570
    ax = np.column_stack([tramos["a_lon"] * kx, tramos["a_lat"] * ky])
    bx = np.column_stack([tramos["b_lon"] * kx, tramos["b_lat"] * ky])
    d = bx - ax
    dd = np.einsum("ij,ij->i", d, d)
    seg_brg = np.degrees(np.arctan2(d[:, 0], d[:, 1])) % 180
    long_m = tramos["long_km"].to_numpy() * 1000
    rows = []
    for p in plazas.itertuples():
        pt = np.array([p.lon * kx, p.lat * ky])
        u = np.einsum("ij,ij->i", pt - ax, d) / np.where(dd > 0, dd, 1)
        proj = ax + d * np.clip(u, 0, 1)[:, None]
        dist = np.hypot(*(proj - pt).T)
        d_end = np.minimum(np.hypot(*(ax - pt).T), np.hypot(*(bx - pt).T))
        ok = dist <= np.maximum(CORRIDOR_MIN_M, CORRIDOR_FRAC * long_m)
        if p.plaza_id in axes:
            diff = np.abs((seg_brg - axes[p.plaza_id] + 90) % 180 - 90)
            ok &= diff <= ALIGN_MAX_DEG
        full = tramos["es_via_completa"].to_numpy() & tramos["via_id"].map(has_sections).to_numpy()
        cand = np.flatnonzero(ok & ~full)
        if len(cand) == 0:
            continue
        interior = cand[(u[cand] > 0.05) & (u[cand] < 0.95) & (d_end[cand] > ENDPOINT_NEAR_M)]
        if len(interior):
            k = interior[np.argmin(long_m[interior])]
            kind = "interior"
        else:
            k = cand[np.argmin(d_end[cand])]
            kind = "extremo"
        t = tramos.iloc[k]
        rows.append({"plaza_id": p.plaza_id, "plaza": p.name if isinstance(p.name, str) else None,
                     "via_id": t.via_id, "via": t.via, "tramo": t.tramo,
                     "fuente": "SCT tarifa vigente (relación automática)", "vigente_desde": t.vigente_desde,
                     "C5": t.C5, "confianza": "automática", "nota": f"plaza {kind}; {len(cand)} tramos candidatos",
                     "dist_corredor_m": round(float(dist[k])), "eje_observado": p.plaza_id in axes})
    return pd.DataFrame(rows)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--validar", action="store_true", help="comparar con la tabla revisada a mano")
    args = parser.parse_args()

    tariffs = pd.read_csv(OUT_DIR / "tarifas_sct.csv")
    # un tramo con el mismo nombre que la vía puede venir también como tramo de una plaza
    # ('Guadalajara - Zapotlanejo'): en ese caso cuenta como tramo, no como vía completa
    tariffs["es_via_completa"] = tariffs.groupby(["via_id", "tramo"])["es_via_completa"].transform("all")
    tariffs = tariffs.drop_duplicates(["via_id", "tramo"])
    places = load_places()
    plazas = pd.read_csv(OUT_DIR / "catalogo_casetas.csv")
    tramos = geocode_tramos(tariffs, places, plazas)
    print(f"{len(tramos)} de {len(tariffs)} tramos ubicados")
    auto = assign(plazas, tramos, plaza_axes())
    auto.to_csv(OUT_DIR / "plaza_tarifa_auto.csv", index=False)
    print(f"{len(auto)} de {len(plazas)} plazas con tramo -> {OUT_DIR / 'plaza_tarifa_auto.csv'}")

    if args.validar:
        manual = pd.read_csv(PLAZA_TARIFFS)
        cmp = manual[["plaza_id", "plaza", "tramo", "C5"]].merge(
            auto[["plaza_id", "tramo", "C5", "nota"]], on="plaza_id", how="left", suffixes=("_manual", "_auto"))
        cmp["coincide"] = cmp["tramo_manual"] == cmp["tramo_auto"]
        print(cmp.to_string(index=False))


if __name__ == "__main__":
    main()
