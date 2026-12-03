#!/usr/bin/env python3
"""
Caso 6, etapa 1: catálogo de casetas de peaje (plazas de cobro) desde OpenStreetMap.

1. Descarga de Overpass todos los elementos barrier=toll_booth de México
   (nodos y vías; de las vías se usa el centro).
2. Agrupa los elementos cercanos en plazas (una plaza tiene varios carriles,
   casetas por sentido y a veces una vía con la forma del edificio).
3. Asocia cada plaza con la carretera más cercana de carreteras_raw.
4. Cuenta cuántos assets y posiciones del snapshot caen dentro de la geocerca
   de 2 km de cada plaza, para documentar qué casetas tiene sentido analizar.

Salida (data/casetas/):
  casetas_osm.json          respuesta cruda de Overpass (caché; --refresh la vuelve a bajar)
  catalogo_casetas.csv      una fila por plaza
  elementos_casetas.csv     una fila por elemento OSM con la plaza asignada

Con --tipo aduanas se hace lo mismo con aduanas y puestos fronterizos
(barrier=border_control, amenity/government=customs) para el caso 3:
aduanas_osm.json, catalogo_aduanas.csv y elementos_aduanas.csv, con plaza_id
desde 10000.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from collections import Counter
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
import requests
from scipy.spatial import cKDTree
from sklearn.cluster import DBSCAN

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "backend"))

from app.analytics_store import get_default_duckdb_path  # noqa: E402
from app.route_detection import _parse_linestring_wkt  # noqa: E402

EARTH_RADIUS_M = 6371000.0
OUT_DIR = ROOT / "data" / "casetas"

OVERPASS_URLS = (
    "https://overpass-api.de/api/interpreter",
    "https://overpass.kumi.systems/api/interpreter",
)
OVERPASS_HEADERS = {"User-Agent": "fleet-analysis-phd/1.0 (research)"}
# --tipo: casetas de peaje (caso 6) o aduanas y puestos fronterizos (caso 3)
CATALOGS = {
    "casetas": {
        "query": '(node["barrier"="toll_booth"](area.mx); way["barrier"="toll_booth"](area.mx););',
        "id_offset": 0,
    },
    "aduanas": {
        "query": ('(nwr["barrier"="border_control"](area.mx); nwr["amenity"="customs"](area.mx);'
                  ' nwr["government"="customs"](area.mx););'),
        "id_offset": 10000,   # para que sus plaza_id nunca coincidan con los de casetas
    },
}
OVERPASS_QUERY = """
[out:json][timeout:170];
area["ISO3166-1"="MX"][admin_level=2]->.mx;
{body}
out center tags;
"""

PLAZA_EPS_M = 400.0          # elementos a menos de esto forman la misma plaza
GEOFENCE_M = 2000.0          # geocerca del documento (radio 2 km)
ROAD_MAX_DIST_M = 500.0      # carretera más lejana que esto no se asocia
ROAD_DENSIFY_M = 100.0
GRID_DEG = 0.02              # celda para el conteo de posiciones (~2.2 km)


def _to_xy(lat: np.ndarray, lon: np.ndarray, lat0: float = 23.0) -> np.ndarray:
    """Proyección equirectangular en metros (suficiente para distancias de pocos km)."""
    k = np.pi / 180.0 * EARTH_RADIUS_M
    return np.column_stack([lon * k * np.cos(np.radians(lat0)), lat * k])


def fetch_overpass(cache: Path, refresh: bool, tipo: str = "casetas") -> list[dict]:
    if cache.exists() and not refresh:
        return json.loads(cache.read_text())["elements"]
    last_err = None
    for url in OVERPASS_URLS:
        try:
            query = OVERPASS_QUERY.format(body=CATALOGS[tipo]["query"])
            resp = requests.post(url, data={"data": query}, headers=OVERPASS_HEADERS, timeout=200)
            resp.raise_for_status()
            payload = resp.json()
            cache.write_text(json.dumps(payload))
            return payload["elements"]
        except (requests.RequestException, ValueError) as err:
            last_err = err
            print(f"  Overpass falló en {url}: {err}")
    raise SystemExit(f"No se pudo descargar el catálogo de Overpass: {last_err}")


def elements_frame(elements: list[dict]) -> pd.DataFrame:
    rows = []
    for el in elements:
        if el["type"] == "node":
            lat, lon = el["lat"], el["lon"]
        else:
            center = el.get("center")
            if not center:
                continue
            lat, lon = center["lat"], center["lon"]
        tags = el.get("tags", {})
        rows.append({
            "osm_type": el["type"],
            "osm_id": el["id"],
            "lat": lat,
            "lon": lon,
            "name": tags.get("name"),
            "operator": tags.get("operator"),
            "is_building": "building" in tags,
            "motor_vehicle": tags.get("motor_vehicle"),
        })
    return pd.DataFrame(rows)


def _clean_name(name: str) -> str:
    """'Caseta de Cobro LEON GUZMAN Km 213 + 070' -> 'LEON GUZMAN Km 213 + 070'."""
    name = re.sub(r"^(caseta|plaza)\s+de\s+cobros?\s*", "", name.strip(), flags=re.I)
    return name.strip(' "-') or name


def build_plazas(el: pd.DataFrame, id_offset: int = 0) -> pd.DataFrame:
    xy = _to_xy(el["lat"].to_numpy(), el["lon"].to_numpy())
    el["plaza_id"] = DBSCAN(eps=PLAZA_EPS_M, min_samples=1).fit_predict(xy) + id_offset

    plazas = []
    for pid, grp in el.groupby("plaza_id"):
        names = [_clean_name(n) for n in grp["name"].dropna()]
        names = [n for n in names if n]
        name_counts = Counter(names)
        operators = Counter(grp["operator"].dropna())
        # el centro de la plaza se toma de los nodos (carriles) si los hay; las vías
        # suelen ser el edificio, que puede estar a un lado de la carretera
        core = grp[grp["osm_type"] == "node"] if (grp["osm_type"] == "node").any() else grp
        plazas.append({
            "plaza_id": int(pid),
            "name": name_counts.most_common(1)[0][0] if name_counts else None,
            "other_names": "; ".join(n for n, _ in name_counts.most_common()[1:4]),
            "operator": operators.most_common(1)[0][0] if operators else None,
            "lat": round(float(core["lat"].mean()), 6),
            "lon": round(float(core["lon"].mean()), 6),
            "n_elements": len(grp),
            "n_nodes": int((grp["osm_type"] == "node").sum()),
            "n_ways": int((grp["osm_type"] == "way").sum()),
            "spread_m": round(float(np.ptp(_to_xy(grp["lat"].to_numpy(), grp["lon"].to_numpy()), axis=0).max()), 0),
            "osm_ids": ";".join(f"{t[0]}{i}" for t, i in zip(grp["osm_type"], grp["osm_id"])),
        })
    return pd.DataFrame(plazas)


def build_road_tree(con: duckdb.DuckDBPyConnection) -> tuple[cKDTree, list[tuple], float]:
    """Árbol con los puntos (densificados) de carreteras_raw.

    Devuelve (árbol, (p_ruta, name, dataset) de cada punto, lat0 de la proyección).
    """
    roads = con.execute(
        "SELECT p_ruta, name, dataset, geometry FROM carreteras_raw WHERE geometry LIKE 'LINESTRING%'"
    ).fetchall()
    pts, idx = [], []
    for i, (_, _, _, wkt) in enumerate(roads):
        coords = _parse_linestring_wkt(wkt)  # [(lat, lon), ...]
        if len(coords) < 2:
            continue
        arr = np.array(coords, dtype=float)
        xy = _to_xy(arr[:, 0], arr[:, 1])
        for a, b in zip(xy[:-1], xy[1:]):
            n = max(1, int(np.hypot(*(b - a)) // ROAD_DENSIFY_M))
            for t in np.linspace(0, 1, n, endpoint=False):
                pts.append(a + (b - a) * t)
                idx.append(i)
        pts.append(xy[-1])
        idx.append(i)
    return cKDTree(np.array(pts)), [roads[i][:3] for i in idx], 23.0


def attach_roads(plazas: pd.DataFrame, con: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    tree, labels, _ = build_road_tree(con)
    dist, nearest = tree.query(_to_xy(plazas["lat"].to_numpy(), plazas["lon"].to_numpy()))
    ok = dist <= ROAD_MAX_DIST_M
    plazas["road_ruta"] = [labels[n][0] if o else None for n, o in zip(nearest, ok)]
    plazas["road_name"] = [labels[n][1] if o else None for n, o in zip(nearest, ok)]
    plazas["road_class"] = [labels[n][2] if o else None for n, o in zip(nearest, ok)]
    plazas["road_dist_m"] = np.round(dist, 0)
    return plazas


def fleet_exposure(plazas: pd.DataFrame, con: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    """Posiciones y assets del snapshot dentro de la geocerca de cada plaza.

    Se filtra por celdas de GRID_DEG alrededor de cada plaza y luego por distancia
    real, para no recorrer los 800 M de posiciones con un cruce punto a punto.
    """
    cells = []
    for p in plazas.itertuples():
        ci, cj = int(np.floor(p.lat / GRID_DEG)), int(np.floor(p.lon / GRID_DEG))
        for di in (-1, 0, 1):
            for dj in (-1, 0, 1):
                cells.append((p.plaza_id, p.lat, p.lon, ci + di, cj + dj))
    con.register("plaza_cells", pd.DataFrame(cells, columns=["plaza_id", "plat", "plon", "ci", "cj"]))
    sql = f"""
        WITH pos AS (
            SELECT assetId, clientId, latitude AS lat, longitude AS lon,
                   CAST(floor(latitude / {GRID_DEG}) AS BIGINT) AS ci,
                   CAST(floor(longitude / {GRID_DEG}) AS BIGINT) AS cj
            FROM pos_raw
            WHERE latitude BETWEEN 14 AND 33 AND longitude BETWEEN -118 AND -86
        )
        SELECT c.plaza_id,
               count(*) AS n_positions,
               count(DISTINCT pos.assetId) AS n_assets,
               count(DISTINCT pos.clientId) AS n_clients
        FROM pos JOIN plaza_cells c USING (ci, cj)
        WHERE 2 * {EARTH_RADIUS_M} * asin(sqrt(
                pow(sin(radians(pos.lat - c.plat) / 2), 2) +
                cos(radians(c.plat)) * cos(radians(pos.lat)) * pow(sin(radians(pos.lon - c.plon) / 2), 2)
              )) <= {GEOFENCE_M}
        GROUP BY c.plaza_id
    """
    exposure = con.execute(sql).df()
    plazas = plazas.merge(exposure, on="plaza_id", how="left")
    for col in ("n_positions", "n_assets", "n_clients"):
        plazas[col] = plazas[col].fillna(0).astype(int)
    return plazas


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--refresh", action="store_true", help="volver a descargar de Overpass")
    parser.add_argument("--no-exposure", action="store_true", help="no contar posiciones de la flota (rápido)")
    parser.add_argument("--tipo", choices=sorted(CATALOGS), default="casetas")
    args = parser.parse_args()

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    print(f"1. Descargando {args.tipo} de OSM…")
    el = elements_frame(fetch_overpass(OUT_DIR / f"{args.tipo}_osm.json", args.refresh, args.tipo))
    print(f"   {len(el)} elementos")

    print("2. Agrupando en plazas…")
    plazas = build_plazas(el, CATALOGS[args.tipo]["id_offset"])
    print(f"   {len(plazas)} plazas ({(plazas['name'].isna()).sum()} sin nombre)")

    con = duckdb.connect(str(get_default_duckdb_path()), read_only=True)
    print("3. Asociando carreteras…")
    plazas = attach_roads(plazas, con)
    if not args.no_exposure:
        print("4. Contando posiciones de la flota dentro de 2 km (tarda varios minutos)…")
        plazas = fleet_exposure(plazas, con)
        plazas = plazas.sort_values(["n_assets", "n_positions"], ascending=False)

    plazas.to_csv(OUT_DIR / f"catalogo_{args.tipo}.csv", index=False)
    el.to_csv(OUT_DIR / f"elementos_{args.tipo}.csv", index=False)
    print(f"Listo: {OUT_DIR / f'catalogo_{args.tipo}.csv'}")


if __name__ == "__main__":
    main()
