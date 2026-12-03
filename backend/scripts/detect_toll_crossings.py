#!/usr/bin/env python3
"""
Caso 6, etapas 3-6: detección de cruces por casetas de peaje, tiempos y sentido.

Usa el catálogo de build_toll_catalog.py (data/casetas/catalogo_casetas.csv).

El GPS de la flota registra una posición cada 1-2 min, no cada 4 s; un camión
atraviesa la geocerca de 2 km con 1-3 posiciones. Por eso todo se calcula sobre
segmentos entre posiciones consecutivas, interpolando en el tiempo:

1. Limpieza: coordenadas nulas/0, marcas de tiempo repetidas y saltos imposibles.
2. Visita: tramo de segmentos consecutivos que tocan la geocerca de 2 km de una
   plaza. La entrada y la salida se interpolan donde el segmento corta el círculo.
3. Cruce: la trayectoria pasa a menos de CROSS_MAX_M de algún elemento OSM de la
   plaza (carriles/casetas). Si no, el vehículo solo circuló cerca por otra vía o
   dio vuelta antes de la plaza, y la visita se descarta. La hora de cruce se
   interpola en el punto más cercano.
   Estado de cada marca (entrada, cruce, salida): observada; estimada si el
   segmento que la contiene dura más de GAP_FLAG_S; indeterminada si la
   trayectoria empieza o termina dentro de la geocerca (hueco de datos). Una marca
   indeterminada deja vacíos los tiempos que dependen de ella, pero el cruce se
   conserva (estado_registro = incompleto).
4. Tiempos (definiciones del documento): entorno = salida - entrada;
   aproximación y espera = cruce - entrada; salida = salida geocerca - cruce.
   Detención observada con los criterios del caso 1: posiciones dentro de
   STOP_TOL_M de la primera, a menos de STOP_SPEED_KMH, durante al menos
   MIN_STOP_S; va del primer registro detenido al primero en movimiento y se
   recorta a la ventana de la visita.
   Descomposición del caso 3 (suma el tiempo en el entorno): detenido; no
   clasificable (segmento de más de GAP_FLAG_S); lento (por debajo de SLOW_KMH);
   circulación (el resto). Las visitas que tocan la geocerca sin pasar por la
   plaza se escriben en visitas_sin_cruce.csv.
5. Sentido: rumbo de la trayectoria en el cruce; por plaza, los rumbos se separan
   en dos sentidos opuestos según el eje principal de la plaza.
6. Carretera de salida: se sigue la trayectoria después de la geocerca hasta
   EXIT_MAX_M (o hasta un hueco de datos o una parada), porque la bifurcación que
   distingue el ramal puede quedar fuera de los 2 km. La carretera de salida es la
   última en la que el vehículo se mantiene EXIT_SETTLE_POINTS posiciones
   seguidas; certeza alta con >= EXIT_HIGH_M observados, media con >= EXIT_MID_M.
7. Destinos posibles: localidades OSM nombradas en la carretera de salida que
   quedan en la dirección del tramo de salida; si no hay, las ciudades más
   pobladas dentro de un cono alrededor de ese rumbo (solo alternativas).
   Certeza: la de la salida si el destino sale de la carretera, baja si sale
   solo del rumbo. Cada sentido de la plaza se nombra con su destino más frecuente.
8. Costo: tarifa del tramo que cobra la plaza (casetas_plaza_tarifa.csv,
   relación revisada a mano con tarifas de CAPUFE y de la SCT; para las demás
   plazas, data/casetas/plaza_tarifa_auto.csv de build_plaza_tariffs.py) para la categoría
   VEHICLE_CLASS. Sin relación, el importe queda indeterminado. Si la tarifa
   disponible entró en vigor después del cruce, el importe se marca así porque
   el documento pide la tarifa vigente en la fecha del cruce. No hay
   transacciones de peaje, así que el importe confirmado queda vacío.

Con --tipo aduanas se usa el catálogo de aduanas y puestos fronterizos (caso 3)
en lugar del de casetas; no hay tarifa y la carpeta de salida lleva el prefijo
aduanas_.

Modos:
  --client-id C --asset-id A   todas las casetas por las que pasó una pareja
                               (A puede ser una lista separada por comas)
  --plaza-id P [--max-assets N] todos los vehículos que pasaron por una plaza

Con --viajes (viajes.csv de detect_route_turnarounds.py) cada cruce se liga a su
viaje base→base y se escribe viajes_casetas.csv (casetas cruzadas por viaje).

Comparación histórica: un cruce es lento si su tiempo en el entorno supera
p75 + SLOW_IQR_K·IQR de los demás cruces precisos de la misma plaza y sentido
(mínimo SLOW_MIN_REF). Un cruce cuya trayectoria pasa a más de DOUBT_DIST_M de
la caseta se marca como dudoso y no entra en las referencias. Con varios assets
se escribe comparacion_assets.csv (tiempo respecto a la flota, lentos, costo).

Salida (data/casetas/<etiqueta>/): cruces.csv (uno por evento),
resumen_plaza_sentido.csv (mediana y rango intercuartil por plaza y sentido) y
mapa_cruces.html (trayectoria, geocerca, entrada/cruce/salida de cada evento).
Requiere data/casetas/localidades_osm.json (place=city|town de OSM).
"""
from __future__ import annotations

import argparse
import json
import re
import sys
import unicodedata
from collections import Counter
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
from scipy.spatial import cKDTree

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "backend"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from app.analytics_store import get_default_duckdb_path  # noqa: E402
from build_toll_catalog import EARTH_RADIUS_M, GEOFENCE_M, OUT_DIR, build_road_tree  # noqa: E402

LOCAL_TZ = "America/Mexico_City"

MAX_SPEED_KMH = 180.0        # saltos más rápidos que esto se descartan como ruido GPS
MAX_SEGMENT_S = 20 * 60      # segmentos más largos son huecos de datos y no se usan
GAP_FLAG_S = 5 * 60          # visita con un segmento más largo que esto = tiempos poco precisos
CROSS_MAX_M = 250.0          # distancia máxima trayectoria-caseta para confirmar el cruce
STOP_SPEED_KMH = 5.0         # caso 1: velocidad igual o cercana a cero
STOP_TOL_M = 100.0           # caso 1: tolerancia de posición por variación del GPS
MIN_STOP_S = 3 * 60          # caso 1: persistencia mínima (3-5 min)
SLOW_KMH = 20.0              # caso 3: circulación lenta = movimiento por debajo de esto (promedio del segmento;
                             # con una posición cada 1-2 min, un paso normal por la plaza promedia 30-60 km/h)
EXIT_MAX_M = 30000.0         # seguimiento máximo después de la geocerca para identificar el ramal
EXIT_HIGH_M = 20000.0        # recorrido observado para certeza alta de la carretera de salida
EXIT_MID_M = 8000.0          # ... y para certeza media
EXIT_SETTLE_POINTS = 3       # posiciones seguidas en la misma carretera para darla por tomada
ROAD_MATCH_M = 300.0
DOUBT_DIST_M = 100.0         # trayectoria a más de esto de la caseta = cruce dudoso (rampa o vía paralela)
SLOW_MIN_REF = 8             # cruces de referencia mínimos por plaza y sentido para marcar un cruce lento
SLOW_IQR_K = 1.5             # lento = entorno > p75 + k·IQR de los demás cruces de la plaza y sentido
LONG_STAY_S = 60 * 60        # detención mayor dentro de la geocerca = estancia, no tiempo de cruce
PLAZA_BBOX_DEG = 0.02        # modo --plaza-id: caja para elegir los assets que pasan por la plaza (~2 km)
TRACK_BBOX_DEG = 0.3         # ... y caja de las posiciones que se cargan de esos assets (~33 km, cubre EXIT_MAX_M)
DEST_MAX_ANGLE = 60.0        # ciudad de la carretera de salida compatible con el rumbo (grados)
DEST_MIN_KM = 15.0           # la localidad donde está la caseta no cuenta como destino
CONE_MAX_ANGLE = 25.0        # sin ciudad en el nombre de la carretera: ciudades dentro de este cono
CONE_MIN_KM, CONE_MAX_KM = 15.0, 300.0
MAP_MAX_EVENTS = 3000        # cruces incluidos en el mapa HTML
VEHICLE_CLASS = "C5"         # supuesto: tractocamión de 5 ejes (no hay categoría por asset en los datos)
PLAZA_TARIFFS = Path(__file__).with_name("casetas_plaza_tarifa.csv")
COMPASS = ["N", "NE", "E", "SE", "S", "SO", "O", "NO"]
# nombres de carreteras que no coinciden con el nombre de la localidad en OSM
CITY_ALIASES = {"MEXICO": "CIUDAD DE MEXICO", "QUERETARO": "SANTIAGO DE QUERETARO"}


def _xy(lat, lon, lat0: float):
    k = np.pi / 180.0 * EARTH_RADIUS_M
    return np.column_stack([np.asarray(lon) * k * np.cos(np.radians(lat0)), np.asarray(lat) * k])


def _compass(bearing: float) -> str:
    return COMPASS[int(((bearing % 360) + 22.5) // 45) % 8]


def load_catalog(tipo: str = "casetas") -> tuple[pd.DataFrame, pd.DataFrame]:
    plazas = pd.read_csv(OUT_DIR / f"catalogo_{tipo}.csv")
    elements = pd.read_csv(OUT_DIR / f"elementos_{tipo}.csv")
    return plazas, elements


def clean_track(df: pd.DataFrame) -> pd.DataFrame:
    df = df[(df["latitude"].abs() > 1) & (df["longitude"].abs() > 1)]
    df = df.sort_values("gpsTimestamp").drop_duplicates("gpsTimestamp")
    # descarta posiciones que implican un salto imposible respecto a la anterior válida
    keep = np.ones(len(df), dtype=bool)
    lat, lon, t = df["latitude"].to_numpy(), df["longitude"].to_numpy(), df["gpsTimestamp"].to_numpy() / 1000.0
    xy = _xy(lat, lon, float(np.median(lat)) if len(lat) else 23.0)
    last = 0
    for i in range(1, len(df)):
        dist = np.hypot(*(xy[i] - xy[last]))
        dt = max(t[i] - t[last], 1.0)
        if dist / dt * 3.6 > MAX_SPEED_KMH:
            keep[i] = False
        else:
            last = i
    return df[keep].reset_index(drop=True)


def _circle_param(a: np.ndarray, b: np.ndarray, c: np.ndarray, r: float, entering: bool) -> float:
    """Parámetro u en [0,1] donde el segmento a→b corta el círculo (c, r)."""
    d = b - a
    f = a - c
    A = d @ d
    if A == 0:
        return 0.0
    B = 2 * f @ d
    C = f @ f - r * r
    disc = B * B - 4 * A * C
    if disc < 0:
        return 0.0 if entering else 1.0
    s = np.sqrt(disc)
    u = (-B - s) / (2 * A) if entering else (-B + s) / (2 * A)
    return float(np.clip(u, 0.0, 1.0))


def _closest_on_segments(a: np.ndarray, b: np.ndarray, p: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """Distancia mínima de cada segmento a→b al punto p y su parámetro u."""
    d = b - a
    dd = np.einsum("ij,ij->i", d, d)
    u = np.where(dd > 0, np.einsum("ij,ij->i", p - a, d) / np.where(dd > 0, dd, 1), 0.0)
    u = np.clip(u, 0.0, 1.0)
    proj = a + d * u[:, None]
    return np.hypot(*(proj - p).T), u


def detect_crossings(track: pd.DataFrame, plazas: pd.DataFrame, elements: pd.DataFrame,
                     road_tree, plaza_ids=None) -> tuple[list[dict], list[dict]]:
    """Cruces confirmados y visitas a la geocerca sin cruce confirmado."""
    if len(track) < 2:
        return [], []
    lat0 = float(track["latitude"].median())
    xy = _xy(track["latitude"], track["longitude"], lat0)
    t = track["gpsTimestamp"].to_numpy() / 1000.0
    st = track["serverTimestamp"].to_numpy() / 1000.0

    plazas = plazas if plaza_ids is None else plazas[plazas["plaza_id"].isin(plaza_ids)]
    pxy = _xy(plazas["lat"], plazas["lon"], lat0)
    ptree = cKDTree(pxy)
    pids = plazas["plaza_id"].to_numpy()
    el_by_plaza = {pid: _xy(g["lat"], g["lon"], lat0) for pid, g in elements.groupby("plaza_id")}

    a, b = xy[:-1], xy[1:]
    seg_dt = np.diff(t)
    seg_len = np.hypot(*(b - a).T)
    seg_ok = (seg_dt > 0) & (seg_dt <= MAX_SEGMENT_S)
    mid = (a + b) / 2

    # segmentos que tocan cada plaza
    touches: dict[int, list[int]] = {}
    for s in np.flatnonzero(seg_ok):
        for j in ptree.query_ball_point(mid[s], GEOFENCE_M + seg_len[s] / 2):
            dist, _ = _closest_on_segments(a[s:s + 1], b[s:s + 1], pxy[j])
            if dist[0] <= GEOFENCE_M:
                touches.setdefault(j, []).append(s)

    cum_m = np.concatenate([[0.0], np.cumsum(np.where(seg_ok, seg_len, 0.0))])
    events, visits = [], []
    for j, segs in touches.items():
        # visitas = corridas de segmentos consecutivos
        runs, cur = [], [segs[0]]
        for s in segs[1:]:
            if s == cur[-1] + 1:
                cur.append(s)
            else:
                runs.append(cur)
                cur = [s]
        runs.append(cur)
        center = pxy[j]
        booths = el_by_plaza.get(pids[j], center[None, :])
        for run in runs:
            ra, rb = a[run], b[run]
            # cruce: punto de la trayectoria más cercano a cualquier caseta de la plaza
            best = (np.inf, None, None)
            for booth in booths:
                dist, u = _closest_on_segments(ra, rb, booth)
                k = int(np.argmin(dist))
                if dist[k] < best[0]:
                    best = (float(dist[k]), k, float(u[k]))
            if best[0] > CROSS_MAX_M:
                # vía cercana, retorno antes de la plaza o instalación ajena
                visits.append({"assetId": int(track["assetId"].iloc[0]), "clientId": int(track["clientId"].iloc[0]),
                               "plaza_id": int(pids[j]), "t_entry": t[run[0]], "t_exit": t[run[-1] + 1],
                               "dist_min_caseta_m": round(best[0]), "n_segmentos": len(run)})
                continue
            _, k, u = best
            s_cross = run[k]
            t_cross = t[s_cross] + u * seg_dt[s_cross]

            s_in, s_out = run[0], run[-1]
            inside_first = np.hypot(*(a[s_in] - center)) <= GEOFENCE_M
            inside_last = np.hypot(*(b[s_out] - center)) <= GEOFENCE_M
            u_in = 0.0 if inside_first else _circle_param(a[s_in], b[s_in], center, GEOFENCE_M, True)
            u_out = 1.0 if inside_last else _circle_param(a[s_out], b[s_out], center, GEOFENCE_M, False)
            t_in = t[s_in] + u_in * seg_dt[s_in]
            t_out = t[s_out] + u_out * seg_dt[s_out]

            stop_segs = _observed_stops(xy, t, s_in, s_out + 1)
            breakdown = _time_breakdown(xy, t, run, stop_segs, t_in, t_out)
            stop_s = breakdown["t_detenido_s"]
            # dónde ocurrió la detención: distancia de las posiciones detenidas a la caseta más cercana
            # (junto a la plaza = fila o cobro; lejos = parador, gasolinera u otra instalación)
            stop_pts = [i for i in stop_segs if s_in <= i <= s_out + 1]
            stop_dist = (float(np.median([np.min(np.hypot(*(booths - xy[i]).T)) for i in stop_pts]))
                         if stop_pts else None)

            entry_state = ("indeterminada" if inside_first
                           else "estimada" if seg_dt[s_in] > GAP_FLAG_S else "observada")
            exit_state = ("indeterminada" if inside_last
                          else "estimada" if seg_dt[s_out] > GAP_FLAG_S else "observada")
            cross_state = "estimada" if seg_dt[s_cross] > GAP_FLAG_S else "observada"
            states = {entry_state, exit_state, cross_state}
            record_state = ("incompleto" if "indeterminada" in states
                            else "estimado" if "estimada" in states else "completo")
            t_entry = None if entry_state == "indeterminada" else t_in
            t_exit = None if exit_state == "indeterminada" else t_out

            # rumbo en el cruce: de la posición previa a la siguiente alrededor del segmento
            p0, p1 = xy[max(s_cross - 1, s_in)], xy[min(s_cross + 2, s_out + 1)]
            if np.allclose(p0, p1):
                p0, p1 = a[s_cross], b[s_cross]
            bearing = float(np.degrees(np.arctan2(p1[0] - p0[0], p1[1] - p0[1])) % 360)

            exit_info = _exit_road(track, xy, t, cum_m, s_out + 1, road_tree)
            look_end = exit_info["end_idx"]
            lat_arr, lon_arr = track["latitude"].to_numpy(), track["longitude"].to_numpy()

            def at(seg: int, u_: float) -> list[float]:
                return [round(float(lat_arr[seg] + u_ * (lat_arr[seg + 1] - lat_arr[seg])), 6),
                        round(float(lon_arr[seg] + u_ * (lon_arr[seg + 1] - lon_arr[seg])), 6)]

            lo, hi = max(s_in - 2, 0), max(look_end, s_out + 2)
            events.append({
                "assetId": int(track["assetId"].iloc[0]),
                "clientId": int(track["clientId"].iloc[0]),
                "plaza_id": int(pids[j]),
                "t_entry": t_entry,
                "t_cross": t_cross,
                "t_exit": t_exit,
                "entorno_s": round(t_exit - t_entry) if t_entry and t_exit else None,
                "aproximacion_espera_s": round(t_cross - t_entry) if t_entry else None,
                "salida_s": round(t_exit - t_cross) if t_exit else None,
                "detencion_s": round(stop_s),
                **breakdown,
                "dist_detencion_caseta_m": round(stop_dist) if stop_dist is not None else None,
                "estado_registro": record_state,
                "estado_entrada": entry_state,
                "estado_cruce": cross_state,
                "estado_salida": exit_state,
                "cross_dist_m": round(best[0]),
                "bearing": round(bearing),
                "rumbo": _compass(bearing),
                "n_points_inside": int(sum(np.hypot(*(xy[i] - center)) <= GEOFENCE_M
                                           for i in range(s_in, s_out + 2))),
                "max_segment_s": int(seg_dt[run].max()),
                "max_server_delay_s": int(np.max(st[s_in:s_out + 2] - t[s_in:s_out + 2])),
                "exit_road": exit_info["road"],
                "secuencia_salida": exit_info["sequence"],
                "km_observados_salida": round(exit_info["observed_m"] / 1000, 1),
                "certeza_salida": exit_info["certainty"],
                # rumbo del tramo de salida (cruce → fin del tramo revisado): distingue ramales
                "bearing_salida": round(float(_bearing_dist(*at(s_cross, u),
                                                            lat_arr[min(hi, len(track) - 1)],
                                                            lon_arr[min(hi, len(track) - 1)])[0])),
                "_t_in": t_in,
                "_t_out": t_out,
                "_entry_pt": at(s_in, u_in),
                "_cross_pt": at(s_cross, u),
                "_exit_pt": at(s_out, u_out),
                "_track": [[round(float(lat_arr[i]), 6), round(float(lon_arr[i]), 6), int(t[i])]
                           for i in range(lo, min(hi, len(track) - 1) + 1)],
            })
    return events, visits


def _observed_stops(xy, t, i0: int, i1: int) -> set[int]:
    """Segmentos (índice del punto inicial) que forman paradas con los criterios del caso 1."""
    stop_segs, i, n = set(), i0, len(t)
    while i <= i1:
        j = i + 1
        while (j < n and t[j] - t[j - 1] <= MAX_SEGMENT_S
               and np.hypot(*(xy[j] - xy[i])) <= STOP_TOL_M
               and np.hypot(*(xy[j] - xy[j - 1])) / max(t[j] - t[j - 1], 1) * 3.6 < STOP_SPEED_KMH):
            j += 1
        # parada: del primer registro detenido (i) al primero en movimiento (j); si después
        # viene un hueco o termina la trayectoria, hasta el último registro detenido (j - 1)
        last = j if j < n and t[j] - t[j - 1] <= MAX_SEGMENT_S else j - 1
        if j - 1 > i and t[last] - t[i] >= MIN_STOP_S:
            stop_segs.update(range(i, last))
            i = j
        else:
            i += 1
    return stop_segs


def _time_breakdown(xy, t, run: list[int], stop_segs: set[int], t_in: float, t_out: float) -> dict:
    """Caso 3: reparte [t_in, t_out] en detenido, lento, circulación y no clasificable
    (categorías excluyentes que suman el tiempo total)."""
    out = {"t_detenido_s": 0.0, "t_lento_s": 0.0, "t_circulacion_s": 0.0, "t_no_clasificable_s": 0.0}
    for s in run:
        overlap = max(0.0, min(t[s + 1], t_out) - max(t[s], t_in))
        if overlap == 0:
            continue
        dt = t[s + 1] - t[s]
        if s in stop_segs:
            key = "t_detenido_s"
        elif dt > GAP_FLAG_S:
            key = "t_no_clasificable_s"
        elif np.hypot(*(xy[s + 1] - xy[s])) / max(dt, 1) * 3.6 < SLOW_KMH:
            key = "t_lento_s"
        else:
            key = "t_circulacion_s"
        out[key] += overlap
    return {k: round(v) for k, v in out.items()}


def _exit_road(track, xy, t, cum_m, start_idx, road_tree) -> dict:
    """Sigue la trayectoria después de la geocerca para identificar la carretera de salida."""
    info = {"road": None, "sequence": None, "observed_m": 0.0, "certainty": "baja", "end_idx": start_idx}
    n = len(track)
    if start_idx >= n:
        return info
    end = start_idx
    while (end + 1 < n and cum_m[end + 1] - cum_m[start_idx] <= EXIT_MAX_M
           and t[end + 1] - t[end] <= MAX_SEGMENT_S
           and not (np.hypot(*(xy[end + 1] - xy[end])) < STOP_TOL_M and t[end + 1] - t[end] >= MIN_STOP_S)):
        end += 1
    info["end_idx"] = end
    info["observed_m"] = float(cum_m[end] - cum_m[start_idx])
    if road_tree is None:
        return info
    tree, road_labels, tree_lat0 = road_tree
    idx = np.arange(start_idx, end + 1)
    pts = _xy(track["latitude"].to_numpy()[idx], track["longitude"].to_numpy()[idx], tree_lat0)
    dist, nearest = tree.query(pts)
    names = [road_labels[k][1] for k, d in zip(nearest, dist) if d <= ROAD_MATCH_M]
    if not names:
        return info
    sequence = [names[0]]
    for name in names[1:]:
        if name != sequence[-1]:
            sequence.append(name)
    # última carretera en la que se mantiene EXIT_SETTLE_POINTS posiciones seguidas
    road = names[-1]
    run = len(names) - next((k + 1 for k in range(len(names) - 1, -1, -1) if names[k] != road), 0)
    if run < EXIT_SETTLE_POINTS:
        road = Counter(names).most_common(1)[0][0]
    info["road"] = road
    info["sequence"] = " → ".join(sequence)
    info["certainty"] = ("alta" if info["observed_m"] >= EXIT_HIGH_M and run >= EXIT_SETTLE_POINTS
                         else "media" if info["observed_m"] >= EXIT_MID_M else "baja")
    return info


def _norm(text: str) -> str:
    text = unicodedata.normalize("NFKD", str(text)).encode("ascii", "ignore").decode()
    return re.sub(r"\s+", " ", re.sub(r"[^A-Z0-9 ]", " ", text.upper())).strip()


def load_localities() -> pd.DataFrame:
    elements = json.loads((OUT_DIR / "localidades_osm.json").read_text())["elements"]
    rows = []
    for el in elements:
        tags = el.get("tags", {})
        if "name" not in tags or "lat" not in el:
            continue
        try:
            pop = int(re.sub(r"[^0-9]", "", tags.get("population", "")) or 0)
        except ValueError:
            pop = 0
        if not pop:
            pop = 100_000 if tags.get("place") == "city" else 10_000
        rows.append({"name": tags["name"], "norm": _norm(tags["name"]), "lat": el["lat"], "lon": el["lon"],
                     "place": tags.get("place"), "population": pop})
    return pd.DataFrame(rows)


def _bearing_dist(lat1, lon1, lat2, lon2):
    """Rumbo (grados) y distancia (km) aproximados de (lat1, lon1) a cada destino."""
    dx = (np.asarray(lon2) - lon1) * np.cos(np.radians(lat1)) * 111.32
    dy = (np.asarray(lat2) - lat1) * 110.57
    return np.degrees(np.arctan2(dx, dy)) % 360, np.hypot(dx, dy)


def _angle_diff(a, b):
    return np.abs((np.asarray(a) - b + 180) % 360 - 180)


def compatible_destinations(lat: float, lon: float, bearing: float, exit_road: str | None,
                            localities: pd.DataFrame, limit: int = 3) -> tuple[list[str], str]:
    """Ciudades hacia las que puede continuar el vehículo.

    1. Las localidades nombradas en la carretera de salida ('MEXICO - QUERETARO')
       que quedan en la dirección del rumbo (método 'carretera').
    2. Si ninguna sirve, las ciudades más pobladas dentro de un cono alrededor del
       rumbo (método 'rumbo'), que son solo alternativas compatibles.
    """
    if exit_road:
        found = []
        for part in re.split(r"\s+-\s+|\(|\)", exit_road):
            key = _norm(re.sub(r"\b(ENT|CARR|LIBRAMIENTO|DIRECTO|ENTRONQUE)\b\.?", " ", part, flags=re.I))
            key = CITY_ALIASES.get(key, key)
            if len(key) < 4:
                continue
            match = localities[localities["norm"] == key]
            if match.empty:
                match = localities[localities["norm"].str.contains(rf"\b{re.escape(key)}\b", regex=True)]
            if match.empty:
                continue
            # hay localidades homónimas en todo el país: se toma la más cercana que sea compatible
            brg, dist = _bearing_dist(lat, lon, match["lat"], match["lon"])
            ok = (dist >= DEST_MIN_KM) & (dist <= CONE_MAX_KM) & (_angle_diff(brg, bearing) <= DEST_MAX_ANGLE)
            if ok.any():
                k = int(np.argmin(np.where(ok, dist, np.inf)))
                found.append((float(_angle_diff(brg[k], bearing)), match["name"].iloc[k]))
        if found:
            return [n for _, n in sorted(set(found))][:limit], "carretera"
    cities = localities[localities["place"] == "city"]
    brg, dist = _bearing_dist(lat, lon, cities["lat"], cities["lon"])
    ok = (_angle_diff(brg, bearing) <= CONE_MAX_ANGLE) & (dist >= CONE_MIN_KM) & (dist <= CONE_MAX_KM)
    cand = cities[ok].assign(score=cities["population"][ok] / np.sqrt(dist[ok]))
    return cand.nlargest(limit, "score")["name"].tolist(), "rumbo"


def merge_overlapping(events: pd.DataFrame) -> pd.DataFrame:
    """Un mismo paso puede tocar 2-3 plazas del catálogo a menos de 2 km entre sí
    (cuerpos A/B, casetas de sentido separado, duplicados de OSM). Las visitas de
    un vehículo que se traslapan en el tiempo se reducen a la de la caseta más
    cercana a la trayectoria; las demás quedan en plazas_alternas."""
    events = events.sort_values(["clientId", "assetId", "_t_in"]).reset_index(drop=True)
    group = np.zeros(len(events), dtype=int)
    g, end, key = 0, -np.inf, None
    for i, (cid, aid, t_in, t_out) in enumerate(events[["clientId", "assetId", "_t_in", "_t_out"]].itertuples(index=False)):
        k = (cid, aid)
        if k != key or t_in > end:
            g += 1
            end, key = t_out, k
        else:
            end = max(end, t_out)
        group[i] = g
    events["grupo"] = group
    keep = events.loc[events.groupby("grupo")["cross_dist_m"].idxmin()].copy()
    alternates = events.groupby("grupo")["plaza_id"].apply(list)
    keep["plazas_alternas"] = [
        ";".join(str(p) for p in alternates[gr] if p != pid) for gr, pid in zip(keep["grupo"], keep["plaza_id"])
    ]
    return keep.drop(columns="grupo").reset_index(drop=True)


def assign_direction(events: pd.DataFrame, plazas: pd.DataFrame, localities: pd.DataFrame) -> pd.DataFrame:
    """Separa los cruces de cada plaza en dos sentidos opuestos por su eje principal
    y nombra cada sentido con la ciudad compatible más frecuente."""
    events = events.copy()
    events["sentido"] = None
    loc = plazas.set_index("plaza_id")[["lat", "lon"]]
    for pid, grp in events.groupby("plaza_id"):
        theta = np.radians(grp["bearing"].to_numpy())
        axis = np.angle(np.exp(2j * theta).mean()) / 2   # eje (mod 180°)
        along = np.cos(theta - axis) >= 0
        for flag in (True, False):
            sel = grp.index[along == flag]
            if not len(sel):
                continue
            mean_b = float(np.degrees(np.angle(np.exp(1j * np.radians(events.loc[sel, "bearing"])).mean())) % 360)
            roads = events.loc[sel, "exit_road"].dropna()
            main_road = roads.mode().iloc[0] if len(roads) else None
            dests, _ = compatible_destinations(loc.at[pid, "lat"], loc.at[pid, "lon"], mean_b, main_road,
                                               localities, limit=1)
            label = f"hacia {dests[0]} ({_compass(mean_b)})" if dests else f"hacia {_compass(mean_b)}"
            events.loc[sel, "sentido"] = label
    return events


def flag_slow(ev: pd.DataFrame) -> pd.DataFrame:
    """Comparación histórica: cada cruce contra los demás cruces precisos de su plaza y
    sentido (sin incluirse a sí mismo, como en el caso 4), con mediana y rango intercuartil."""
    ev = ev.copy()
    ev["cruce_dudoso"] = ev["cross_dist_m"] > DOUBT_DIST_M
    usable = (ev["estado_registro"] == "completo") & ~ev["estancia_larga"] & ~ev["cruce_dudoso"]
    for col in ("entorno_ref_mediana", "entorno_ref_umbral", "n_ref"):
        ev[col] = np.nan
    ev["cruce_lento"] = False
    for _, g in ev.groupby(["plaza_id", "sentido"]):
        ref_all = g[usable.loc[g.index]]
        for i in g.index:
            if pd.isna(ev.at[i, "entorno_s"]):
                continue
            ref = ref_all["entorno_s"].drop(i, errors="ignore").astype(float)
            if len(ref) < SLOW_MIN_REF:
                continue
            p25, p50, p75 = np.percentile(ref, [25, 50, 75])
            ev.at[i, "entorno_ref_mediana"] = p50
            ev.at[i, "entorno_ref_umbral"] = p75 + SLOW_IQR_K * (p75 - p25)
            ev.at[i, "n_ref"] = len(ref)
            ev.at[i, "cruce_lento"] = bool(ev.at[i, "entorno_s"] > ev.at[i, "entorno_ref_umbral"])
    return ev


def compare_assets(ev: pd.DataFrame) -> pd.DataFrame:
    """Una fila por vehículo: cuánto tarda en las casetas respecto a la flota y cuánto paga."""
    rows = []
    for (cid, aid), g in ev.groupby(["clientId", "assetId"]):
        ref = g[g["entorno_ref_mediana"].notna()]
        rows.append({
            "clientId": cid, "assetId": aid, "n_cruces": len(g), "n_plazas": g["plaza_id"].nunique(),
            "n_cruces_comparables": len(ref),
            "entorno_vs_flota_mediana": round(float((ref["entorno_s"] / ref["entorno_ref_mediana"]).median()), 2)
            if len(ref) else np.nan,
            "cruces_lentos": int(g["cruce_lento"].sum()),
            "pct_lentos": round(100 * g["cruce_lento"].sum() / len(ref), 1) if len(ref) else np.nan,
            "min_detenido_en_casetas": round(g.loc[~g["estancia_larga"], "detencion_s"].sum() / 60, 1),
            "estancias_largas": int(g["estancia_larga"].sum()),
            "cruces_dudosos": int(g["cruce_dudoso"].sum()),
            "importe_estimado": float(g["importe_estimado"].sum()),
            "cruces_sin_tarifa": int((g["estado_importe"] == "indeterminado").sum()),
        })
    return pd.DataFrame(rows)


def summarize(events: pd.DataFrame, plazas: pd.DataFrame) -> pd.DataFrame:
    def q(s, p):
        return float(np.percentile(s, p)) if len(s) else np.nan

    rows = []
    for (pid, sentido), g in events.groupby(["plaza_id", "sentido"]):
        good = g[(g["estado_registro"] == "completo") & ~g["estancia_larga"] & ~g["cruce_dudoso"]]
        row = {"plaza_id": pid, "sentido": sentido, "n_cruces": len(g), "n_cruces_precisos": len(good),
               "n_assets": g["assetId"].nunique(), "n_lentos": int(g["cruce_lento"].sum()),
               "n_dudosos": int(g["cruce_dudoso"].sum()),
               "cross_dist_m_mediana": float(g["cross_dist_m"].median())}
        for col in ("entorno_s", "aproximacion_espera_s", "detencion_s"):
            row[f"{col}_mediana"] = q(good[col], 50)
            row[f"{col}_p25"] = q(good[col], 25)
            row[f"{col}_p75"] = q(good[col], 75)
        row["salida_principal"] = g["exit_road"].mode().iloc[0] if g["exit_road"].notna().any() else None
        rows.append(row)
    out = pd.DataFrame(rows)
    return plazas[["plaza_id", "name", "road_name"]].merge(out, on="plaza_id")


def write_map(ev: pd.DataFrame, plazas: pd.DataFrame, elements: pd.DataFrame, path: Path, label: str) -> None:
    total = len(ev)
    shown = ev if total <= MAP_MAX_EVENTS else ev.sample(MAP_MAX_EVENTS, random_state=0).sort_values(["assetId", "t_cross"])
    used = shown["plaza_id"].unique().tolist()
    used += [int(a) for alt in shown["plazas_alternas"].dropna() for a in str(alt).split(";") if a]
    booths = elements[elements["plaza_id"].isin(used)].groupby("plaza_id")
    plaza_info = {}
    for row in plazas[plazas["plaza_id"].isin(used)].itertuples():
        pts = booths.get_group(row.plaza_id)[["lat", "lon"]].round(6).values.tolist() \
            if row.plaza_id in booths.groups else []
        plaza_info[int(row.plaza_id)] = {"name": row.name if isinstance(row.name, str) else None,
                                         "lat": row.lat, "lon": row.lon, "booths": pts}
    cols = ["plaza_id", "name", "road_name", "assetId", "clientId", "t_entry", "t_cross", "t_exit", "entorno_s",
            "aproximacion_espera_s", "salida_s", "detencion_s", "t_detenido_s", "t_lento_s", "t_circulacion_s",
            "t_no_clasificable_s", "dist_detencion_caseta_m", "cross_dist_m", "bearing", "rumbo", "sentido",
            "n_points_inside", "max_segment_s", "estado_registro", "estado_entrada", "estado_cruce",
            "estado_salida", "estancia_larga", "max_server_delay_s", "exit_road", "secuencia_salida",
            "km_observados_salida", "certeza_salida", "destinos_posibles", "destino_metodo", "certeza_destino",
            "plazas_alternas", "viaje_n", "cruce_dudoso", "cruce_lento", "entorno_ref_mediana",
            "entorno_ref_umbral", "n_ref", "categoria_vehicular", "tarifa_tramo", "tarifa_fuente",
            "tarifa_vigente_desde", "tarifa_confianza", "importe_estimado", "estado_importe",
            "_entry_pt", "_cross_pt", "_exit_pt", "_track"]
    records = json.loads(shown.reindex(columns=cols).to_json(orient="records"))
    data = {"title": f"Cruces por casetas · {label.replace('_', ' ')}", "geofence_m": GEOFENCE_M,
            "gap_flag_s": GAP_FLAG_S, "plazas": plaza_info, "events": records,
            "truncated": total if total > MAP_MAX_EVENTS else None}
    template = Path(__file__).with_name("mapa_casetas_template.html").read_text(encoding="utf-8")
    path.write_text(template.replace("__DATA__", json.dumps(data, ensure_ascii=False, separators=(",", ":"))),
                    encoding="utf-8")


def attach_costs(ev: pd.DataFrame) -> pd.DataFrame:
    tariffs = pd.read_csv(PLAZA_TARIFFS)
    auto_path = OUT_DIR / "plaza_tarifa_auto.csv"
    if auto_path.exists():
        # relación automática (build_plaza_tariffs.py) solo para plazas sin relación revisada a mano
        auto = pd.read_csv(auto_path)
        tariffs = pd.concat([tariffs, auto[~auto["plaza_id"].isin(tariffs["plaza_id"])][tariffs.columns]])
    tariffs = tariffs.rename(columns={"tramo": "tarifa_tramo", "fuente": "tarifa_fuente",
                                      "vigente_desde": "tarifa_vigente_desde", "confianza": "tarifa_confianza",
                                      VEHICLE_CLASS: "importe_estimado"})
    ev = ev.merge(tariffs[["plaza_id", "tarifa_tramo", "tarifa_fuente", "tarifa_vigente_desde",
                           "tarifa_confianza", "importe_estimado"]], on="plaza_id", how="left")
    ev["categoria_vehicular"] = VEHICLE_CLASS
    later = pd.to_datetime(ev["tarifa_vigente_desde"]) > pd.to_datetime(ev["t_cross"].str[:10])
    ev["estado_importe"] = np.select(
        [ev["importe_estimado"].isna(), later],
        ["indeterminado", "estimado con tarifa posterior al cruce"], "estimado")
    ev["importe_confirmado"] = np.nan
    return ev


def attach_trips(ev: pd.DataFrame, trips: pd.DataFrame) -> pd.DataFrame:
    """Asigna a cada cruce el viaje base→base (detect_route_turnarounds.py) que lo contiene."""
    ev = ev.copy()
    ev["viaje_n"] = pd.array([pd.NA] * len(ev), dtype="Int64")
    t_cross = pd.to_datetime(ev["t_cross"])
    for trip in trips.itertuples():
        # inicio/fin vienen redondeados al minuto
        start = pd.to_datetime(trip.inicio)
        end = pd.to_datetime(trip.fin) + pd.Timedelta(seconds=59)
        sel = (ev["assetId"] == trip.assetId) & (ev["clientId"] == trip.clientId) & t_cross.between(start, end)
        ev.loc[sel, "viaje_n"] = trip.viaje_n
    return ev


def trip_summary(ev: pd.DataFrame, trips: pd.DataFrame) -> pd.DataFrame:
    """Una fila por viaje: casetas cruzadas en orden, tiempo en sus entornos y detenciones."""
    rows = []
    for trip in trips.itertuples():
        g = ev[(ev["viaje_n"] == trip.viaje_n) & (ev["assetId"] == trip.assetId)
               & (ev["clientId"] == trip.clientId)].sort_values("t_cross")
        normal = g[~g["estancia_larga"]]
        rows.append({
            "viaje_n": trip.viaje_n, "assetId": trip.assetId, "clientId": trip.clientId,
            "inicio": trip.inicio, "fin": trip.fin,
            "origen": f"{trip.sitio_origen} ({trip.rol_origen})", "destino": trip.sitio_destino,
            "km": trip.km, "horas_total": trip.horas_total,
            "n_cruces": len(g),
            "casetas": " → ".join(
                f"{n if isinstance(n, str) else f'Plaza {pid} s/n' + (f' ({r})' if isinstance(r, str) else '')} [{sen}]"
                for n, pid, r, sen in zip(g["name"], g["plaza_id"], g["road_name"], g["sentido"])),
            "min_en_entornos": round(normal["entorno_s"].sum() / 60, 1),
            "min_detenido_en_casetas": round(normal["detencion_s"].sum() / 60, 1),
            "cruces_con_detencion": int((normal["detencion_s"] > 0).sum()),
            "estancias_largas": int(g["estancia_larga"].sum()),
            "importe_estimado": float(g["importe_estimado"].sum()),
            "cruces_sin_tarifa": int((g["estado_importe"] == "indeterminado").sum()),
            "cruces_tarifa_posterior": int((g["estado_importe"] == "estimado con tarifa posterior al cruce").sum()),
            "destinos_tras_ultima_caseta": g["destinos_posibles"].iloc[-1] if len(g) else None,
        })
    return pd.DataFrame(rows)


def load_positions(con, where: str, params: list) -> pd.DataFrame:
    return con.execute(
        f"""SELECT assetId, clientId, latitude, longitude, gpsTimestamp, serverTimestamp
            FROM pos_raw WHERE {where}""",
        params,
    ).df()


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
                        help="viajes.csv de detect_route_turnarounds.py (por omisión, en modo asset: "
                             "docs/rutas_<cliente>_<asset>/viajes.csv si existe)")
    args = parser.parse_args()
    if args.viajes is None and args.client_id is not None and args.asset_id is not None:
        default = ROOT / "docs" / f"rutas_{args.client_id}_{args.asset_id[0]}" / "viajes.csv"
        args.viajes = default if len(args.asset_id) == 1 and default.exists() else None

    plazas, elements = load_catalog(args.tipo)
    con = duckdb.connect(str(get_default_duckdb_path()), read_only=True)
    road_tree = build_road_tree(con)

    if args.plaza_id is not None:
        p = plazas.set_index("plaza_id").loc[args.plaza_id]
        label = f"plaza_{args.plaza_id}"
        print(f"Plaza {args.plaza_id}: {p['name']} ({p['road_name']})")
        # 1) assets con posiciones junto a la plaza; 2) sus posiciones en una caja amplia
        near = con.execute(
            f"""SELECT clientId, assetId, count(*) AS n FROM pos_raw
                WHERE latitude BETWEEN ? AND ? AND longitude BETWEEN ? AND ?
                GROUP BY ALL ORDER BY n DESC, clientId, assetId {f'LIMIT {int(args.max_assets)}' if args.max_assets else ''}""",
            [p.lat - PLAZA_BBOX_DEG, p.lat + PLAZA_BBOX_DEG, p.lon - PLAZA_BBOX_DEG, p.lon + PLAZA_BBOX_DEG],
        ).df()
        con.register("near_assets", near[["clientId", "assetId"]])
        pos = load_positions(
            con,
            """latitude BETWEEN ? AND ? AND longitude BETWEEN ? AND ?
               AND (clientId, assetId) IN (SELECT (clientId, assetId) FROM near_assets)""",
            [p.lat - TRACK_BBOX_DEG, p.lat + TRACK_BBOX_DEG, p.lon - TRACK_BBOX_DEG, p.lon + TRACK_BBOX_DEG],
        )
        plaza_ids = [args.plaza_id]
    elif args.client_id is not None and args.asset_id is not None:
        ids = args.asset_id
        label = f"asset_{args.client_id}_{ids[0]}" if len(ids) == 1 else f"cliente_{args.client_id}_{len(ids)}_assets"
        pos = load_positions(con, f"clientId = ? AND assetId IN ({','.join('?' * len(ids))})", [args.client_id, *ids])
        plaza_ids = None
    else:
        parser.error("usa --plaza-id o --client-id junto con --asset-id")

    print(f"  {len(pos):,} posiciones, {pos['assetId'].nunique()} assets")
    groups = pos.groupby(["clientId", "assetId"])

    events, visits = [], []
    for _, g in groups:
        found, near = detect_crossings(clean_track(g), plazas, elements, road_tree, plaza_ids)
        events.extend(found)
        visits.extend(near)
    if not events:
        print("Sin cruces detectados.")
        return

    localities = load_localities()
    ev = merge_overlapping(pd.DataFrame(events))
    ev = assign_direction(ev, plazas, localities)
    ev["estancia_larga"] = ev["detencion_s"] > LONG_STAY_S
    ev = flag_slow(ev)
    loc = plazas.set_index("plaza_id")
    dest = [compatible_destinations(loc.at[r.plaza_id, "lat"], loc.at[r.plaza_id, "lon"], r.bearing_salida, r.exit_road,
                                    localities) for r in ev.itertuples()]
    ev["destinos_posibles"] = ["; ".join(d) for d, _ in dest]
    ev["destino_metodo"] = [m for _, m in dest]
    ev["certeza_destino"] = np.where((ev["destino_metodo"] == "carretera") & (ev["destinos_posibles"] != ""),
                                     ev["certeza_salida"], "baja")
    for col in ("t_entry", "t_cross", "t_exit"):
        ev[col] = (pd.to_datetime(ev[col].astype(float), unit="s", utc=True)
                   .dt.tz_convert(LOCAL_TZ).dt.strftime("%Y-%m-%d %H:%M:%S"))
    for col in ("entorno_s", "aproximacion_espera_s", "salida_s"):
        ev[col] = ev[col].astype("Int64")
    ev = plazas[["plaza_id", "name", "road_name"]].merge(ev, on="plaza_id").sort_values(["assetId", "t_cross"])
    # si la caseta más cercana no tiene nombre en OSM, se usa el de una plaza alterna del mismo paso
    names = plazas.set_index("plaza_id")["name"]
    for i, row in ev[ev["name"].isna() & ev["plazas_alternas"].astype(bool)].iterrows():
        alt = [names.get(int(a)) for a in str(row["plazas_alternas"]).split(";") if a]
        alt = [n for n in alt if isinstance(n, str)]
        if alt:
            ev.at[i, "name"] = alt[0]

    if args.tipo == "casetas":
        ev = attach_costs(ev)
    else:
        ev = ev.assign(categoria_vehicular=None, tarifa_tramo=None, tarifa_fuente=None, tarifa_vigente_desde=None,
                       tarifa_confianza=None, importe_estimado=np.nan, estado_importe="no aplica",
                       importe_confirmado=np.nan)
        label = f"aduanas_{label}"
    out = OUT_DIR / label
    out.mkdir(parents=True, exist_ok=True)
    if args.viajes is not None:
        trips = pd.read_csv(args.viajes)
        ev = attach_trips(ev, trips)
        trips = trips[trips.set_index(["assetId", "clientId"]).index.isin(
            ev.set_index(["assetId", "clientId"]).index.unique())]
        trip_summary(ev, trips).to_csv(out / "viajes_casetas.csv", index=False)
        print(f"  viajes: {args.viajes} ({ev['viaje_n'].notna().sum()} de {len(ev)} cruces dentro de un viaje)")
    write_map(ev, plazas, elements, out / "mapa_cruces.html", label)
    if visits:
        vis = pd.DataFrame(visits)
        for col in ("t_entry", "t_exit"):
            vis[col] = (pd.to_datetime(vis[col], unit="s", utc=True)
                        .dt.tz_convert(LOCAL_TZ).dt.strftime("%Y-%m-%d %H:%M:%S"))
        plazas[["plaza_id", "name"]].merge(vis, on="plaza_id").to_csv(out / "visitas_sin_cruce.csv", index=False)
    ev.drop(columns=[c for c in ev.columns if c.startswith("_")]).to_csv(
        out / "cruces.csv", index=False)
    if ev["assetId"].nunique() > 1:
        compare_assets(ev).to_csv(out / "comparacion_assets.csv", index=False)
    summary = summarize(ev, plazas)
    summary.to_csv(out / "resumen_plaza_sentido.csv", index=False)
    print(f"  {len(ev)} cruces en {ev['plaza_id'].nunique()} plazas -> {out}")


if __name__ == "__main__":
    main()
