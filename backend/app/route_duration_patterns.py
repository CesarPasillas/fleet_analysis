"""
Caso 3 (antes Caso 5) — Detección de demoras anómalas en rutas vehiculares.

Nota de alcance (igual que el Caso 4): el documento considera agrupar también por
horario, día de la semana, tipo de unidad y conductor. El dataset no tiene driverId
(ver route_stop_patterns.py), y con los volúmenes de viajes por ruta típicos en este
dataset (decenas, no miles), segmentar además por día/hora dejaría muy pocas muestras
por grupo. Por eso el patrón se aprende por ruta (assetId + clientId + ruta) sin esa
segmentación adicional. Las casetas y aduanas del mismo caso se analizan en
backend/scripts/detect_toll_delays.py.

Fases (ver caso de estudio):
  1. Agrupa los recorridos históricos del asset en "rutas habituales" (reutiliza el
     clustering de origen/destino de route_learning.py — misma unidad que el Caso 4).
  2. Reparte el tiempo de cada viaje en detenido, circulación lenta, circulación y no
     clasificable (app.time_breakdown). Un viaje con más de MAX_UNCLASSIFIED_SHARE de
     tiempo no clasificable se considera incompleto: no entra en las referencias ni se
     evalúa. Un viaje no se descarta solo por ser largo (el documento lo pide
     explícitamente: podría reflejar una demora recurrente).
  3. Cada viaje se compara con los demás viajes de su ruta (el evaluado se excluye de
     su propia referencia): mediana y percentiles. Umbral de demora elevada P95 con al
     menos MIN_REF_P95 viajes de referencia y de demora extrema P99 con al menos
     MIN_REF_P99; con menos historial, p75 + 1.5·IQR y p75 + 3·IQR.
  4. Motivo: el exceso sobre la mediana se compara componente por componente
     (detenido, lento, no clasificable) con la mediana de cada uno en la referencia.
"""
from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd

from app.route_learning import cluster_points, extract_route_endpoints, is_meaningful_trip, label_route_patterns
from app.time_breakdown import stop_segments, time_breakdown

_DEFAULT_ORIGIN_RADIUS_KM = 8.0
_DEFAULT_DEST_RADIUS_KM = 8.0
_MIN_TRIPS_FOR_PATTERN = 3
_MIN_REFERENCE_TRIPS = 4
MIN_REF_P95 = 20
MIN_REF_P99 = 100
MIN_EXCESS_HOURS = 0.25          # una demora debe superar la mediana por al menos 15 min
MAX_UNCLASSIFIED_SHARE = 0.5
COMPONENTS = ("t_detenido_s", "t_lento_s", "t_no_clasificable_s")
COMPONENT_LABEL = {"t_detenido_s": "detención", "t_lento_s": "circulación lenta",
                   "t_no_clasificable_s": "datos insuficientes"}
_EARTH_M_PER_DEG = 111_320.0


def trip_time_breakdown(route: dict[str, Any]) -> dict[str, int] | None:
    """Reparte la duración del viaje (posiciones de `components`) en detenido, lento,
    circulación y no clasificable. None si el viaje no tiene posiciones con hora GPS."""
    rows = [(c.get("gps_timestamp"), c.get("latitude"), c.get("longitude"))
            for c in route.get("components") or []]
    df = pd.DataFrame(rows, columns=["t", "lat", "lon"]).dropna()
    if len(df) < 2:
        return None
    df["t"] = pd.to_datetime(df["t"], utc=True, errors="coerce")
    df = df.dropna().sort_values("t").drop_duplicates("t")
    if len(df) < 2:
        return None
    t = (df["t"].astype("int64") // 10**9).to_numpy(dtype=float)
    lat0 = float(df["lat"].median())
    xy = np.column_stack([df["lon"].to_numpy() * _EARTH_M_PER_DEG * np.cos(np.radians(lat0)),
                          df["lat"].to_numpy() * _EARTH_M_PER_DEG])
    segs = list(range(len(t) - 1))
    return time_breakdown(xy, t, segs, stop_segments(xy, t, 0, len(t) - 1), t[0], t[-1])


def _duration_stats(durations: list[float]) -> dict[str, Any]:
    arr = pd.Series(durations, dtype="float64")
    p25, p50, p75, p95 = (float(arr.quantile(q)) for q in (0.25, 0.5, 0.75, 0.95))
    return {
        "count": len(arr),
        "mean_hours": round(float(arr.mean()), 4),
        "median_hours": round(p50, 2),
        "p25_hours": round(p25, 2),
        "p75_hours": round(p75, 2),
        "p95_hours": round(p95, 2),
        "iqr_hours": round(p75 - p25, 2),
        "min_hours": round(float(arr.min()), 2),
        "max_hours": round(float(arr.max()), 2),
    }


def _thresholds(durations: pd.Series) -> dict[str, Any]:
    """Umbrales de demora elevada y extrema para una referencia de duraciones (horas)."""
    p25, p50, p75, p95, p99 = np.percentile(durations, [25, 50, 75, 95, 99])
    iqr = p75 - p25
    n = len(durations)
    high = p95 if n >= MIN_REF_P95 else p75 + 1.5 * iqr
    extreme = max(p99 if n >= MIN_REF_P99 else p75 + 3 * iqr, high)
    method = ("P95/P99" if n >= MIN_REF_P99 else
              "P95 / p75+3·IQR" if n >= MIN_REF_P95 else "p75+1.5·IQR / p75+3·IQR")
    return {"median_hours": float(p50), "high_hours": float(high), "extreme_hours": float(extreme),
            "method": method}


def build_route_duration_patterns(
    routes: list[dict[str, Any]],
    origin_radius_km: float = _DEFAULT_ORIGIN_RADIUS_KM,
    dest_radius_km: float = _DEFAULT_DEST_RADIUS_KM,
    min_trips_for_pattern: int = _MIN_TRIPS_FOR_PATTERN,
) -> dict[str, Any]:
    """Agrupa los recorridos por ruta habitual y describe su tiempo de viaje (mediana,
    percentiles y reparto del tiempo). Los viajes incompletos no forman parte del patrón."""
    valid_idx: list[int] = []
    endpoints: list[tuple[float, float, float, float]] = []
    for i, r in enumerate(routes):
        if not is_meaningful_trip(r):
            continue
        ep = extract_route_endpoints(r)
        if ep is not None and r.get("duration_hours") is not None:
            valid_idx.append(i)
            endpoints.append(ep)

    if not valid_idx:
        return {
            "total_routes_input": len(routes), "total_route_groups": 0,
            "origin_radius_km": origin_radius_km, "dest_radius_km": dest_radius_km,
            "route_patterns": [],
        }

    origin_assign, _ = cluster_points([(e[0], e[1]) for e in endpoints], origin_radius_km)
    dest_assign, _ = cluster_points([(e[2], e[3]) for e in endpoints], dest_radius_km)
    endpoint_of = dict(zip(valid_idx, endpoints))

    route_groups: dict[tuple[int, int], list[int]] = {}
    for local_i, route_i in enumerate(valid_idx):
        key = (origin_assign[local_i], dest_assign[local_i])
        route_groups.setdefault(key, []).append(route_i)

    patterns: list[dict[str, Any]] = []
    for (oid, did), route_indices in route_groups.items():
        if len(route_indices) < min_trips_for_pattern:
            continue

        breakdowns = {i: trip_time_breakdown(routes[i]) for i in route_indices}
        incomplete = [i for i in route_indices if _is_incomplete(routes[i], breakdowns[i])]
        complete = [i for i in route_indices if i not in incomplete]
        stats = _duration_stats([float(routes[i]["duration_hours"]) for i in (complete or route_indices)])
        comp_median = {
            c: round(float(np.median([breakdowns[i][c] for i in complete if breakdowns[i]])) / 3600, 2)
            if any(breakdowns[i] for i in complete) else None
            for c in ("t_detenido_s", "t_lento_s", "t_circulacion_s", "t_no_clasificable_s")
        }

        patterns.append({
            "origin_cluster_id": oid,
            "destination_cluster_id": did,
            # Centro de los inicios/fines de los viajes de este patrón (no del cluster completo,
            # que a 8 km puede mezclar dos bases cercanas).
            **{k: round(sum(endpoint_of[i][j] for i in route_indices) / len(route_indices), 5)
               for j, k in enumerate(("origin_lat", "origin_lon", "destination_lat", "destination_lon"))},
            "total_trips": len(route_indices),
            "route_indices": route_indices,
            "incomplete_trip_indices": incomplete,
            "duration_stats": stats,
            "median_breakdown_hours": {k.removeprefix("t_").removesuffix("_s"): v for k, v in comp_median.items()},
            "breakdowns": breakdowns,
        })

    patterns.sort(key=lambda p: -p["total_trips"])
    label_route_patterns(patterns)
    return {
        "total_routes_input": len(routes),
        "total_route_groups": len(patterns),
        "origin_radius_km": origin_radius_km,
        "dest_radius_km": dest_radius_km,
        "route_patterns": patterns,
    }


def _is_incomplete(route: dict[str, Any], breakdown: dict[str, int] | None) -> bool:
    if breakdown is None:
        return True
    total = sum(breakdown.values())
    return total > 0 and breakdown["t_no_clasificable_s"] / total > MAX_UNCLASSIFIED_SHARE


def evaluate_route_durations(
    route_pattern: dict[str, Any],
    routes: list[dict[str, Any]],
    min_reference_trips: int = _MIN_REFERENCE_TRIPS,
) -> list[tuple[int, dict[str, Any]]]:
    """Evalúa cada viaje completo de la ruta habitual contra los demás viajes completos
    de la misma ruta (leave-one-out). Devuelve lista vacía si la ruta no tiene al menos
    `min_reference_trips` viajes de referencia además del evaluado."""
    incomplete = set(route_pattern["incomplete_trip_indices"])
    complete = [i for i in route_pattern["route_indices"] if i not in incomplete]
    if len(complete) - 1 < min_reference_trips:
        return []
    breakdowns = route_pattern["breakdowns"]
    results: list[tuple[int, dict[str, Any]]] = []
    for route_idx in complete:
        others = [i for i in complete if i != route_idx]
        ref = pd.Series([float(routes[i]["duration_hours"]) for i in others])
        results.append((route_idx, _flag_trip(routes[route_idx], breakdowns[route_idx], ref,
                                              [breakdowns[i] for i in others])))
    return results


def _flag_trip(route: dict[str, Any], breakdown: dict[str, int], ref: pd.Series,
               ref_breakdowns: list[dict[str, int]]) -> dict[str, Any]:
    duration = float(route["duration_hours"])
    th = _thresholds(ref)
    excess = duration - th["median_hours"]
    if excess < MIN_EXCESS_HOURS or duration <= th["high_hours"]:
        severity = "ninguna"
    else:
        severity = "extrema" if duration > th["extreme_hours"] else "elevada"

    motive = None
    if severity != "ninguna":
        comp_excess = {c: breakdown[c] - float(np.median([b[c] for b in ref_breakdowns])) for c in COMPONENTS}
        main = sorted(((v, c) for c, v in comp_excess.items() if v > 0), reverse=True)
        if not main:
            motive = "sin componente dominante"
        elif len(main) > 1 and main[1][0] >= 0.5 * main[0][0]:
            both = sorted((main[0][1], main[1][1]), key=COMPONENTS.index)
            motive = f"{COMPONENT_LABEL[both[0]]} y {COMPONENT_LABEL[both[1]]}"
        else:
            motive = f"principalmente {COMPONENT_LABEL[main[0][1]]}"

    return {
        "duration_hours": round(duration, 2),
        "reference_trips": len(ref),
        "median_hours": round(th["median_hours"], 2),
        "high_threshold_hours": round(th["high_hours"], 2),
        "extreme_threshold_hours": round(th["extreme_hours"], 2),
        "threshold_method": th["method"],
        "excess_hours": round(excess, 2),
        "pct_over_median": round(excess / th["median_hours"] * 100, 1) if th["median_hours"] > 0 else None,
        "is_delayed": severity != "ninguna",
        "severity": severity,
        "motive": motive,
        "breakdown_hours": {k.removeprefix("t_").removesuffix("_s"): round(v / 3600, 2)
                            for k, v in breakdown.items()},
    }
