"""
Reparto del tiempo de un recorrido o de un paso por una geocerca (casos 1, 3 y 6).

Trabaja sobre posiciones proyectadas en metros (xy) y sus marcas de tiempo GPS en
segundos (t). Con una posición cada 1-2 min, las velocidades son promedios por
segmento entre posiciones consecutivas.

- Detención (criterios del caso 1): posiciones dentro de STOP_TOL_M de la primera,
  a menos de STOP_SPEED_KMH, durante al menos MIN_STOP_S. Va del primer registro
  detenido al primero en movimiento.
- Caso 3: el tiempo se reparte en categorías excluyentes que suman el total:
  detenido; no clasificable (segmento de más de GAP_FLAG_S sin ser parte de una
  detención); circulación lenta (debajo de SLOW_KMH); circulación (el resto).
"""
from __future__ import annotations

import numpy as np

MAX_SEGMENT_S = 20 * 60      # segmentos más largos son huecos de datos y no se usan
GAP_FLAG_S = 5 * 60          # segmento más largo que esto = tiempo poco preciso (no clasificable si no es parada)
STOP_SPEED_KMH = 5.0         # caso 1: velocidad igual o cercana a cero
STOP_TOL_M = 100.0           # caso 1: tolerancia de posición por variación del GPS
MIN_STOP_S = 3 * 60          # caso 1: persistencia mínima (3-5 min)
SLOW_KMH = 20.0              # caso 3: circulación lenta = movimiento por debajo de esto (promedio del segmento;
                             # con una posición cada 1-2 min, un paso normal por la plaza promedia 30-60 km/h)


def stop_segments(xy, t, i0: int, i1: int) -> set[int]:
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


def time_breakdown(xy, t, run: list[int], stop_segs: set[int], t_in: float, t_out: float) -> dict:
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
