"""
Casetas de peaje (caso 6) y aduanas (caso 3) para la API.

El cálculo de cruces (app.toll_crossings) tarda de segundos (un asset) a varios
minutos (una plaza con cientos de assets), así que corre en un hilo y deja sus
resultados en data/casetas/<etiqueta>/, la misma carpeta que escribe el script
backend/scripts/detect_toll_crossings.py. Los endpoints de lectura solo leen esos
CSV, de modo que lo calculado por línea de comandos también aparece en la app.
"""
from __future__ import annotations

import json
import logging
import re
import threading
import time
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd

from app.analytics_store import get_default_duckdb_path
from app.toll_crossings import (
    OUT_DIR, PLAZA_TARIFFS, build_road_tree, find_trips, result_label, run_crossings, write_outputs,
)
from app.toll_delays import write_delays

_log = logging.getLogger(__name__)

TIPOS = ("casetas", "aduanas")
_LABEL_RE = re.compile(r"^[a-z0-9_]+$")
MAX_TABLE_ROWS = 5000        # cruces devueltos al navegador (la plaza 17 tiene ~4,000)

# columnas que la tabla de la app necesita; cruces.csv tiene más
CROSSING_COLUMNS = [
    "plaza_id", "name", "road_name", "assetId", "clientId", "viaje_n", "t_entry", "t_cross", "t_exit",
    "entorno_s", "aproximacion_espera_s", "salida_s", "detencion_s", "dist_detencion_caseta_m",
    "estado_registro", "sentido", "exit_road", "certeza_salida", "destinos_posibles", "certeza_destino",
    "cross_dist_m", "estancia_larga", "cruce_dudoso", "cruce_lento", "entorno_ref_mediana", "n_ref",
    "tarifa_tramo", "tarifa_fuente", "tarifa_confianza", "importe_estimado", "estado_importe", "plazas_alternas",
]

_jobs: dict[str, dict] = {}
_jobs_lock = threading.Lock()
_road_tree = None
_road_tree_lock = threading.Lock()


def _records(df: pd.DataFrame | None) -> list[dict]:
    if df is None or df.empty:
        return []
    return df.replace({np.nan: None}).to_dict(orient="records")


def _folder(label: str) -> Path:
    if not _LABEL_RE.match(label):
        raise ValueError("Etiqueta inválida")
    folder = OUT_DIR / label
    if not (folder / "cruces.csv").exists():
        raise FileNotFoundError(f"No hay resultados para {label}")
    return folder


def _get_road_tree(con: duckdb.DuckDBPyConnection):
    """El árbol de carreteras tarda ~10 s en construirse; se reutiliza entre cálculos."""
    global _road_tree
    with _road_tree_lock:
        if _road_tree is None:
            _road_tree = build_road_tree(con)
        return _road_tree


# ── Catálogo ──────────────────────────────────────────────────────────────────

def get_catalog(tipo: str) -> dict:
    path = OUT_DIR / f"catalogo_{tipo}.csv"
    if not path.exists():
        return {"available": False, "plazas": []}
    plazas = pd.read_csv(path)
    tariffs = set()
    if tipo == "casetas":
        tariffs = set(pd.read_csv(PLAZA_TARIFFS)["plaza_id"])
        auto = OUT_DIR / "plaza_tarifa_auto.csv"
        if auto.exists():
            tariffs |= set(pd.read_csv(auto)["plaza_id"])
    plazas["con_tarifa"] = plazas["plaza_id"].isin(tariffs)
    cols = ["plaza_id", "name", "road_name", "lat", "lon", "n_assets", "n_positions", "con_tarifa"]
    plazas = plazas[[c for c in cols if c in plazas]].sort_values("n_assets", ascending=False)
    return {"available": True, "tipo": tipo, "plazas": _records(plazas)}


# ── Resultados existentes ─────────────────────────────────────────────────────

def list_results() -> list[dict]:
    rows = []
    for csv in sorted(OUT_DIR.glob("*/cruces.csv")):
        label = csv.parent.name
        if not _LABEL_RE.match(label):
            continue
        tipo = "aduanas" if label.startswith("aduanas_") else "casetas"
        base = label.removeprefix("aduanas_")
        modo = "plaza" if base.startswith("plaza_") else "cliente" if base.startswith("cliente_") else "asset"
        with csv.open(encoding="utf-8") as fh:
            n = max(sum(1 for _ in fh) - 1, 0)
        rows.append({"label": label, "tipo": tipo, "modo": modo, "n_cruces": n,
                     "actualizado": time.strftime("%Y-%m-%d %H:%M", time.localtime(csv.stat().st_mtime))})
    return rows


def get_result(label: str) -> dict:
    folder = _folder(label)
    ev = pd.read_csv(folder / "cruces.csv")

    def opt(name: str) -> pd.DataFrame | None:
        path = folder / name
        return pd.read_csv(path) if path.exists() and path.stat().st_size > 1 else None

    meta_path = folder / "meta.json"
    meta = json.loads(meta_path.read_text(encoding="utf-8")) if meta_path.exists() else {}
    delays = opt("caso3_demoras.csv")
    if delays is None:
        delays = write_delays(folder)
    alerts = delays[delays["severidad"].isin(["elevada", "extrema", "estancia"])]
    recurrence = opt("caso3_recurrencia.csv")
    if recurrence is not None and "recurrente" in recurrence:
        recurrence = recurrence[recurrence["recurrente"]]

    priced = ev["importe_estimado"].notna() if "importe_estimado" in ev else pd.Series(False, index=ev.index)
    summary = {
        "n_cruces": len(ev),
        "n_plazas": int(ev["plaza_id"].nunique()),
        "n_assets": int(ev["assetId"].nunique()),
        "desde": ev["t_cross"].min(),
        "hasta": ev["t_cross"].max(),
        "registro": ev["estado_registro"].value_counts().to_dict(),
        "lentos": int(ev["cruce_lento"].sum()),
        "dudosos": int(ev["cruce_dudoso"].sum()),
        "estancias_largas": int(ev["estancia_larga"].sum()),
        "importe_estimado": float(ev.loc[priced, "importe_estimado"].sum()),
        "cruces_con_tarifa": int(priced.sum()),
        "tramos_ya_cobrados": int(ev["estado_importe"].astype(str).str.startswith("tramo ya cobrado").sum()),
        "demoras": delays["severidad"].value_counts().to_dict(),
    }
    table = ev[[c for c in CROSSING_COLUMNS if c in ev]].sort_values("t_cross")
    return {
        "label": label,
        "tipo": "aduanas" if label.startswith("aduanas_") else "casetas",
        "summary": summary,
        "cruces": _records(table.head(MAX_TABLE_ROWS)),
        "cruces_truncados": len(table) > MAX_TABLE_ROWS,
        "resumen_plaza_sentido": _records(opt("resumen_plaza_sentido.csv")),
        "comparacion_assets": _records(opt("comparacion_assets.csv")),
        "viajes": _records(opt("viajes_casetas.csv")),
        "demoras": _records(alerts.sort_values("exceso_s", ascending=False)),
        "recurrencia": _records(recurrence),
        "has_map": (folder / "mapa_cruces.html").exists(),
        "viajes_fuente": meta.get("viajes_fuente"),
    }


def get_map_html(label: str) -> str:
    path = _folder(label) / "mapa_cruces.html"
    if not path.exists():
        raise FileNotFoundError(f"No hay mapa para {label}")
    return path.read_text(encoding="utf-8")


# ── Cálculo en segundo plano ──────────────────────────────────────────────────

def get_status(label: str) -> dict:
    with _jobs_lock:
        return dict(_jobs.get(label, {"label": label, "status": "idle", "done": True}))


def _set(label: str, **fields) -> None:
    with _jobs_lock:
        _jobs.setdefault(label, {"label": label}).update(fields, updated_at=time.time())


def start_job(tipo: str, client_id: int | None, asset_ids: list[int] | None,
              plaza_id: int | None, max_assets: int | None) -> dict:
    if tipo not in TIPOS:
        raise ValueError(f"tipo debe ser uno de {TIPOS}")
    if plaza_id is None and (client_id is None or not asset_ids):
        raise ValueError("Indica plaza_id, o client_id junto con asset_ids")
    label = result_label(tipo, client_id, asset_ids, plaza_id)
    with _jobs_lock:
        if _jobs.get(label, {}).get("status") == "running":
            return dict(_jobs[label])
        _jobs[label] = {"label": label, "status": "running", "done": False, "message": "Iniciando…",
                        "started_at": time.time(), "updated_at": time.time()}
    args = dict(tipo=tipo, client_id=client_id, asset_ids=asset_ids, plaza_id=plaza_id, max_assets=max_assets)
    threading.Thread(target=_run_job, args=(label, args), daemon=True).start()
    return get_status(label)


def _run_job(label: str, args: dict) -> None:
    try:
        con = duckdb.connect(str(get_default_duckdb_path()), read_only=True)
        try:
            _set(label, message="Cargando carreteras…")
            road_tree = _get_road_tree(con)
            trips = None if args["plaza_id"] is not None else find_trips(args["client_id"], args["asset_ids"])
            result = run_crossings(con, trips=trips, road_tree=road_tree,
                                   log=lambda msg: _set(label, message=msg.strip()), **args)
        finally:
            con.close()
        if result is None:
            _set(label, status="empty", done=True, message="Sin cruces detectados")
            return
        _set(label, message="Guardando resultados y demoras del caso 3…")
        write_delays(write_outputs(result))
        _set(label, status="done", done=True, message=f"{len(result['cruces'])} cruces")
    except Exception as exc:  # noqa: BLE001 — el error se muestra en la app
        _log.exception("Error calculando cruces %s", label)
        _set(label, status="error", done=True, message=str(exc))
