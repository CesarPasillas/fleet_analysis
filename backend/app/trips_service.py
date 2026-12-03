"""
Rutas inicio/fin, viajes base→base y escalas (app.route_trips) para la API.

El cálculo tarda ~30 s por asset, así que corre en un hilo y deja sus resultados en
data/viajes/<etiqueta>/. La validación con eventos de entrega (app.delivery_validation)
de una corrida se guarda en data/entregas/<data|docs>_<carpeta>/, para no tocar los
archivos versionados de docs/. También se listan las corridas versionadas en docs/*/ (las
del script backend/scripts/detect_route_turnarounds.py). Una corrida se identifica
como "data/<carpeta>" o "docs/<carpeta>". La pestaña de casetas toma sus viajes de
estas mismas carpetas (app.toll_crossings.find_trips).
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
from app.delivery_validation import run_validation, write_outputs as write_validation
from app.route_trips import ROOT, run_trips, select_pairs, write_outputs

_log = logging.getLogger(__name__)

OUT_DIR = ROOT / "data" / "viajes"
DELIVERIES_DIR = ROOT / "data" / "entregas"
MAX_EVENT_ROWS = 2000        # eventos clasificados devueltos al navegador
ROOTS = {"data": OUT_DIR, "docs": ROOT / "docs"}
_LABEL_RE = re.compile(r"^(data|docs)/([a-z0-9_]+)$")
_MAP_FILE_RE = re.compile(r"^(mapa_rutas\.html|mapa_datos/a_\d+\.js)$")
MAX_WORKERS = 4              # cada proceso usa ~1.5 GB

_jobs: dict[str, dict] = {}
_jobs_lock = threading.Lock()


def _records(df: pd.DataFrame | None) -> list[dict]:
    if df is None or df.empty:
        return []
    return df.replace({np.nan: None}).to_dict(orient="records")


def _folder(label: str) -> Path:
    m = _LABEL_RE.match(label)
    if not m:
        raise ValueError("Etiqueta inválida")
    folder = ROOTS[m.group(1)] / m.group(2)
    if not (folder / "viajes.csv").exists():
        raise FileNotFoundError(f"No hay viajes en {label}")
    return folder


def result_label(client_id: int, asset_ids: list[int] | None) -> str:
    if not asset_ids:
        return f"data/cliente_{client_id}_todos"
    if len(asset_ids) == 1:
        return f"data/asset_{client_id}_{asset_ids[0]}"
    return f"data/cliente_{client_id}_{len(asset_ids)}_assets"


# ── Resultados existentes ─────────────────────────────────────────────────────

def list_results() -> list[dict]:
    rows = []
    for root_name, root in ROOTS.items():
        for csv in sorted(root.glob("*/viajes.csv")):
            label = f"{root_name}/{csv.parent.name}"
            if not _LABEL_RE.match(label):
                continue
            head = pd.read_csv(csv, usecols=["assetId", "clientId"])
            rows.append({
                "label": label, "origen": "app" if root_name == "data" else "docs (versionado)",
                "n_viajes": len(head), "n_assets": int(head["assetId"].nunique()),
                "clientes": sorted(int(c) for c in head["clientId"].unique()),
                "actualizado": time.strftime("%Y-%m-%d %H:%M", time.localtime(csv.stat().st_mtime)),
            })
    return rows


def get_result(label: str) -> dict:
    folder = _folder(label)

    def opt(name: str) -> pd.DataFrame:
        path = folder / name
        return pd.read_csv(path) if path.exists() and path.stat().st_size > 1 else pd.DataFrame()

    routes, trips, escalas, bases = opt("rutas_inicio_fin.csv"), opt("viajes.csv"), opt("escalas.csv"), opt("bases.csv")
    per_asset = []
    if len(routes):
        g = routes.groupby("assetId")
        per_asset = pd.DataFrame({
            "rutas": g.size(),
            "ida": g["tipo"].apply(lambda t: int((t == "ida").sum())),
            "regreso": g["tipo"].apply(lambda t: int((t == "regreso").sum())),
            "trayecto": g["tipo"].apply(lambda t: int((t == "trayecto").sum())),
            "local": g["tipo"].apply(lambda t: int((t == "local").sum())),
            "km_total": g["distancia_km"].sum().round(1),
            "horas_mov": g["duracion_h"].sum().round(1),
        })
        if len(trips):
            tg = trips.groupby("assetId")
            per_asset["viajes"] = tg.size()
            per_asset["km_viajes"] = tg["km"].sum().round(1)
            per_asset["regresa_a_base_pct"] = (100 * tg["regresa_a_base"].mean()).round(0)
        per_asset = _records(per_asset.fillna({"viajes": 0}).reset_index())
    if len(escalas):
        escalas = escalas.drop(columns=[c for c in escalas.columns if c.startswith("gmaps_") and c != "gmaps_parada_principal"])
    summary = {
        "n_assets": int(routes["assetId"].nunique()) if len(routes) else 0,
        "n_rutas": len(routes),
        "n_viajes": len(trips),
        "n_escalas": len(escalas),
        "km_viajes": float(trips["km"].sum()) if len(trips) else 0.0,
        "desde": routes["inicio"].min() if len(routes) else None,
        "hasta": routes["fin"].max() if len(routes) else None,
        "regresan_a_base": int(trips["regresa_a_base"].sum()) if len(trips) else 0,
        "tipos_escala": escalas["tipo_escala"].value_counts().to_dict() if len(escalas) else {},
        "con_poi": bool(len(escalas) and escalas["poi"].notna().any()),
    }
    return {
        "label": label,
        "summary": summary,
        "por_asset": per_asset,
        "viajes": _records(trips),
        "escalas": _records(escalas),
        "bases": _records(bases),
        "has_map": (folder / "mapa_rutas.html").exists(),
    }


def get_map_file(label: str, path: str) -> tuple[str, str]:
    """mapa_rutas.html y sus mapa_datos/a_<asset>.js (el mapa los carga con rutas relativas)."""
    if not _MAP_FILE_RE.match(path):
        raise ValueError("Archivo inválido")
    file = _folder(label) / path
    if not file.exists():
        raise FileNotFoundError(f"No existe {path} en {label}")
    media = "text/html" if path.endswith(".html") else "application/javascript"
    return file.read_text(encoding="utf-8"), media


# ── Validación con eventos de entrega ─────────────────────────────────────────

def _deliveries_dir(label: str) -> Path:
    _folder(label)
    return DELIVERIES_DIR / label.replace("/", "_")


def get_deliveries(label: str) -> dict:
    """Validación calculada en la app o, si no hay, la que venga en la carpeta de la corrida
    (p. ej. docs/validacion_entregas, con su texto revisado a mano)."""
    for folder, source in ((_deliveries_dir(label), "app"), (_folder(label), "corrida")):
        if (folder / "eventos_entrega_clasificados.csv").exists():
            break
    else:
        return {"available": False}

    def opt(name: str) -> pd.DataFrame | None:
        path = folder / name
        return pd.read_csv(path) if path.exists() and path.stat().st_size > 1 else None

    ev = pd.read_csv(folder / "eventos_entrega_clasificados.csv")
    summary_path = folder / "entregas_resumen.json"
    md_path = folder / "validacion_entregas.md"
    estados = ev.groupby(["evento", "estado"]).size().rename("n").reset_index()
    own_md = _folder(label) / "validacion_entregas.md"
    return {
        "available": True,
        "fuente": source,
        "actualizado": time.strftime("%Y-%m-%d %H:%M", time.localtime(
            (folder / "eventos_entrega_clasificados.csv").stat().st_mtime)),
        "summary": json.loads(summary_path.read_text(encoding="utf-8")) if summary_path.exists() else None,
        "texto": md_path.read_text(encoding="utf-8") if md_path.exists() else None,
        # el informe de la corrida puede traer conclusiones escritas a mano
        "texto_corrida": own_md.read_text(encoding="utf-8") if source == "app" and own_md.exists() else None,
        "por_evento": _records(opt("entregas_por_evento.csv")),
        "por_asset": _records(opt("entregas_por_asset.csv")),
        "por_tipo_escala": _records(opt("entregas_por_tipo_escala.csv")),
        "estados": _records(estados),
        "n_eventos": len(ev),
        "eventos": _records(ev.head(MAX_EVENT_ROWS)),
    }


def start_deliveries_job(label: str) -> dict:
    out = _deliveries_dir(label)
    key = f"entregas:{label}"
    with _jobs_lock:
        if _jobs.get(key, {}).get("status") == "running":
            return dict(_jobs[key])
        _jobs[key] = {"label": key, "status": "running", "done": False, "message": "Iniciando…",
                      "started_at": time.time(), "updated_at": time.time()}
    threading.Thread(target=_run_deliveries_job, args=(key, label, out), daemon=True).start()
    return get_status(key)


def _run_deliveries_job(key: str, label: str, out: Path) -> None:
    try:
        with duckdb.connect(str(get_default_duckdb_path()), read_only=True) as con:
            result = run_validation(con, _folder(label), log=lambda msg: _set(key, message=msg.strip()))
        write_validation(result, out)
        _set(key, status="done", done=True, message=f"{result['summary']['n_eventos']:,} eventos clasificados")
    except Exception as exc:  # noqa: BLE001 — el error se muestra en la app
        _log.exception("Error validando entregas %s", label)
        _set(key, status="error", done=True, message=str(exc))


# ── Cálculo en segundo plano ──────────────────────────────────────────────────

def get_status(label: str) -> dict:
    with _jobs_lock:
        return dict(_jobs.get(label, {"label": label, "status": "idle", "done": True}))


def _set(label: str, **fields) -> None:
    with _jobs_lock:
        _jobs.setdefault(label, {"label": label}).update(fields, updated_at=time.time())


def start_job(client_id: int, asset_ids: list[int] | None, workers: int, use_poi: bool) -> dict:
    label = result_label(client_id, asset_ids)
    with _jobs_lock:
        running = [j for k, j in _jobs.items() if j.get("status") == "running" and not k.startswith("entregas:")]
        if running:
            running = running[0]
            if running["label"] != label:
                raise RuntimeError(f"Ya hay un cálculo de viajes en curso ({running['label']})")
            return dict(running)
        _jobs[label] = {"label": label, "status": "running", "done": False, "message": "Iniciando…",
                        "started_at": time.time(), "updated_at": time.time()}
    args = dict(client_id=client_id, asset_ids=asset_ids, workers=max(1, min(workers, MAX_WORKERS)), use_poi=use_poi)
    threading.Thread(target=_run_job, args=(label, args), daemon=True).start()
    return get_status(label)


def _run_job(label: str, args: dict) -> None:
    try:
        db_path = str(get_default_duckdb_path())
        with duckdb.connect(db_path, read_only=True) as con:
            pairs, scope = select_pairs(con, args["client_id"], args["asset_ids"])
        result = run_trips(pairs, scope, db_path, args["workers"], args["use_poi"],
                           log=lambda msg: _set(label, message=msg.strip()))
        if result is None:
            _set(label, status="empty", done=True, message="Sin rutas detectadas")
            return
        _set(label, message="Guardando resultados…")
        write_outputs(result, ROOTS["data"] / label.split("/", 1)[1])
        _set(label, status="done", done=True, message=f"{len(result['trips'])} viajes de {len(pairs)} assets")
    except Exception as exc:  # noqa: BLE001 — el error se muestra en la app
        _log.exception("Error calculando viajes %s", label)
        _set(label, status="error", done=True, message=str(exc))
