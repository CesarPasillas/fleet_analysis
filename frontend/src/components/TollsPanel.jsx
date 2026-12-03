import { useEffect, useMemo, useState } from 'react'

// Casetas de peaje (caso 6) y aduanas (caso 3). El cálculo corre en el backend en segundo
// plano y deja sus resultados en data/casetas/<etiqueta>/, igual que
// backend/scripts/detect_toll_crossings.py; aquí se lanzan, se listan y se consultan.

const POLL_MS = 2000
const MAX_ROWS = 500

function fmtMin(seconds) {
  if (seconds == null) return '—'
  const s = Math.round(seconds)
  return `${Math.floor(s / 60)}:${String(s % 60).padStart(2, '0')}`
}

function fmtMoney(v) {
  if (v == null) return '—'
  return v.toLocaleString('es-MX', { style: 'currency', currency: 'MXN', maximumFractionDigits: 0 })
}

function plazaName(row) {
  return row.name || `Plaza ${row.plaza_id} s/n${row.road_name ? ` (${row.road_name})` : ''}`
}

function Stat({ label, value, hint }) {
  return (
    <div style={{ border: '1px solid #e5e7eb', borderRadius: 8, padding: '8px 12px', minWidth: 130 }}>
      <div style={{ fontSize: 11, color: '#6b7280' }}>{label}</div>
      <div style={{ fontSize: 20, fontWeight: 600 }}>{value}</div>
      {hint && <div style={{ fontSize: 11, color: '#9ca3af' }}>{hint}</div>}
    </div>
  )
}

function Badge({ color, children }) {
  return (
    <span style={{ background: color, color: '#fff', borderRadius: 4, padding: '1px 6px', fontSize: 11, marginRight: 4 }}>
      {children}
    </span>
  )
}

export default function TollsPanel({ apiBase }) {
  const [tipo, setTipo] = useState('casetas')
  const [mode, setMode] = useState('asset')
  const [clientId, setClientId] = useState('64')
  const [assetIds, setAssetIds] = useState('2728')
  const [plazaId, setPlazaId] = useState('')
  const [maxAssets, setMaxAssets] = useState('100')
  const [catalog, setCatalog] = useState([])
  const [results, setResults] = useState([])
  const [label, setLabel] = useState('')
  const [job, setJob] = useState(null)
  const [data, setData] = useState(null)
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState('')
  const [view, setView] = useState('cruces')
  const [filter, setFilter] = useState('todos')
  const [assetFilter, setAssetFilter] = useState('')

  const loadResults = async () => {
    try {
      const res = await fetch(`${apiBase}/tolls/results`)
      if (res.ok) setResults((await res.json()).results)
    } catch (_) {}
  }

  const loadResult = async (lbl) => {
    if (!lbl) return
    setLoading(true)
    setError('')
    try {
      const res = await fetch(`${apiBase}/tolls/crossings?label=${encodeURIComponent(lbl)}`)
      const d = await res.json()
      if (!res.ok) throw new Error(d.detail || 'Error al cargar los cruces')
      setData(d)
      setLabel(lbl)
      setView('cruces')
      setFilter('todos')
      setAssetFilter('')
    } catch (e) { setError(e.message) }
    finally { setLoading(false) }
  }

  useEffect(() => { loadResults() }, [])

  useEffect(() => {
    setCatalog([])
    fetch(`${apiBase}/tolls/catalog?tipo=${tipo}`)
      .then((r) => r.json())
      .then((d) => setCatalog(d.plazas || []))
      .catch(() => {})
  }, [tipo])

  // sondeo del cálculo en curso
  useEffect(() => {
    if (job?.status !== 'running') return undefined
    const id = setInterval(async () => {
      try {
        const res = await fetch(`${apiBase}/tolls/crossings/status?label=${job.label}`)
        const s = await res.json()
        setJob(s)
        if (s.done) {
          loadResults()
          if (s.status === 'done') loadResult(s.label)
        }
      } catch (_) {}
    }, POLL_MS)
    return () => clearInterval(id)
  }, [job?.status, job?.label])

  const startJob = async () => {
    setError('')
    const q = new URLSearchParams({ tipo })
    if (mode === 'plaza') {
      if (!plazaId) { setError('Elige una plaza'); return }
      q.set('plaza_id', plazaId)
      if (maxAssets) q.set('max_assets', maxAssets)
    } else {
      q.set('client_id', clientId)
      q.set('asset_ids', assetIds.replace(/\s+/g, ''))
    }
    try {
      const res = await fetch(`${apiBase}/tolls/crossings/compute?${q}`, { method: 'POST' })
      const d = await res.json()
      if (!res.ok) throw new Error(d.detail || 'No se pudo iniciar el cálculo')
      setJob(d)
    } catch (e) { setError(e.message) }
  }

  const openMap = () => {
    window.open(`${apiBase}/tolls/crossings/map?label=${encodeURIComponent(label)}`, '_blank', 'width=1400,height=900')
  }

  const crossings = useMemo(() => {
    if (!data) return []
    return data.cruces.filter((c) => {
      if (assetFilter && String(c.assetId) !== assetFilter) return false
      if (filter === 'lentos') return c.cruce_lento
      if (filter === 'dudosos') return c.cruce_dudoso
      if (filter === 'estancias') return c.estancia_larga
      if (filter === 'sin_tarifa') return c.estado_importe === 'indeterminado'
      if (filter === 'ya_cobrado') return String(c.estado_importe || '').startsWith('tramo ya cobrado')
      if (filter === 'incompletos') return c.estado_registro !== 'completo'
      return true
    })
  }, [data, filter, assetFilter])

  const assetsInResult = useMemo(
    () => (data ? [...new Set(data.cruces.map((c) => c.assetId))].sort((a, b) => a - b) : []),
    [data],
  )
  const isCasetas = data?.tipo === 'casetas'
  const s = data?.summary
  const views = data ? [
    ['cruces', `Cruces (${data.cruces.length})`],
    ...(data.viajes.length ? [['viajes', `Viajes (${data.viajes.length})`]] : []),
    ['plazas', `Por plaza y sentido (${data.resumen_plaza_sentido.length})`],
    ...(data.comparacion_assets.length ? [['vehiculos', `Vehículos (${data.comparacion_assets.length})`]] : []),
    ['demoras', `Demoras caso 3 (${data.demoras.length})`],
  ] : []

  return (
    <section className="card">
      <h2>Casetas de peaje y aduanas</h2>
      <p className="subtitle">
        Caso 6: cruces por casetas (geocerca de 2 km del catálogo OSM), tiempos, sentido, salida, destino posible y
        costo estimado ({'C5'}, tractocamión de 5 ejes). Caso 3: demoras anómalas en casetas y aduanas contra los demás
        cruces de la misma plaza y sentido.
      </p>

      <div className="toolbar">
        <label className="inline-label">
          Catálogo
          <select value={tipo} onChange={(e) => setTipo(e.target.value)}>
            <option value="casetas">Casetas de peaje</option>
            <option value="aduanas">Aduanas y puestos fronterizos</option>
          </select>
        </label>
        <label className="inline-label">
          Calcular por
          <select value={mode} onChange={(e) => setMode(e.target.value)}>
            <option value="asset">Asset(s) de un cliente</option>
            <option value="plaza">Plaza (todos los vehículos)</option>
          </select>
        </label>
        {mode === 'asset' ? (
          <>
            <label className="inline-label">
              clientId
              <input value={clientId} onChange={(e) => setClientId(e.target.value)} style={{ width: 90 }} />
            </label>
            <label className="inline-label">
              assetId(s), separados por comas
              <input value={assetIds} onChange={(e) => setAssetIds(e.target.value)} style={{ width: 260 }} />
            </label>
          </>
        ) : (
          <>
            <label className="inline-label">
              Plaza ({catalog.length}, ordenadas por vehículos que pasan)
              <select value={plazaId} onChange={(e) => setPlazaId(e.target.value)} style={{ maxWidth: 420 }}>
                <option value="">— elige —</option>
                {catalog.map((p) => (
                  <option key={p.plaza_id} value={p.plaza_id}>
                    {p.plaza_id} · {plazaName(p)} · {p.n_assets?.toLocaleString('es-MX')} assets
                    {tipo === 'casetas' && !p.con_tarifa ? ' · sin tarifa' : ''}
                  </option>
                ))}
              </select>
            </label>
            <label className="inline-label">
              Máx. assets
              <input value={maxAssets} onChange={(e) => setMaxAssets(e.target.value)} style={{ width: 80 }} />
            </label>
          </>
        )}
        <button onClick={startJob} disabled={job?.status === 'running'}>
          {job?.status === 'running' ? 'Calculando…' : 'Calcular'}
        </button>
      </div>

      {job && (
        <p style={{ fontSize: 13, color: job.status === 'error' ? '#dc2626' : '#6b7280' }}>
          {job.label}: {job.message}
          {job.status === 'running' && ' — una plaza con muchos vehículos puede tardar varios minutos.'}
        </p>
      )}
      {error && <p className="error">{error}</p>}

      <div className="toolbar">
        <label className="inline-label">
          Resultados calculados
          <select value={label} onChange={(e) => loadResult(e.target.value)} style={{ minWidth: 360 }}>
            <option value="">— elige —</option>
            {results.map((r) => (
              <option key={r.label} value={r.label}>
                {r.label} · {r.n_cruces.toLocaleString('es-MX')} cruces · {r.actualizado}
              </option>
            ))}
          </select>
        </label>
        {data?.has_map && <button onClick={openMap}>Ver mapa ↗</button>}
        {loading && <span style={{ fontSize: 13, color: '#6b7280' }}>Cargando…</span>}
      </div>
      {data && !data.label.startsWith('plaza_') && !data.label.includes('_plaza_') && (
        <p style={{ fontSize: 12, color: '#6b7280', marginTop: -4 }}>
          {data.viajes.length
            ? `Viajes tomados de: ${(data.viajes_fuente || []).join(', ') || 'una corrida anterior a este registro'}.`
            : 'Sin viajes base → base para estos assets: calcúlalos en la pestaña Viajes y vuelve a calcular los cruces para tener el costo por viaje.'}
        </p>
      )}

      {data && (
        <>
          <div style={{ display: 'flex', gap: 10, flexWrap: 'wrap', margin: '8px 0 12px' }}>
            <Stat label="Cruces" value={s.n_cruces.toLocaleString('es-MX')} hint={`${s.desde?.slice(0, 10)} a ${s.hasta?.slice(0, 10)}`} />
            <Stat label={isCasetas ? 'Plazas' : 'Aduanas'} value={s.n_plazas} hint={`${s.n_assets} vehículos`} />
            <Stat label="Registro completo" value={`${Math.round((100 * (s.registro.completo || 0)) / s.n_cruces)}%`}
              hint={Object.entries(s.registro).map(([k, v]) => `${k} ${v}`).join(' · ')} />
            <Stat label="Lentos / dudosos" value={`${s.lentos} / ${s.dudosos}`} hint={`${s.estancias_largas} estancias > 1 h`} />
            {isCasetas && (
              <Stat label="Costo estimado" value={fmtMoney(s.importe_estimado)}
                hint={`${s.cruces_con_tarifa} con tarifa · ${s.tramos_ya_cobrados} tramos ya cobrados`} />
            )}
            <Stat label="Demoras caso 3" value={(s.demoras.elevada || 0) + (s.demoras.extrema || 0)}
              hint={`${s.demoras.extrema || 0} extremas · ${s.demoras.estancia || 0} estancias`} />
          </div>

          <div className="toolbar" style={{ borderBottom: '2px solid #e5e7eb', paddingBottom: 6 }}>
            {views.map(([key, text]) => (
              <button key={key} className={`menu-tab ${view === key ? 'active' : ''}`} onClick={() => setView(key)}>
                {text}
              </button>
            ))}
          </div>

          {view === 'cruces' && (
            <>
              <div className="toolbar">
                <label className="inline-label">
                  Mostrar
                  <select value={filter} onChange={(e) => setFilter(e.target.value)}>
                    <option value="todos">Todos</option>
                    <option value="lentos">Lentos</option>
                    <option value="dudosos">Dudosos (trayectoria a &gt; 100 m)</option>
                    <option value="estancias">Estancias &gt; 1 h</option>
                    <option value="incompletos">Registro estimado o incompleto</option>
                    {isCasetas && <option value="sin_tarifa">Sin tarifa</option>}
                    {isCasetas && <option value="ya_cobrado">Tramo ya cobrado</option>}
                  </select>
                </label>
                {assetsInResult.length > 1 && (
                  <label className="inline-label">
                    Asset
                    <select value={assetFilter} onChange={(e) => setAssetFilter(e.target.value)}>
                      <option value="">Todos ({assetsInResult.length})</option>
                      {assetsInResult.map((a) => <option key={a} value={a}>{a}</option>)}
                    </select>
                  </label>
                )}
                <span style={{ fontSize: 12, color: '#6b7280' }}>
                  {crossings.length.toLocaleString('es-MX')} cruces
                  {crossings.length > MAX_ROWS && ` (se muestran ${MAX_ROWS}; el mapa y cruces.csv tienen todos)`}
                  {data.cruces_truncados && ' · resultado recortado por el servidor'}
                </span>
              </div>
              <div className="table-wrap">
                <table style={{ fontSize: 12 }}>
                  <thead>
                    <tr>
                      <th>Hora del cruce</th><th>Asset</th>{data.viajes.length > 0 && <th>Viaje</th>}
                      <th>{isCasetas ? 'Plaza' : 'Aduana'}</th><th>Sentido</th>
                      <th title="Salida de la geocerca − entrada (min:s)">Entorno</th>
                      <th title="Mediana de los demás cruces de la plaza y sentido">Ref.</th>
                      <th title="Cruce − entrada">Aprox.+espera</th><th>Detenido</th>
                      <th>Salida por</th><th>Destino posible</th>
                      {isCasetas && <th>Importe</th>}<th>Marcas</th>
                    </tr>
                  </thead>
                  <tbody>
                    {crossings.slice(0, MAX_ROWS).map((c, i) => (
                      <tr key={`${c.assetId}-${c.t_cross}-${i}`}>
                        <td>{c.t_cross}</td>
                        <td>{c.assetId}</td>
                        {data.viajes.length > 0 && <td>{c.viaje_n ?? '—'}</td>}
                        <td title={c.plazas_alternas ? `Plazas del mismo paso: ${c.plazas_alternas}` : ''}>{plazaName(c)}</td>
                        <td>{c.sentido}</td>
                        <td>{fmtMin(c.entorno_s)}</td>
                        <td>{fmtMin(c.entorno_ref_mediana)}</td>
                        <td>{fmtMin(c.aproximacion_espera_s)}</td>
                        <td>{c.detencion_s ? fmtMin(c.detencion_s) : '—'}</td>
                        <td title={`certeza ${c.certeza_salida}`}>{c.exit_road || '—'}</td>
                        <td title={`certeza ${c.certeza_destino}`}>{c.destinos_posibles || '—'}</td>
                        {isCasetas && (
                          <td title={[c.tarifa_tramo, c.tarifa_fuente, c.estado_importe].filter(Boolean).join(' · ')}>
                            {c.estado_importe === 'indeterminado' ? 'sin tarifa' : fmtMoney(c.importe_estimado)}
                            {String(c.estado_importe || '').startsWith('tramo ya cobrado') && ' (ya cobrado)'}
                          </td>
                        )}
                        <td>
                          {c.estado_registro !== 'completo' && <Badge color="#6b7280">{c.estado_registro}</Badge>}
                          {c.cruce_lento && <Badge color="#d97706">lento</Badge>}
                          {c.cruce_dudoso && <Badge color="#7c3aed">dudoso</Badge>}
                          {c.estancia_larga && <Badge color="#dc2626">estancia</Badge>}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </>
          )}

          {view === 'viajes' && (
            <div className="table-wrap">
              <table style={{ fontSize: 12 }}>
                <thead>
                  <tr>
                    <th>Asset</th><th>Viaje</th><th>Inicio</th><th>Origen → destino</th><th>km</th>
                    <th>Casetas cruzadas</th><th>Min. en entornos</th><th>Min. detenido</th>
                    <th>Importe estimado</th><th>Sin tarifa</th>
                  </tr>
                </thead>
                <tbody>
                  {data.viajes.map((v) => (
                    <tr key={`${v.assetId}-${v.viaje_n}`}>
                      <td>{v.assetId}</td><td>{v.viaje_n}</td><td>{v.inicio}</td>
                      <td style={{ whiteSpace: 'normal' }}>{v.origen} → {v.destino}</td><td>{v.km}</td>
                      <td style={{ whiteSpace: 'normal', minWidth: 380 }}>{v.n_cruces ? v.casetas : 'sin casetas'}</td>
                      <td>{v.min_en_entornos}</td><td>{v.min_detenido_en_casetas}</td>
                      <td>{fmtMoney(v.importe_estimado)}</td><td>{v.cruces_sin_tarifa}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}

          {view === 'plazas' && (
            <div className="table-wrap">
              <table style={{ fontSize: 12 }}>
                <thead>
                  <tr>
                    <th>{isCasetas ? 'Plaza' : 'Aduana'}</th><th>Sentido</th><th>Cruces</th><th>Precisos</th>
                    <th>Vehículos</th><th>Entorno mediana</th><th>p25 – p75</th><th>Detenido mediana</th>
                    <th>Lentos</th><th>Dudosos</th><th>Salida principal</th>
                  </tr>
                </thead>
                <tbody>
                  {data.resumen_plaza_sentido.map((r) => (
                    <tr key={`${r.plaza_id}-${r.sentido}`}>
                      <td>{plazaName(r)}</td><td>{r.sentido}</td><td>{r.n_cruces}</td><td>{r.n_cruces_precisos}</td>
                      <td>{r.n_assets}</td><td>{fmtMin(r.entorno_s_mediana)}</td>
                      <td>{fmtMin(r.entorno_s_p25)} – {fmtMin(r.entorno_s_p75)}</td>
                      <td>{fmtMin(r.detencion_s_mediana)}</td><td>{r.n_lentos}</td><td>{r.n_dudosos}</td>
                      <td>{r.salida_principal || '—'}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}

          {view === 'vehiculos' && (
            <div className="table-wrap">
              <table style={{ fontSize: 12 }}>
                <thead>
                  <tr>
                    <th>Asset</th><th>Cruces</th><th>Plazas</th><th>Comparables</th>
                    <th title="Mediana de (entorno del vehículo / mediana de la flota)">Tiempo vs flota</th>
                    <th>Lentos</th><th>% lentos</th><th>Min. detenido</th><th>Estancias</th><th>Dudosos</th>
                    {isCasetas && <th>Importe estimado</th>}{isCasetas && <th>Sin tarifa</th>}
                  </tr>
                </thead>
                <tbody>
                  {data.comparacion_assets.map((a) => (
                    <tr key={`${a.clientId}-${a.assetId}`}>
                      <td>{a.assetId}</td><td>{a.n_cruces}</td><td>{a.n_plazas}</td><td>{a.n_cruces_comparables}</td>
                      <td>{a.entorno_vs_flota_mediana != null ? `${a.entorno_vs_flota_mediana}×` : '—'}</td>
                      <td>{a.cruces_lentos}</td><td>{a.pct_lentos ?? '—'}</td><td>{a.min_detenido_en_casetas}</td>
                      <td>{a.estancias_largas}</td><td>{a.cruces_dudosos}</td>
                      {isCasetas && <td>{fmtMoney(a.importe_estimado)}</td>}
                      {isCasetas && <td>{a.cruces_sin_tarifa}</td>}
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}

          {view === 'demoras' && (
            <>
              <p style={{ fontSize: 12, color: '#6b7280' }}>
                Cada cruce se compara con los demás cruces de la misma plaza, sentido y franja horaria (o plaza y sentido
                si hay pocos): elevada &gt; P95 y extrema &gt; P99 con historial suficiente; con poco historial,
                p75 + 1.5·IQR y p75 + 3·IQR. Debe superar la mediana por al menos 2 min.
                {data.recurrencia.length > 0 && ` ${data.recurrencia.length} combinaciones plaza-sentido-franja tienen demoras recurrentes.`}
              </p>
              {data.demoras.length === 0 ? (
                <p style={{ fontSize: 13 }}>
                  Sin demoras. {s.demoras.normal ? '' : 'Con pocos cruces por plaza no hay referencia suficiente: calcula por plaza o con varios vehículos.'}
                </p>
              ) : (
                <div className="table-wrap">
                  <table style={{ fontSize: 12 }}>
                    <thead>
                      <tr>
                        <th>Hora del cruce</th><th>Asset</th><th>{isCasetas ? 'Plaza' : 'Aduana'}</th><th>Sentido</th>
                        <th>Franja</th><th>Severidad</th><th>Entorno</th><th>Mediana</th><th>Exceso</th>
                        <th>Motivo</th><th>Referencia</th>
                      </tr>
                    </thead>
                    <tbody>
                      {data.demoras.slice(0, MAX_ROWS).map((d, i) => (
                        <tr key={`${d.assetId}-${d.t_cross}-${i}`}>
                          <td>{d.t_cross}</td><td>{d.assetId}</td><td>{plazaName(d)}</td><td>{d.sentido}</td>
                          <td>{d.franja}</td>
                          <td>
                            <Badge color={d.severidad === 'extrema' ? '#dc2626' : d.severidad === 'elevada' ? '#d97706' : '#6b7280'}>
                              {d.severidad}
                            </Badge>
                          </td>
                          <td>{fmtMin(d.entorno_s)}</td><td>{fmtMin(d.mediana_s)}</td><td>{fmtMin(d.exceso_s)}</td>
                          <td>{d.motivo}{d.lugar_detencion ? ` (${d.lugar_detencion})` : ''}</td>
                          <td>{d.referencia} · n={d.n_ref} · {d.metodo_umbral}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}
            </>
          )}
        </>
      )}
    </section>
  )
}
