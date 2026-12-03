import { useEffect, useMemo, useState } from 'react'

// Rutas inicio/fin (corte en el punto de retorno), viajes base→base y escalas. El cálculo
// corre en el backend en segundo plano y deja sus resultados en data/viajes/<etiqueta>/;
// también se listan las corridas versionadas en docs/. La pestaña de casetas toma sus
// viajes de estas mismas carpetas.

const POLL_MS = 3000
const MAX_ROWS = 500

function Stat({ label, value, hint }) {
  return (
    <div style={{ border: '1px solid #e5e7eb', borderRadius: 8, padding: '8px 12px', minWidth: 130 }}>
      <div style={{ fontSize: 11, color: '#6b7280' }}>{label}</div>
      <div style={{ fontSize: 20, fontWeight: 600 }}>{value}</div>
      {hint && <div style={{ fontSize: 11, color: '#9ca3af' }}>{hint}</div>}
    </div>
  )
}

// Tabla con las columnas que traiga el backend (los cuadros de la validación de entregas
// tienen una columna por estado del camión).
function AutoTable({ rows }) {
  if (!rows?.length) return <p style={{ fontSize: 13 }}>Sin datos.</p>
  const cols = Object.keys(rows[0])
  return (
    <div className="table-wrap" style={{ marginBottom: 12 }}>
      <table style={{ fontSize: 12, minWidth: 0 }}>
        <thead><tr>{cols.map((c) => <th key={c}>{c}</th>)}</tr></thead>
        <tbody>
          {rows.map((r, i) => (
            <tr key={i}>{cols.map((c) => <td key={c}>{r[c] == null ? '—' : String(r[c])}</td>)}</tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}

function GmapsLink({ url }) {
  return url ? <a href={url} target="_blank" rel="noreferrer">mapa ↗</a> : '—'
}

export default function TripsPanel({ apiBase }) {
  const [clientId, setClientId] = useState('64')
  const [assetIds, setAssetIds] = useState('')
  const [workers, setWorkers] = useState('2')
  const [poi, setPoi] = useState(false)
  const [results, setResults] = useState([])
  const [label, setLabel] = useState('')
  const [job, setJob] = useState(null)
  const [data, setData] = useState(null)
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState('')
  const [view, setView] = useState('viajes')
  const [assetFilter, setAssetFilter] = useState('')
  const [deliveries, setDeliveries] = useState(null)
  const [deliveriesJob, setDeliveriesJob] = useState(null)

  const loadResults = async () => {
    try {
      const res = await fetch(`${apiBase}/trips/results`)
      if (res.ok) setResults((await res.json()).results)
    } catch (_) {}
  }

  const loadResult = async (lbl) => {
    if (!lbl) return
    setLoading(true)
    setError('')
    try {
      const res = await fetch(`${apiBase}/trips?label=${encodeURIComponent(lbl)}`)
      const d = await res.json()
      if (!res.ok) throw new Error(d.detail || 'Error al cargar los viajes')
      setData(d)
      setLabel(lbl)
      setView('viajes')
      setAssetFilter('')
    } catch (e) { setError(e.message) }
    finally { setLoading(false) }
  }

  const loadDeliveries = async (lbl) => {
    setDeliveries(null)
    try {
      const res = await fetch(`${apiBase}/trips/deliveries?label=${encodeURIComponent(lbl)}`)
      if (res.ok) setDeliveries(await res.json())
    } catch (_) {}
  }

  useEffect(() => { loadResults() }, [])

  useEffect(() => {
    setDeliveriesJob(null)
    if (label) loadDeliveries(label)
  }, [label])

  useEffect(() => {
    if (deliveriesJob?.status !== 'running') return undefined
    const id = setInterval(async () => {
      try {
        const res = await fetch(`${apiBase}/trips/status?label=${encodeURIComponent(deliveriesJob.label)}`)
        const st = await res.json()
        setDeliveriesJob(st)
        if (st.done && st.status === 'done') loadDeliveries(label)
      } catch (_) {}
    }, POLL_MS)
    return () => clearInterval(id)
  }, [deliveriesJob?.status, deliveriesJob?.label])

  const startDeliveries = async () => {
    setError('')
    try {
      const res = await fetch(`${apiBase}/trips/deliveries/compute?label=${encodeURIComponent(label)}`, { method: 'POST' })
      const d = await res.json()
      if (!res.ok) throw new Error(d.detail || 'No se pudo iniciar la validación')
      setDeliveriesJob(d)
    } catch (e) { setError(e.message) }
  }

  useEffect(() => {
    if (job?.status !== 'running') return undefined
    const id = setInterval(async () => {
      try {
        const res = await fetch(`${apiBase}/trips/status?label=${encodeURIComponent(job.label)}`)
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
    const q = new URLSearchParams({ client_id: clientId, workers, poi: String(poi) })
    const ids = assetIds.replace(/\s+/g, '')
    if (ids) q.set('asset_ids', ids)
    try {
      const res = await fetch(`${apiBase}/trips/compute?${q}`, { method: 'POST' })
      const d = await res.json()
      if (!res.ok) throw new Error(d.detail || 'No se pudo iniciar el cálculo')
      setJob(d)
    } catch (e) { setError(e.message) }
  }

  const openMap = () => {
    window.open(`${apiBase}/trips/files/${label}/mapa_rutas.html`, '_blank', 'width=1400,height=900')
  }

  const byAsset = (rows) => (assetFilter ? rows.filter((r) => String(r.assetId) === assetFilter) : rows)
  const trips = useMemo(() => (data ? byAsset(data.viajes) : []), [data, assetFilter])
  const escalas = useMemo(() => (data ? byAsset(data.escalas) : []), [data, assetFilter])
  const bases = useMemo(() => (data ? byAsset(data.bases) : []), [data, assetFilter])
  const assetsInResult = data ? data.por_asset.map((a) => a.assetId) : []
  const s = data?.summary

  return (
    <section className="card">
      <h2>Rutas inicio/fin y viajes</h2>
      <p className="subtitle">
        Corta las rutas en el punto de retorno (la trayectoria repasa al revés el camino recorrido), agrupa inicios y fines
        en sitios, identifica bases (carga, pernocta, centro de flota) y arma viajes base → base con sus escalas. Los
        sitios y bases se calculan con todos los assets de la corrida, así que un asset calculado solo puede dar viajes
        distintos que calculado junto con su flota. La pestaña Casetas y aduanas usa estos viajes para el costo por viaje.
      </p>

      <div className="toolbar">
        <label className="inline-label">
          clientId
          <input value={clientId} onChange={(e) => setClientId(e.target.value)} style={{ width: 90 }} />
        </label>
        <label className="inline-label">
          assetId(s), separados por comas (vacío = todos los del cliente)
          <input value={assetIds} onChange={(e) => setAssetIds(e.target.value)} style={{ width: 360 }} />
        </label>
        <label className="inline-label">
          Procesos
          <select value={workers} onChange={(e) => setWorkers(e.target.value)}>
            {['1', '2', '3', '4'].map((w) => <option key={w} value={w}>{w}</option>)}
          </select>
        </label>
        <label style={{ flexDirection: 'row', alignItems: 'center', gap: 6, fontSize: 13, height: 38 }}>
          <input type="checkbox" checked={poi} onChange={(e) => setPoi(e.target.checked)}
            style={{ width: 'auto', height: 'auto', margin: 0 }} />
          Consultar POIs de OSM en escalas (lento)
        </label>
        <button onClick={startJob} disabled={job?.status === 'running'}>
          {job?.status === 'running' ? 'Calculando…' : 'Calcular'}
        </button>
      </div>
      <p style={{ fontSize: 11, color: '#9ca3af', marginTop: -4 }}>
        ~30 s por asset con 1 proceso; cada proceso usa ~1.5 GB de memoria. Un cliente completo puede tener cientos de
        assets y tardar horas.
      </p>

      {job && (
        <p style={{ fontSize: 13, color: job.status === 'error' ? '#dc2626' : '#6b7280' }}>
          {job.label}: {job.message}
        </p>
      )}
      {error && <p className="error">{error}</p>}

      <div className="toolbar">
        <label className="inline-label">
          Corridas
          <select value={label} onChange={(e) => loadResult(e.target.value)} style={{ minWidth: 420 }}>
            <option value="">— elige —</option>
            {results.map((r) => (
              <option key={r.label} value={r.label}>
                {r.label} · {r.n_assets} assets · {r.n_viajes} viajes · {r.origen} · {r.actualizado}
              </option>
            ))}
          </select>
        </label>
        {data?.has_map && <button onClick={openMap}>Ver mapa ↗</button>}
        {loading && <span style={{ fontSize: 13, color: '#6b7280' }}>Cargando…</span>}
      </div>

      {data && (
        <>
          <div style={{ display: 'flex', gap: 10, flexWrap: 'wrap', margin: '8px 0 12px' }}>
            <Stat label="Assets" value={s.n_assets} hint={`${s.desde?.slice(0, 10)} a ${s.hasta?.slice(0, 10)}`} />
            <Stat label="Rutas" value={s.n_rutas.toLocaleString('es-MX')} />
            <Stat label="Viajes base → base" value={s.n_viajes.toLocaleString('es-MX')}
              hint={`${s.regresan_a_base} regresan a base`} />
            <Stat label="km en viajes" value={Math.round(s.km_viajes).toLocaleString('es-MX')} />
            <Stat label="Escalas" value={s.n_escalas.toLocaleString('es-MX')}
              hint={s.con_poi ? 'con POIs de OSM' : 'sin POIs de OSM'} />
          </div>

          <div className="toolbar" style={{ borderBottom: '2px solid #e5e7eb', paddingBottom: 6 }}>
            {[['viajes', `Viajes (${trips.length})`], ['escalas', `Escalas (${escalas.length})`],
              ['bases', `Bases (${bases.length})`], ['assets', `Por asset (${data.por_asset.length})`],
              ['entregas', 'Validación con entregas']].map(([key, text]) => (
              <button key={key} className={`menu-tab ${view === key ? 'active' : ''}`} onClick={() => setView(key)}>
                {text}
              </button>
            ))}
            {assetsInResult.length > 1 && !['assets', 'entregas'].includes(view) && (
              <label className="inline-label">
                Asset
                <select value={assetFilter} onChange={(e) => setAssetFilter(e.target.value)}>
                  <option value="">Todos ({assetsInResult.length})</option>
                  {assetsInResult.map((a) => <option key={a} value={a}>{a}</option>)}
                </select>
              </label>
            )}
          </div>

          {view === 'viajes' && (
            <div className="table-wrap">
              <table style={{ fontSize: 12 }}>
                <thead>
                  <tr>
                    <th>Asset</th><th>Viaje</th><th>Inicio</th><th>Fin</th><th>Origen</th><th>Destino</th><th>Fin en</th>
                    <th>km</th><th>Alejamiento máx. km</th><th>Horas total</th><th>Horas manejo</th>
                    <th>Regresa a base</th><th>Escalas</th><th>Destino</th>
                  </tr>
                </thead>
                <tbody>
                  {trips.slice(0, MAX_ROWS).map((v) => (
                    <tr key={`${v.assetId}-${v.viaje_n}`}>
                      <td>{v.assetId}</td><td>{v.viaje_n}</td><td>{v.inicio}</td><td>{v.fin}</td>
                      <td>{v.sitio_origen} ({v.rol_origen})</td><td>{v.sitio_destino}</td>
                      <td>{v.sitio_fin}{v.rol_fin ? ` (${v.rol_fin})` : ''}</td>
                      <td>{v.km}</td><td>{v.max_alejamiento_km}</td><td>{v.horas_total}</td><td>{v.horas_manejo}</td>
                      <td>{v.regresa_a_base ? 'sí' : 'no'}</td>
                      <td style={{ whiteSpace: 'normal', minWidth: 260 }}>{v.escalas || '—'}</td>
                      <td><GmapsLink url={v.gmaps_destino} /></td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}

          {view === 'escalas' && (
            <div className="table-wrap">
              <table style={{ fontSize: 12 }}>
                <thead>
                  <tr>
                    <th>Asset</th><th>Viaje</th><th>Sitio</th><th>Llegada</th><th>Salida</th><th>Horas</th>
                    <th>Tipo</th><th>Rol del sitio</th><th>Motor apagado</th><th>POI</th><th>Paradas internas</th><th>Ubicación</th>
                  </tr>
                </thead>
                <tbody>
                  {escalas.slice(0, MAX_ROWS).map((e, i) => (
                    <tr key={`${e.assetId}-${e.llegada}-${i}`}>
                      <td>{e.assetId}</td><td>{e.viaje_n ?? '—'}</td><td>{e.sitio}</td><td>{e.llegada}</td><td>{e.salida}</td>
                      <td>{e.duracion_h}</td><td>{e.tipo_escala}</td><td>{e.rol_sitio || '—'}</td>
                      <td>{e.motor_apagado_pct != null ? `${e.motor_apagado_pct}%` : '—'}</td>
                      <td>{e.poi || '—'}</td>
                      <td style={{ whiteSpace: 'normal', minWidth: 260 }}>{e.paradas_internas}</td>
                      <td><GmapsLink url={e.gmaps_parada_principal} /></td>
                    </tr>
                  ))}
                </tbody>
              </table>
              {escalas.length > MAX_ROWS && (
                <p style={{ fontSize: 12, color: '#6b7280' }}>Se muestran {MAX_ROWS} de {escalas.length}; filtra por asset.</p>
              )}
            </div>
          )}

          {view === 'bases' && (
            <div className="table-wrap">
              <table style={{ fontSize: 12 }}>
                <thead>
                  <tr>
                    <th>Asset</th><th>Sitio</th><th>Rol</th><th>Visitas</th><th>Fracción</th><th>Estancias</th>
                    <th>Nocturnas</th><th>Horas mediana</th><th>Assets con estancia larga</th><th>Ubicación</th>
                  </tr>
                </thead>
                <tbody>
                  {bases.map((b) => (
                    <tr key={`${b.assetId}-${b.sitio}`}>
                      <td>{b.assetId}</td><td>{b.sitio}</td><td>{b.rol}</td><td>{b.visitas}</td><td>{b.fraccion}</td>
                      <td>{b.estancias}</td><td>{b.nocturnas}</td><td>{b.horas_mediana}</td>
                      <td>{b.assets_con_estancia_larga}</td><td><GmapsLink url={b.gmaps} /></td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}

          {view === 'entregas' && (
            <>
              <p style={{ fontSize: 12, color: '#6b7280' }}>
                ¿Los eventos de entrega del GPS (DELIVERY_STARTED, ORDER_DELIVERED…) ocurren con el camión detenido y dentro
                de las escalas, o caen al azar? Si coinciden con las paradas, sirven como verdad de terreno para validar las
                escalas; si no, no. Se compara contra 3,000 momentos al azar por asset.
              </p>
              <div className="toolbar">
                <button onClick={startDeliveries} disabled={deliveriesJob?.status === 'running'}>
                  {deliveriesJob?.status === 'running' ? 'Validando…'
                    : deliveries?.available && deliveries.fuente === 'app' ? '↺ Recalcular validación' : 'Validar con eventos de entrega'}
                </button>
                {deliveriesJob && (
                  <span style={{ fontSize: 13, color: deliveriesJob.status === 'error' ? '#dc2626' : '#6b7280' }}>
                    {deliveriesJob.message}{deliveriesJob.status === 'running' && ' — unos 10 s por asset'}
                  </span>
                )}
                {deliveries?.available && (
                  <span style={{ fontSize: 12, color: '#9ca3af' }}>
                    {deliveries.fuente === 'app' ? 'Calculada en la app' : 'Validación incluida en la corrida'} · {deliveries.actualizado}
                  </span>
                )}
              </div>
              {deliveries && !deliveries.available && (
                <p style={{ fontSize: 13 }}>Esta corrida todavía no tiene validación con eventos de entrega.</p>
              )}
              {deliveries?.available && (
                <>
                  {deliveries.summary && (
                    <div style={{ display: 'flex', gap: 10, flexWrap: 'wrap', margin: '8px 0 12px' }}>
                      <Stat label="Eventos de entrega" value={deliveries.summary.n_eventos.toLocaleString('es-MX')}
                        hint={`${deliveries.summary.n_entregas.toLocaleString('es-MX')} DELIVERY_STARTED + ORDER_DELIVERED`} />
                      <Stat label="Con el camión detenido" value={deliveries.summary.pct_detenido_eventos != null ? `${deliveries.summary.pct_detenido_eventos}%` : '—'}
                        hint={`al azar: ${deliveries.summary.pct_detenido_azar ?? '—'}%`} />
                      <Stat label="En ruta en movimiento" value={deliveries.summary.pct_en_movimiento_eventos != null ? `${deliveries.summary.pct_en_movimiento_eventos}%` : '—'}
                        hint={`tiempo en ruta: ${deliveries.summary.pct_tiempo_en_ruta}%`} />
                    </div>
                  )}
                  {deliveries.summary?.pct_detenido_eventos != null && deliveries.summary?.pct_detenido_azar != null && (
                    <p style={{ fontSize: 13 }}>
                      {deliveries.summary.pct_detenido_eventos > deliveries.summary.pct_detenido_azar + 10
                        ? 'Los eventos caen con el camión detenido bastante más que el azar: parecen seguir las paradas.'
                        : 'Los eventos no caen con el camión detenido más que el azar: no parecen seguir las paradas y no sirven como verdad de terreno.'}
                    </p>
                  )}
                  {deliveries.n_eventos === 0 ? (
                    <p style={{ fontSize: 13 }}>Estos assets no tienen eventos de entrega en el periodo de sus rutas.</p>
                  ) : deliveries.por_evento.length > 0 ? (
                    <>
                      <h4>% de cada tipo de evento por estado del camión</h4>
                      <AutoTable rows={deliveries.por_evento} />
                      <h4>Por asset (DELIVERY_STARTED + ORDER_DELIVERED)</h4>
                      <AutoTable rows={deliveries.por_asset} />
                      <h4>Escalas dentro de viajes con al menos una entrega</h4>
                      <AutoTable rows={deliveries.por_tipo_escala} />
                    </>
                  ) : (
                    <>
                      <h4>Eventos por tipo y estado del camión</h4>
                      <AutoTable rows={deliveries.estados} />
                    </>
                  )}
                  {deliveries.texto_corrida && (
                    <details style={{ marginTop: 8 }}>
                      <summary style={{ cursor: 'pointer', fontSize: 13 }}>Informe versionado de la corrida (puede incluir conclusiones revisadas a mano)</summary>
                      <pre style={{ whiteSpace: 'pre-wrap', fontSize: 12, background: '#f9fafb', padding: 12, borderRadius: 8 }}>
                        {deliveries.texto_corrida}
                      </pre>
                    </details>
                  )}
                  {deliveries.texto && (
                    <details style={{ marginTop: 8 }}>
                      <summary style={{ cursor: 'pointer', fontSize: 13 }}>Informe completo (validacion_entregas.md)</summary>
                      <pre style={{ whiteSpace: 'pre-wrap', fontSize: 12, background: '#f9fafb', padding: 12, borderRadius: 8 }}>
                        {deliveries.texto}
                      </pre>
                    </details>
                  )}
                </>
              )}
            </>
          )}

          {view === 'assets' && (
            <div className="table-wrap">
              <table style={{ fontSize: 12 }}>
                <thead>
                  <tr>
                    <th>Asset</th><th>Rutas</th><th>Ida</th><th>Regreso</th><th>Trayecto</th><th>Local</th>
                    <th>km rutas</th><th>Horas en movimiento</th><th>Viajes</th><th>km viajes</th><th>% regresa a base</th>
                  </tr>
                </thead>
                <tbody>
                  {data.por_asset.map((a) => (
                    <tr key={a.assetId}>
                      <td>{a.assetId}</td><td>{a.rutas}</td><td>{a.ida}</td><td>{a.regreso}</td><td>{a.trayecto}</td>
                      <td>{a.local}</td><td>{a.km_total}</td><td>{a.horas_mov}</td><td>{a.viajes ?? 0}</td>
                      <td>{a.km_viajes ?? '—'}</td><td>{a.regresa_a_base_pct ?? '—'}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </>
      )}
    </section>
  )
}
