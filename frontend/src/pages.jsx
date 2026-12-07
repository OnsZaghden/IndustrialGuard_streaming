import { useEffect, useMemo, useState } from 'react'
import { Activity, AlertTriangle, Clock3, Flame, Gauge, ShieldCheck } from 'lucide-react'
import {
  CartesianGrid, ComposedChart, Line, ReferenceArea, ReferenceLine,
  ResponsiveContainer, Tooltip, XAxis, YAxis,
} from 'recharts'
import { acknowledge, API_URL, useLive } from './api.js'

const TOOLTIP = { background: '#111d30', border: '1px solid #263449', borderRadius: 8, color: '#fff' }
const fmtTime = (t) => new Date(t * 1000).toLocaleTimeString('fr-FR')
const fmtDate = (v) => (v ? new Date(v).toLocaleString('fr-FR') : '—')
const pct = (x) => (x == null ? '—' : `${(x * 100).toFixed(1)} %`)
const num = (x, d = 3) => (x == null ? '—' : Number(x).toFixed(d))
const dur = (s) => (s >= 60 ? `${Math.floor(s / 60)} min ${s % 60} s` : `${s} s`)
const formatNumber = (value) => (value == null ? '—' : Number(value).toLocaleString('fr-FR'))
const formatDuration = (value) => (value == null ? '—' : `${Number(value).toFixed(1)} s`)
const formatSeverity = (severity) => ({
  ok: 'Normal',
  warn: 'Attention',
  crit: 'Critique',
  unknown: 'Inconnu',
}[severity] ?? severity ?? 'Inconnu')
const severityClass = (severity) => ({
  ok: 'normal',
  warn: 'warn',
  crit: 'alert',
  unknown: 'unknown',
}[severity] ?? 'unknown')

async function fetchMonitoringJson(path) {
  const response = await fetch(`${API_URL}${path}`)
  if (!response.ok) throw new Error(`HTTP ${response.status}`)
  return response.json()
}

function Card({ label, value, detail, icon: Icon }) {
  return (
    <article className="metric-card">
      <div className="metric-top"><span>{label}</span><div className="metric-icon"><Icon size={19} /></div></div>
      <strong className="metric-value">{typeof value === 'number' ? value.toLocaleString('fr-FR') : value}</strong>
      {detail && <p>{detail}</p>}
    </article>
  )
}

function Panel({ title, subtitle, right, children }) {
  return (
    <article className="panel">
      <div className="panel-header">
        <div><h3>{title}</h3>{subtitle && <p>{subtitle}</p>}</div>
        {right}
      </div>
      {children}
    </article>
  )
}

// Courbe du score + ligne du seuil + bandes rouges aux secondes en alerte (politique).
function ScoreChart({ points, threshold }) {
  const [sqrt, setSqrt] = useState(true)
  const bands = useMemo(() => {
    const out = []
    let start = null
    points.forEach((p, i) => {
      if (p.alert && start === null) start = p.t
      const ends = start !== null && (!p.alert || i === points.length - 1)
      if (ends) { out.push([start, p.alert ? p.t : points[i - 1].t]); start = null }
    })
    return out
  }, [points])

  if (!points.length) return <p className="empty-state">En attente des prédictions…</p>
  return (
    <>
      <div className="ig-toolbar">
        <button className={`ig-btn ${sqrt ? 'on' : ''}`} onClick={() => setSqrt(!sqrt)}>
          Échelle {sqrt ? 'racine carrée' : 'linéaire'}
        </button>
      </div>
      <ResponsiveContainer width="100%" height={300}>
        <ComposedChart data={points}>
          <CartesianGrid strokeDasharray="3 3" vertical={false} stroke="#263449" />
          <XAxis dataKey="t" type="number" domain={['dataMin', 'dataMax']} tickFormatter={fmtTime}
                 tick={{ fill: '#9ba9bc', fontSize: 10 }} />
          <YAxis scale={sqrt ? 'sqrt' : 'linear'} domain={[0, 'auto']} tick={{ fill: '#9ba9bc', fontSize: 11 }} />
          <Tooltip contentStyle={TOOLTIP} labelFormatter={fmtTime}
                   formatter={(v, name) => [Number(v).toFixed(4), name]} />
          {bands.map(([a, b]) => (
            <ReferenceArea key={a} x1={a} x2={b} fill="#ff6b6b" fillOpacity={0.22} stroke="none" />
          ))}
          {threshold != null && <ReferenceLine y={threshold} stroke="#ffc861" strokeDasharray="6 4" />}
          <Line dataKey="score" name="Score brut" stroke="#527fba" dot={false} strokeWidth={1} isAnimationActive={false} />
          <Line dataKey="smoothed" name="Score lissé" stroke="#27b9a5" dot={false} strokeWidth={2} isAnimationActive={false} />
        </ComposedChart>
      </ResponsiveContainer>
    </>
  )
}

export function Dashboard() {
  const { points, metrics, incidents, apiError, streamAlive } = useLive()
  const last = incidents[0]
  const open = incidents.find((i) => i.status === 'open')
  const m = metrics

  return (
    <div className="ig-page">
      <section className="welcome-section">
        <div>
          <h1>Tableau de bord</h1>
        </div>
      </section>
      {(apiError || !streamAlive) && (
        <div className="api-message">{apiError ? `Kafka : ${apiError}` : 'Flux temps réel interrompu, reconnexion automatique…'}</div>
      )}

      <section className="metrics-grid">
        <Card label="Prédictions reçues" value={m?.total_predictions ?? '—'} detail="Secondes scorées lues dans Kafka" icon={Activity} />
        <Card label="Incidents" value={m?.incidents_total ?? '—'} detail={`${m?.incidents_open ?? 0} ouvert(s) · alertes regroupées`} icon={AlertTriangle} />
        <Card label="À acquitter" value={m?.incidents_unacknowledged ?? '—'} detail="Incidents non acquittés" icon={ShieldCheck} />
        <Card label="Secondes en alerte" value={m?.policy_alert_seconds ?? '—'} icon={Gauge} />
      </section>

      <Panel title="Score PCA" subtitle="15 dernières minutes reçues">
        <ScoreChart points={points} threshold={m?.policy.threshold} />
      </Panel>

      <div className="ig-two">
        <Panel title={open ? 'Incident en cours' : 'Dernier incident'}>
          {last ? <IncidentSummary incident={open || last} /> : <p className="empty-state">Aucun incident.</p>}
        </Panel>
        <Panel title="État du flux">
          <div className="summary-row"><span>Dernière prédiction</span><strong>{fmtDate(m?.last_prediction_time)}</strong></div>
          <div className="summary-row"><span>Hors ordre, ignorées</span><strong>{m?.late_predictions ?? '—'}</strong></div>
          <div className="summary-row"><span>En attente de réordonnancement</span><strong>{m?.buffered ?? '—'}</strong></div>
        </Panel>
      </div>
    </div>
  )
}

function IncidentSummary({ incident: i }) {
  return (
    <>
      <div className="summary-row"><span>Début</span><strong>{fmtDate(i.start)}</strong></div>
      <div className="summary-row"><span>Durée</span><strong>{dur(i.duration_s)}</strong></div>
      <div className="summary-row"><span>Score maximum</span><strong>{num(i.peak_score, 3)}</strong></div>
      <div className="summary-row"><span>Statut</span><strong>{i.status === 'open' ? 'Ouvert' : 'Fermé'}{i.acknowledged ? ' · acquitté' : ''}</strong></div>
    </>
  )
}

export function Pipeline() {
  const { pipeline } = useLive()
  const stages = pipeline?.stages ?? []
  const badge = { 'en cours': 'run', 'terminé': 'wait', 'en attente': 'wait', indisponible: 'off' }
  return (
    <div className="ig-page">
      <section className="welcome-section">
        <div>
          <h1>Pipeline</h1>
        </div>
      </section>
      <Panel title="Étages" subtitle="Mesuré toutes les 2 s (lignes Parquet et offsets Kafka)">
        <table className="ig-table">
          <thead><tr><th>Étage</th><th>Statut</th><th className="num">Lignes / messages</th><th className="num">Débit</th><th className="num">Fichiers</th></tr></thead>
          <tbody>
            {stages.map((s) => (
              <tr key={s.id}>
                <td>{s.label}<div className="ig-note">{s.detail}</div></td>
                <td><span className={`prediction-status ${badge[s.status] ?? 'wait'}`}>{s.status}</span></td>
                <td className="num">{s.count == null ? '—' : s.count.toLocaleString('fr-FR')}</td>
                <td className="num">{s.rate_per_s ? `${s.rate_per_s} /s` : '—'}</td>
                <td className="num">{s.files ?? '—'}</td>
              </tr>
            ))}
            {!stages.length && <tr><td colSpan="5">En attente de l’API…</td></tr>}
          </tbody>
        </table>
      </Panel>
    </div>
  )
}

function LagAlertsSection() {
  const [lag, setLag] = useState(null)
  const [history, setHistory] = useState([])
  const [error, setError] = useState(null)

  useEffect(() => {
    let active = true
    let loading = false
    async function refresh() {
      if (loading) return
      loading = true
      try {
        const [current, events] = await Promise.all([
          fetchMonitoringJson('/api/pipeline/lag'),
          fetchMonitoringJson('/api/pipeline/alerts?limit=50'),
        ])
        if (active) {
          setLag(current)
          setHistory(events)
          setError(null)
        }
      } catch (e) {
        if (active) setError(`Chargement de la supervision impossible : ${e.message}`)
      } finally {
        loading = false
      }
    }

    refresh()
    const timer = setInterval(refresh, 5000)
    return () => {
      active = false
      clearInterval(timer)
    }
  }, [])

  const status = lag?.stale ? 'unknown' : lag?.status ?? 'unknown'
  const offsetLag = lag?.lag?.offsets
  const partitions = Object.entries(lag?.lag?.per_partition ?? {})
  const activeAlerts = lag?.alerts ?? []

  return (
    <section className="lag-embedded">
      <section className="welcome-section lag-page-head">
        <div>
          <h2>Surveillance des retards du flux</h2>
        </div>
      </section>

      {error && <div className="api-message">{error}</div>}
      {lag?.reason && (
        <div className={`lag-notice ${lag.stale || status === 'unknown' ? 'is-unknown' : ''}`}>
          {lag.reason}
        </div>
      )}
      <div className="ig-two">
        <Panel title="Alertes actives">
          {activeAlerts.length ? (
            <div className="lag-alert-list">
              {activeAlerts.map((item) => (
                <article className="lag-alert-item" key={item.name}>
                  <div className="lag-alert-title">
                    <strong>{item.name}</strong>
                    <span className={`prediction-status ${severityClass(item.severity)}`}>{formatSeverity(item.severity)}</span>
                  </div>
                  <p>{item.message}</p>
                  <small>Depuis {fmtDate(item.since)} · valeur {formatNumber(item.value)} · seuil {formatNumber(item.threshold)}</small>
                </article>
              ))}
            </div>
          ) : (
            <p className="empty-state lag-empty">
              {status === 'unknown' ? 'Aucune mesure de supervision disponible.' : 'Aucune alerte de retard active.'}
            </p>
          )}
        </Panel>
      </div>
    </section>
  )
}

export function Alerts() {
  const { incidents } = useLive()
  const [filter, setFilter] = useState('all')
  const [busy, setBusy] = useState(null)
  const [error, setError] = useState(null)
  const [localAcks, setLocalAcks] = useState({})

  const rows = incidents.filter((i) => filter === 'all' || i.status === filter)
  async function ack(id) {
    setBusy(id); setError(null)
    try { await acknowledge(id); setLocalAcks((a) => ({ ...a, [id]: true })) }
    catch (e) { setError(`Acquittement impossible : ${e.message}`) }
    finally { setBusy(null) }
  }

  return (
    <div className="ig-page">
      <section className="welcome-section">
        <div><h1>Alertes</h1></div>
      </section>
      {error && <div className="api-message">{error}</div>}

      <Panel title="Incidents" subtitle="Les 20 plus récents"
        right={
          <div className="ig-toolbar">
            {[['all', 'Tous'], ['open', 'Ouverts'], ['closed', 'Fermés']].map(([k, l]) => (
              <button key={k} className={`ig-btn ${filter === k ? 'on' : ''}`} onClick={() => setFilter(k)}>{l}</button>
            ))}
          </div>
        }>
        <table className="ig-table">
          <thead><tr><th>Début</th><th className="num">Durée</th><th className="num">Score max</th><th>Statut</th><th /></tr></thead>
          <tbody>
            {rows.map((i) => {
              const acked = i.acknowledged || localAcks[i.id]
              return (
                <tr key={i.id}>
                  <td>{fmtDate(i.start)}</td>
                  <td className="num">{dur(i.duration_s)}</td>
                  <td className="num">{num(i.peak_score, 3)}</td>
                  <td><span className={`prediction-status ${i.status === 'open' ? 'alert' : 'normal'}`}>{i.status === 'open' ? 'Ouvert' : 'Fermé'}</span></td>
                  <td>
                    {acked
                      ? <span className="ig-note">Acquitté</span>
                      : <button className="ig-btn" disabled={busy === i.id} onClick={() => ack(i.id)}>Acquitter</button>}
                  </td>
                </tr>
              )
            })}
            {!rows.length && <tr><td colSpan="5">Aucun incident.</td></tr>}
          </tbody>
        </table>
      </Panel>

      <LagAlertsSection />
    </div>
  )
}

export function Sensors() {
  const { incidents } = useLive()
  const withSensors = incidents.filter((i) => i.top_sensors?.length)
  const ranking = useMemo(() => {
    const sums = {}
    withSensors.forEach((i) => i.top_sensors.forEach((s) => { sums[s.sensor] = (sums[s.sensor] || 0) + s.share }))
    return Object.entries(sums).sort((a, b) => b[1] - a[1]).slice(0, 10)
  }, [withSensors])
  const max = ranking[0]?.[1] || 1

  return (
    <div className="ig-page">
      <section className="welcome-section">
        <div><h1>Capteurs</h1><p>Capteurs qui contribuent le plus à chaque incident.</p></div>
      </section>
      {!withSensors.length ? (
        <Panel title="Aucune donnée par capteur">
          <p className="ig-note">
            Le scoring ne publie pas encore l’erreur de reconstruction par capteur. Ajoute au message de
            prédiction Kafka le champ <code>top_sensors</code> (liste de {'{'}sensor, error{'}'}) : l’API le cumule
            alors par incident et cette page se remplit toute seule.
          </p>
        </Panel>
      ) : (
        <div className="ig-two">
          <Panel title="Classement" subtitle="Part moyenne cumulée sur les incidents récents">
            {ranking.map(([name, v]) => (
              <div key={name} style={{ marginBottom: 10 }}>
                <div className="summary-row"><span>{name}</span><strong>{num(v, 2)}</strong></div>
                <div className="ig-bar"><div style={{ width: `${(v / max) * 100}%` }} /></div>
              </div>
            ))}
          </Panel>
          <Panel title="Par incident">
            <table className="ig-table">
              <tbody>
                {withSensors.map((i) => (
                  <tr key={i.id}>
                    <td>{fmtDate(i.start)}</td>
                    <td>{i.top_sensors.map((s) => `${s.sensor} (${pct(s.share)})`).join(' · ')}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </Panel>
        </div>
      )}
    </div>
  )
}
