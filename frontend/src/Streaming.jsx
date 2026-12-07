import { useState } from 'react'
import { DEFAULT_THRESHOLD, acknowledge, useLive } from './api.js'

const W = 720
const H = 220
const WINDOW_SIZE = 300 // 5 minutes affichées
const PROCESS = { P1: 'Chaudière', P2: 'Turbine', P3: 'Traitement d’eau', P4: 'Simulation HIL' }

const fmtDate = (v) => (v ? new Date(v).toLocaleString('fr-FR') : '—')
const fmtTime = (v) => (v ? new Date(v).toLocaleTimeString('fr-FR') : '')
const num = (x, d = 3) => (x == null ? '—' : Number(x).toFixed(d))
const dur = (s) => (s >= 60 ? `${Math.floor(s / 60)} min ${s % 60} s` : `${s} s`)

// Part moyenne de chaque capteur sur les incidents qui publient `top_sensors`.
function rankSensors(incidents) {
  const withSensors = incidents.filter((i) => i.top_sensors?.length)
  const sums = {}
  withSensors.forEach((i) => i.top_sensors.forEach((s) => { sums[s.sensor] = (sums[s.sensor] || 0) + s.share }))
  return Object.entries(sums)
    .map(([sensor, total]) => ({ sensor, share: total / withSensors.length }))
    .sort((a, b) => b.share - a.share)
    .slice(0, 8)
}

export default function Streaming() {
  const live = useLive()
  const [busy, setBusy] = useState(null)
  const [error, setError] = useState(null)
  const [localAcks, setLocalAcks] = useState({})

  const { metrics: m, incidents, pipeline } = live
  const threshold = m?.policy?.threshold ?? DEFAULT_THRESHOLD

  const points = live.points.slice(-WINDOW_SIZE)
  const n = points.length
  const smoothedMax = points.reduce((a, p) => Math.max(a, p.smoothed), 0)
  const yMax = Math.max(threshold * 1.5, smoothedMax, 1e-6) * 1.05
  const x = (i) => (n > 1 ? (i / (n - 1)) * W : 0)
  const y = (v) => H - (Math.min(v, yMax) / yMax) * H
  const line = (key) => points.map((p, i) => `${x(i).toFixed(1)},${y(p[key]).toFixed(1)}`).join(' ')

  const runs = []
  points.forEach((p, i) => {
    if (!p.alert) return
    const last = runs[runs.length - 1]
    if (last && last[1] === i - 1) last[1] = i
    else runs.push([i, i])
  })

  const above = points.filter((p) => p.smoothed >= threshold).length
  const open = incidents.filter((i) => i.status === 'open').length
  const apiStage = pipeline?.stages?.find((s) => s.id === 'api')
  const top = rankSensors(incidents)

  const kpis = [
    ['Prédictions reçues', m ? m.total_predictions.toLocaleString('fr-FR') : '—'],
    ['Débit', apiStage ? `${apiStage.rate_per_s ?? 0} msg/s` : '—'],
    ['Hors ordre, ignorées', m ? String(m.late_predictions) : '—'],
    ['Dernière donnée', fmtDate(m?.last_prediction_time)],
    ['Incidents ouverts', String(open)],
  ]

  async function ack(id) {
    setBusy(id)
    setError(null)
    try {
      await acknowledge(id)
      setLocalAcks((a) => ({ ...a, [id]: true }))
    } catch (e) {
      setError(`Acquittement impossible : ${e.message}`)
    } finally {
      setBusy(null)
    }
  }

  return (
    <main className="ig-page sg-page">
      <header className="sg-head">
        <h1>Flux temps réel</h1>
      </header>

      {error && <div className="api-message">{error}</div>}

      <dl className="sg-kpis">
        {kpis.map(([k, v]) => <div key={k}><dt>{k}</dt><dd>{v}</dd></div>)}
      </dl>

      <section aria-labelledby="sg-chart-h">
        <h2 id="sg-chart-h">Score d’anomalie</h2>
        {n === 0 ? <p className="empty-state">En attente des prédictions…</p> : (
          <>
            <svg
              viewBox={`0 0 ${W} ${H}`} className="sg-chart" role="img"
              aria-label={`Score d’anomalie lissé sur les ${n} dernières secondes, seuil ${num(threshold, 4)}. ${runs.length} épisode(s) d’alerte.`}
            >
              {runs.map(([a, b], i) => (
                <rect key={i} x={x(a)} y={0} width={Math.max(2, x(b) - x(a))} height={H} className="sg-atk" />
              ))}
              <line x1={0} x2={W} y1={y(threshold)} y2={y(threshold)} className="sg-thr" />
              <polyline fill="none" className="sg-raw" points={line('score')} />
              <polyline fill="none" className="sg-line" points={line('smoothed')} />
            </svg>
            <div className="sg-axis"><span>{fmtTime(points[0].time)}</span><span>{fmtTime(points[n - 1].time)}</span></div>
          </>
        )}
        <p className="sg-legend">
          <span className="sg-key sg-k-atk" /> alerte de la politique
          <span className="sg-key sg-k-thr" /> seuil
          <span className="sg-key sg-k-raw" /> score brut
          <span className="sg-key sg-k-line" /> score lissé ({m?.policy?.smooth_seconds ?? '—'} s)
          <span className="ig-note"> · {above} s au-dessus du seuil affiché</span>
        </p>
      </section>

      <div className="ig-two">
        <section aria-labelledby="sg-top-h">
          <h2 id="sg-top-h">Capteurs les plus associés</h2>
          {top.length === 0 ? (
            <p className="ig-note">
              Aucune donnée par capteur : le scoring ne publie pas encore <code>top_sensors</code> dans les messages de prédiction.
            </p>
          ) : (
            <table className="ig-table">
              <thead><tr><th>Capteur</th><th>Processus</th><th className="num">Part moyenne</th></tr></thead>
              <tbody>
                {top.map((t) => (
                  <tr key={t.sensor}>
                    <td>{t.sensor}</td>
                    <td>{PROCESS[t.sensor.slice(0, 2)] ?? '—'}</td>
                    <td className="num">{(t.share * 100).toFixed(1)} %</td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </section>

        <section aria-labelledby="sg-inc-h">
          <h2 id="sg-inc-h">Incidents</h2>
          {incidents.length === 0 ? (
            <p className="ig-note">
              Aucun incident pour l’instant : une alerte s’ouvre après {m?.policy?.persist_seconds ?? '—'} s consécutives au-dessus du seuil lissé.
            </p>
          ) : (
            <ul className="sg-inc">
              {incidents.map((i) => {
                const acked = i.acknowledged || localAcks[i.id]
                return (
                  <li key={i.id}>
                    <strong>{fmtDate(i.start)}</strong> · {dur(i.duration_s)} · pic {num(i.peak_score, 3)} ·{' '}
                    <span className={`sg-state sg-${i.status}`}>{i.status === 'open' ? 'ouvert' : 'fermé'}</span>
                    {i.top_sensors?.length > 0 && <> · {i.top_sensors.map((s) => s.sensor).join(', ')}</>}
                    {acked
                      ? <span className="ig-note"> · acquitté</span>
                      : <button className="ig-btn" disabled={busy === i.id} onClick={() => ack(i.id)}>Acquitter</button>}
                  </li>
                )
              })}
            </ul>
          )}
        </section>
      </div>
    </main>
  )
}
