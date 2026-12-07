import { useEffect, useRef, useState } from 'react'
import { API_URL, LiveContext } from './api.js'

const MAX_POINTS = 900 // 15 minutes affichées
const STALE_MS = 5000 // pas de tick depuis 5 s => flux considéré coupé

// Un seul EventSource pour toute l'application (SSE : /api/stream).
export function LiveProvider({ children }) {
  const [state, setState] = useState({
    points: [], metrics: null, incidents: [], pipeline: null,
    mode: 'live', kafka: 'Initialisation', apiError: null, lastTick: null,
  })
  const [now, setNow] = useState(() => Date.now())
  const cursor = useRef(null)

  useEffect(() => {
    const url = () => `${API_URL}/api/stream${cursor.current != null ? `?after=${cursor.current}` : ''}`
    let source = new EventSource(url())

    const onTick = (event) => {
      const tick = JSON.parse(event.data)
      cursor.current = Number(event.lastEventId) || cursor.current
      setState((prev) => ({
        points: tick.reset ? tick.points : [...prev.points, ...tick.points].slice(-MAX_POINTS),
        metrics: tick.metrics,
        incidents: tick.incidents,
        pipeline: tick.pipeline,
        mode: tick.mode,
        kafka: tick.connection.status,
        apiError: tick.connection.error,
        lastTick: Date.now(),
      }))
    }
    source.addEventListener('tick', onTick)
    // EventSource se reconnecte seul ; le curseur évite de recevoir deux fois les mêmes points.

    const clock = setInterval(() => setNow(Date.now()), 1000)
    return () => { source.close(); clearInterval(clock) }
  }, [])

  const streamAlive = state.lastTick != null && now - state.lastTick < STALE_MS
  return <LiveContext.Provider value={{ ...state, streamAlive }}>{children}</LiveContext.Provider>
}
