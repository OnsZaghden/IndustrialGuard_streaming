import { createContext, useContext, useEffect, useState } from 'react'

export const API_URL = import.meta.env.VITE_API_URL || 'http://127.0.0.1:8000'

// Valeur de secours tant que l'API n'a pas encore publié sa politique d'alerte.
// La vraie valeur vient de metrics.policy.threshold (data/models/hai_pca_residual/alert_policy.json).
export const DEFAULT_THRESHOLD = 0.1919

export const LiveContext = createContext(null)
export const useLive = () => useContext(LiveContext)

export function useFetch(path) {
  const [data, setData] = useState(null)
  const [error, setError] = useState(null)
  useEffect(() => {
    let alive = true
    fetch(`${API_URL}${path}`)
      .then((r) => (r.ok ? r.json() : Promise.reject(new Error(`HTTP ${r.status}`))))
      .then((d) => alive && setData(d))
      .catch((e) => alive && setError(e.message))
    return () => { alive = false }
  }, [path])
  return { data, error }
}

export async function acknowledge(id) {
  const r = await fetch(`${API_URL}/api/incidents/${encodeURIComponent(id)}/ack`, { method: 'POST' })
  if (!r.ok) throw new Error(`HTTP ${r.status}`)
}
