import { NavLink, Navigate, Route, Routes } from 'react-router-dom'
import { Activity, AlertTriangle, LayoutDashboard, Radio, Waves, Workflow } from 'lucide-react'
import './App.css'
import './pages.css'
import { LiveProvider } from './live.jsx'
import { useLive } from './api.js'
import { Alerts, Dashboard, Pipeline, Sensors } from './pages.jsx'
import Streaming from './Streaming.jsx'

const NAV = [
  { to: '/', label: 'Tableau de bord', icon: LayoutDashboard, end: true },
  { to: '/streaming', label: 'Flux temps réel', icon: Activity },
  { to: '/pipeline', label: 'Pipeline', icon: Workflow },
  { to: '/alertes', label: 'Alertes', icon: AlertTriangle },
  { to: '/capteurs', label: 'Capteurs', icon: Radio },
]

function Shell() {
  const { streamAlive, kafka, metrics } = useLive()
  const label = !streamAlive ? 'API déconnectée' : kafka === 'Connecté' ? 'API et Kafka connectés' : `Kafka : ${kafka}`
  const dotClass = streamAlive && kafka === 'Connecté' ? '' : 'down'

  return (
    <div className="app-layout">
      <aside className="sidebar">
        <div className="brand">
          <div className="brand-icon"><Waves size={23} /></div>
          <div><h2>Industrial<span>Guard</span></h2><p>INDUSTRIAL AI PLATFORM</p></div>
        </div>
        <div className="nav-section">
          <p className="nav-title">MENU PRINCIPAL</p>
          {NAV.map(({ to, label: text, icon: Icon, end }) => (
            <NavLink key={to} to={to} end={end} className={({ isActive }) => `nav-item ${isActive ? 'active' : ''}`}>
              <Icon size={19} /><span>{text}</span>
            </NavLink>
          ))}
        </div>
        <div className="sidebar-bottom">
          <div className="system-status">
            <span className={`status-dot ${dotClass}`} />
            <div><strong>{label}</strong><small>FastAPI · Kafka · SSE</small></div>
          </div>
        </div>
      </aside>

      <main className="main-content">
        <header className="topbar">
          <div><p className="breadcrumb">IndustrialGuard</p></div>
          <div className="topbar-right">
            {metrics?.incidents_unacknowledged > 0 && (
              <NavLink to="/alertes" className="ig-unack">{metrics.incidents_unacknowledged} incident(s) à acquitter</NavLink>
            )}
          </div>
        </header>
        <Routes>
          <Route path="/" element={<Dashboard />} />
          <Route path="/streaming" element={<Streaming />} />
          <Route path="/pipeline" element={<Pipeline />} />
          <Route path="/alertes" element={<Alerts />} />
          <Route path="/alertes-retard" element={<Navigate to="/alertes" replace />} />
          <Route path="/capteurs" element={<Sensors />} />
          <Route path="*" element={<Navigate to="/" replace />} />
        </Routes>
        <footer className="footer"><span>IndustrialGuard © 2026</span><span>Industrial Anomaly Detection & MLOps</span></footer>
      </main>
    </div>
  )
}

export default function App() {
  return <LiveProvider><Shell /></LiveProvider>
}
