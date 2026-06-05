import { useState, useEffect, useCallback } from 'react'
import {
  AreaChart, Area, BarChart, Bar,
  XAxis, YAxis, Tooltip, ResponsiveContainer, CartesianGrid, Legend
} from 'recharts'

const API = import.meta.env.VITE_API_URL || 'http://localhost:9090'

async function apiFetch(path, opts = {}) {
  const res = await fetch(API + path, opts)
  const body = await res.json()
  if (!res.ok) throw new Error(body.error || res.statusText)
  return body
}

const C = {
  ready: '#6366f1', delayed: '#f59e0b', inflight: '#10b981', dead: '#ef4444',
  bg: '#0f172a', card: '#1e293b', border: '#334155', text: '#e2e8f0', muted: '#94a3b8',
}

function Card({ title, children }) {
  return (
    <div style={{ background: C.card, border: `1px solid ${C.border}`, borderRadius: 12, padding: 20 }}>
      {title && <h3 style={{ margin: '0 0 16px', color: C.text, fontSize: 14, fontWeight: 600, letterSpacing: '0.05em', textTransform: 'uppercase' }}>{title}</h3>}
      {children}
    </div>
  )
}

function StatBox({ label, value, color }) {
  return (
    <div style={{ textAlign: 'center', padding: '12px 8px' }}>
      <div style={{ fontSize: 36, fontWeight: 700, color, fontVariantNumeric: 'tabular-nums' }}>{value ?? 0}</div>
      <div style={{ fontSize: 13, color: C.muted, marginTop: 4 }}>{label}</div>
    </div>
  )
}

function Badge({ state }) {
  const colors = { ready: C.ready, delayed: C.delayed, inflight: C.inflight, dead: C.dead, done: '#22c55e' }
  const c = colors[state] || C.muted
  return (
    <span style={{
      display: 'inline-block', padding: '2px 10px', borderRadius: 999,
      fontSize: 12, fontWeight: 600, background: c + '33', color: c, border: `1px solid ${c}55`
    }}>{state || '?'}</span>
  )
}

function Field({ label, value, onChange, type = 'text', placeholder, min, max }) {
  return (
    <label style={{ display: 'flex', flexDirection: 'column', gap: 6 }}>
      <span style={{ fontSize: 12, color: C.muted, fontWeight: 500 }}>{label}</span>
      <input type={type} value={value} onChange={e => onChange(e.target.value)}
        placeholder={placeholder} min={min} max={max}
        style={{ background: '#0f172a', border: `1px solid ${C.border}`, borderRadius: 8, color: C.text, padding: '8px 12px', fontSize: 14, outline: 'none' }}
      />
    </label>
  )
}

function Btn({ children, onClick, variant, disabled, type, small }) {
  const bg = variant === 'danger' ? C.dead : variant === 'warning' ? C.delayed : C.ready
  return (
    <button type={type || 'button'} onClick={onClick} disabled={disabled} style={{
      background: disabled ? C.border : bg + 'cc', color: disabled ? C.muted : '#fff',
      border: `1px solid ${disabled ? C.border : bg}`, borderRadius: 8,
      padding: small ? '5px 14px' : '9px 20px', fontSize: small ? 12 : 14,
      fontWeight: 600, cursor: disabled ? 'not-allowed' : 'pointer',
    }}>{children}</button>
  )
}

export default function App() {
  const [depths, setDepths] = useState({ ready: 0, delayed: 0, inflight: 0, dead: 0, total_completed: 0, total_failed: 0, total_dead: 0 })
  const [history, setHistory] = useState([])
  const [dlqJobs, setDlqJobs] = useState([])
  const [toast, setToast] = useState(null)

  const [payload, setPayload] = useState('')
  const [priority, setPriority] = useState('5')
  const [maxAttempts, setMaxAttempts] = useState('3')
  const [delayMs, setDelayMs] = useState('0')
  const [submitting, setSubmitting] = useState(false)
  const [lastId, setLastId] = useState(null)

  const [lookupId, setLookupId] = useState('')
  const [lookedUp, setLookedUp] = useState(null)
  const [lookupErr, setLookupErr] = useState(null)

  const toast_ = useCallback((msg, type) => {
    setToast({ msg, type: type || 'ok' })
    setTimeout(() => setToast(null), 3500)
  }, [])

  const pollDepths = useCallback(async () => {
    try {
      const d = await apiFetch('/api/depths')
      setDepths(d)
      setHistory(h => {
        const ts = new Date().toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' })
        const next = [...h, { ts, ...d }]
        return next.length > 60 ? next.slice(-60) : next
      })
    } catch (_) {}
  }, [])

  const loadDLQ = useCallback(async () => {
    try { setDlqJobs((await apiFetch('/api/dlq/peek?n=20')) || []) } catch (_) {}
  }, [])

  useEffect(() => {
    pollDepths(); loadDLQ()
    const t1 = setInterval(pollDepths, 1500)
    const t2 = setInterval(loadDLQ, 5000)
    return () => { clearInterval(t1); clearInterval(t2) }
  }, [pollDepths, loadDLQ])

  async function onSubmit(e) {
    e.preventDefault()
    if (!payload.trim()) return
    setSubmitting(true)
    try {
      const r = await apiFetch('/api/submit', {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ payload: payload.trim(), priority: +priority || 5, max_attempts: +maxAttempts || 3, delay_ms: +delayMs || 0 }),
      })
      setLastId(r.job_id); setPayload('')
      toast_('Submitted: ' + r.job_id)
    } catch (err) { toast_(err.message, 'err') }
    finally { setSubmitting(false) }
  }

  async function onLookup(e) {
    e.preventDefault(); setLookedUp(null); setLookupErr(null)
    try { setLookedUp(await apiFetch('/api/job/' + lookupId.trim())) }
    catch (err) { setLookupErr(err.message) }
  }

  async function onRequeue() {
    try {
      const r = await apiFetch('/api/dlq/requeue', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ n: 100 }) })
      toast_('Requeued ' + r.requeued + ' jobs'); loadDLQ(); pollDepths()
    } catch (err) { toast_(err.message, 'err') }
  }

  async function onPurge(state) {
    if (!window.confirm('Purge ALL ' + state + ' jobs?')) return
    try {
      await apiFetch('/api/purge', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ state }) })
      toast_('Purged ' + state); pollDepths(); loadDLQ()
    } catch (err) { toast_(err.message, 'err') }
  }

  const total = (depths.ready || 0) + (depths.delayed || 0) + (depths.inflight || 0) + (depths.dead || 0)
  const lanes = [['ready', C.ready], ['delayed', C.delayed], ['inflight', C.inflight], ['dead', C.dead]]

  return (
    <div style={{ minHeight: '100vh', background: C.bg, color: C.text, fontFamily: 'Inter,system-ui,sans-serif', padding: '24px 32px' }}>
      {toast && (
        <div style={{ position: 'fixed', top: 20, right: 20, zIndex: 999, background: toast.type === 'err' ? C.dead + 'ee' : '#059669ee', color: '#fff', padding: '12px 20px', borderRadius: 10, fontSize: 14, fontWeight: 500, boxShadow: '0 4px 24px #0008', maxWidth: 380 }}>
          {toast.msg}
        </div>
      )}

      {/* Header */}
      <div style={{ display: 'flex', alignItems: 'center', gap: 12, marginBottom: 32 }}>
        <div style={{ width: 36, height: 36, background: C.ready, borderRadius: 10, display: 'flex', alignItems: 'center', justifyContent: 'center', fontSize: 20 }}>⚡</div>
        <div>
          <h1 style={{ margin: 0, fontSize: 22, fontWeight: 700 }}>DTQ Dashboard</h1>
          <p style={{ margin: 0, fontSize: 13, color: C.muted }}>Distributed Task Queue · live</p>
        </div>
      </div>

      {/* Stat row */}
      <div style={{ display: 'grid', gridTemplateColumns: 'repeat(4,1fr)', gap: 16, marginBottom: 24 }}>
        {[['Ready', 'ready', C.ready], ['Delayed', 'delayed', C.delayed], ['In-flight', 'inflight', C.inflight], ['Dead', 'dead', C.dead]].map(([label, key, color]) => (
          <Card key={key}><StatBox label={label} value={depths[key]} color={color} /></Card>
        ))}
      </div>

      {/* Persistent counters (survive restarts) */}
      <div style={{ display: 'grid', gridTemplateColumns: 'repeat(3,1fr)', gap: 16, marginBottom: 24 }}>
        {[
          ['Total Completed ✓', 'total_completed', '#22c55e'],
          ['Total Failed ✗',    'total_failed',    C.delayed],
          ['Total Dead ☠',      'total_dead',      C.dead],
        ].map(([label, key, color]) => (
          <Card key={key}>
            <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between' }}>
              <StatBox label={label} value={depths[key]} color={color} />
              <span style={{ fontSize: 11, color: C.muted, alignSelf: 'flex-end', paddingBottom: 8 }}>persists across restarts</span>
            </div>
          </Card>
        ))}
      </div>

      {/* Charts */}
      <div style={{ display: 'grid', gridTemplateColumns: '2fr 1fr', gap: 16, marginBottom: 24 }}>
        <Card title="Queue depths — 60 s live window">
          <ResponsiveContainer width="100%" height={200}>
            <AreaChart data={history} margin={{ top: 0, right: 0, bottom: 0, left: -20 }}>
              <defs>
                {lanes.map(([k, c]) => (
                  <linearGradient key={k} id={'g' + k} x1="0" y1="0" x2="0" y2="1">
                    <stop offset="5%" stopColor={c} stopOpacity={0.3} />
                    <stop offset="95%" stopColor={c} stopOpacity={0} />
                  </linearGradient>
                ))}
              </defs>
              <CartesianGrid strokeDasharray="3 3" stroke={C.border} />
              <XAxis dataKey="ts" tick={{ fontSize: 10, fill: C.muted }} interval="preserveStartEnd" />
              <YAxis tick={{ fontSize: 10, fill: C.muted }} allowDecimals={false} />
              <Tooltip contentStyle={{ background: C.card, border: `1px solid ${C.border}`, borderRadius: 8, fontSize: 13 }} />
              <Legend wrapperStyle={{ fontSize: 12 }} />
              {lanes.map(([k, c]) => (
                <Area key={k} type="monotone" dataKey={k} stroke={c} strokeWidth={2} fill={'url(#g' + k + ')'} dot={false} />
              ))}
            </AreaChart>
          </ResponsiveContainer>
        </Card>

        <Card title="Current distribution">
          <ResponsiveContainer width="100%" height={200}>
            <BarChart data={[{ name: 'now', ...depths }]} margin={{ top: 0, right: 0, bottom: 0, left: -20 }}>
              <CartesianGrid strokeDasharray="3 3" stroke={C.border} />
              <XAxis dataKey="name" tick={{ fontSize: 10, fill: C.muted }} />
              <YAxis tick={{ fontSize: 10, fill: C.muted }} allowDecimals={false} />
              <Tooltip contentStyle={{ background: C.card, border: `1px solid ${C.border}`, borderRadius: 8, fontSize: 13 }} />
              {lanes.map(([k, c]) => <Bar key={k} dataKey={k} fill={c} radius={[4, 4, 0, 0]} />)}
            </BarChart>
          </ResponsiveContainer>
          <p style={{ textAlign: 'center', margin: '8px 0 0', fontSize: 13, color: C.muted }}>total: <strong style={{ color: C.text }}>{total}</strong></p>
        </Card>
      </div>

      {/* Submit + Lookup */}
      <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 16, marginBottom: 24 }}>
        <Card title="Submit a job">
          <form onSubmit={onSubmit} style={{ display: 'flex', flexDirection: 'column', gap: 14 }}>
            <Field label='Payload (text / JSON)' value={payload} onChange={setPayload} placeholder='{"task":"send-email"}' />
            <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr 1fr', gap: 12 }}>
              <Field label="Priority (1–10)" type="number" min="1" max="10" value={priority} onChange={setPriority} />
              <Field label="Max attempts" type="number" min="1" max="25" value={maxAttempts} onChange={setMaxAttempts} />
              <Field label="Delay (ms)" type="number" min="0" value={delayMs} onChange={setDelayMs} />
            </div>
            <div style={{ display: 'flex', gap: 12, alignItems: 'center' }}>
              <Btn type="submit" disabled={submitting || !payload.trim()}>{submitting ? 'Submitting…' : 'Submit Job'}</Btn>
              {lastId && <span style={{ fontSize: 12, color: C.muted }}>Last: <code style={{ color: C.ready, background: C.bg, padding: '2px 6px', borderRadius: 4 }}>{lastId}</code></span>}
            </div>
          </form>
        </Card>

        <Card title="Job status lookup">
          <form onSubmit={onLookup} style={{ display: 'flex', flexDirection: 'column', gap: 14 }}>
            <Field label="Job ID" value={lookupId} onChange={setLookupId} placeholder="a3ce26d395382665" />
            <Btn type="submit" disabled={!lookupId.trim()}>Look up</Btn>
          </form>
          {lookupErr && <p style={{ margin: '12px 0 0', color: C.dead, fontSize: 13 }}>⚠ {lookupErr}</p>}
          {lookedUp && (
            <table style={{ marginTop: 14, width: '100%', fontSize: 13, borderCollapse: 'collapse' }}>
              <tbody>
                {[
                  ['ID', <code key="id" style={{ color: C.ready }}>{lookedUp.id}</code>],
                  ['State', <Badge key="state" state={lookedUp.state} />],
                  ['Attempts', lookedUp.attempts + ' / ' + lookedUp.max_attempts],
                  ['Priority', lookedUp.priority],
                  ['Queue', lookedUp.queue],
                  ['Last error', lookedUp.last_err || '—'],
                ].map(([k, v]) => (
                  <tr key={k} style={{ borderBottom: `1px solid ${C.border}` }}>
                    <td style={{ padding: '6px 8px', color: C.muted, width: '40%' }}>{k}</td>
                    <td style={{ padding: '6px 8px', color: C.text }}>{v}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </Card>
      </div>

      {/* DLQ */}
      <Card title={'Dead-letter queue  (' + dlqJobs.length + ' shown)'}>
        <div style={{ display: 'flex', gap: 10, marginBottom: 16, flexWrap: 'wrap' }}>
          <Btn onClick={onRequeue} variant="warning" disabled={dlqJobs.length === 0}>Requeue all dead</Btn>
          <Btn onClick={() => onPurge('dead')} variant="danger" disabled={dlqJobs.length === 0}>Purge DLQ</Btn>
          <Btn onClick={() => onPurge('ready')} variant="danger" small>Purge ready</Btn>
          <Btn onClick={() => onPurge('delayed')} variant="danger" small>Purge delayed</Btn>
        </div>
        {dlqJobs.length === 0
          ? <p style={{ color: C.muted, fontSize: 13, margin: 0 }}>Dead-letter queue is empty.</p>
          : (
            <table style={{ width: '100%', fontSize: 13, borderCollapse: 'collapse' }}>
              <thead>
                <tr style={{ borderBottom: `1px solid ${C.border}` }}>
                  {['Job ID', 'State', 'Attempts', 'Last error'].map(h => (
                    <th key={h} style={{ padding: '6px 10px', textAlign: 'left', color: C.muted, fontWeight: 500 }}>{h}</th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {dlqJobs.map(j => (
                  <tr key={j.id} style={{ borderBottom: `1px solid ${C.border}22` }}>
                    <td style={{ padding: '7px 10px' }}>
                      <code style={{ color: C.ready, cursor: 'pointer' }} onClick={() => { setLookupId(j.id); setLookedUp(null) }} title="Click to look up">{j.id}</code>
                    </td>
                    <td style={{ padding: '7px 10px' }}><Badge state={j.state} /></td>
                    <td style={{ padding: '7px 10px', color: C.text }}>{j.attempts}</td>
                    <td style={{ padding: '7px 10px', color: C.dead, maxWidth: 280, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>{j.last_err || '—'}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
      </Card>

      <p style={{ marginTop: 24, textAlign: 'center', color: C.muted, fontSize: 12 }}>
        DTQ · polling every 1.5 s ·{' '}
        <a href="http://localhost:9090/metrics" target="_blank" rel="noreferrer" style={{ color: C.ready }}>raw metrics</a>
        {' · '}
        <a href="http://localhost:3000" target="_blank" rel="noreferrer" style={{ color: C.delayed }}>Grafana →</a>
      </p>
    </div>
  )
}
