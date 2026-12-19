import { useState } from 'react';

const API = '/api';

interface UserInfo {
  id: string;
  email: string;
  role: string;
  candidateId?: string;
  departmentId?: string;
}

interface ApiResult {
  status: number;
  endpoint: string;
  data: any;
}

export default function App() {
  const [token, setToken] = useState<string>('');
  const [user, setUser] = useState<UserInfo | null>(null);
  const [email, setEmail] = useState('admin@ssrb.gov.in');
  const [password, setPassword] = useState('admin123');
  const [loading, setLoading] = useState(false);
  const [lastResult, setLastResult] = useState<ApiResult | null>(null);

  const [candIdInput, setCandIdInput] = useState('cand-1');
  const [qrInput, setQrInput] = useState('');
  const [corrIdInput, setCorrIdInput] = useState('');
  const [simClockInput, setSimClockInput] = useState('');

  async function apiCall(path: string, method = 'GET', body?: unknown) {
    setLoading(true);
    try {
      const res = await fetch(`${API}${path}`, {
        method,
        headers: {
          'content-type': 'application/json',
          ...(token ? { authorization: `Bearer ${token}` } : {}),
        },
        body: body ? JSON.stringify(body) : undefined,
      });
      const text = await res.text();
      let parsed: any = text;
      try {
        parsed = JSON.parse(text);
      } catch {
        // keep text
      }
      const result: ApiResult = { status: res.status, endpoint: `${method} ${path}`, data: parsed };
      setLastResult(result);
      return result;
    } finally {
      setLoading(false);
    }
  }

  async function login(eEmail: string, ePass: string) {
    setLoading(true);
    try {
      const res = await fetch(`${API}/auth/login`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ email: eEmail, password: ePass }),
      });
      const data = await res.json();
      setLastResult({ status: res.status, endpoint: 'POST /auth/login', data });
      if (res.ok) {
        setToken(data.token);
        setUser(data.user);
        if (data.user.candidateId) setCandIdInput(data.user.candidateId);
      }
    } finally {
      setLoading(false);
    }
  }

  const demoLogins = [
    { label: 'Admin / Controller', desc: 'Allocation, keys, results & traces', email: 'admin@ssrb.gov.in', pass: 'admin123' },
    { label: 'Candidate 1', desc: 'Admit card, photo update & result', email: 'candidate1@example.com', pass: 'pass123' },
    { label: 'Helpdesk', desc: 'Candidate status & mark diff support', email: 'helpdesk@ssrb.gov.in', pass: 'help123' },
    { label: 'Human Reviewer', desc: 'Resolve unreadable OMR sheets', email: 'reviewer@ssrb.gov.in', pass: 'review123' },
    { label: 'Scanning Hub', desc: 'Batch uploads & attendance', email: 'hub1@ssrb.gov.in', pass: 'hub123' },
    { label: 'Department 1', desc: 'Merit list & signed webhooks', email: 'dept1@ssrb.gov.in', pass: 'dept123' },
  ];

  const renderStructuredView = () => {
    if (!lastResult?.data || typeof lastResult.data !== 'object') return null;
    const d = lastResult.data;

    if (Array.isArray(d.centres)) {
      return (
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Centre</th>
                <th>District</th>
                <th>Status</th>
                <th>S1 / S2 / S3</th>
                <th>GF Seats</th>
              </tr>
            </thead>
            <tbody>
              {d.centres.map((c: any) => (
                <tr key={c.id}>
                  <td><strong>{c.name}</strong><br /><span className="mono" style={{ fontSize: 11, color: '#64748b' }}>{c.id}</span></td>
                  <td>{c.district}</td>
                  <td>
                    <span className={`badge ${c.isCancelled ? 'badge-red' : 'badge-green'}`}>
                      {c.isCancelled ? 'Cancelled' : 'Active'}
                    </span>
                  </td>
                  <td className="mono">
                    {c.occupancyByShift?.[1] ?? 0}/{c.totalSeats} · {c.occupancyByShift?.[2] ?? 0}/{c.totalSeats} · {c.occupancyByShift?.[3] ?? 0}/{c.totalSeats}
                  </td>
                  <td>{c.groundFloorSeats}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      );
    }

    if (Array.isArray(d.meritList)) {
      return (
        <div>
          <div className="stat-grid" style={{ marginTop: 12 }}>
            <div className="stat-box"><small>Revision</small><strong>v{d.currentRevision}</strong></div>
            <div className="stat-box"><small>Ranked Candidates</small><strong>{d.meritList.length}</strong></div>
          </div>
          <div className="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>Rank</th>
                  <th>Candidate</th>
                  <th>Norm. Marks</th>
                  <th>Raw</th>
                  <th>Department</th>
                </tr>
              </thead>
              <tbody>
                {d.meritList.slice(0, 15).map((m: any) => (
                  <tr key={m.candidateId}>
                    <td><strong>#{m.rank}</strong></td>
                    <td className="mono">{m.candidateId}</td>
                    <td><strong>{m.normalisedMarks}</strong></td>
                    <td>{m.rawMarks}</td>
                    <td>{m.postName || <span style={{ color: '#94a3b8' }}>Unselected</span>}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      );
    }

    if (Array.isArray(d.events)) {
      return (
        <div style={{ marginTop: 14 }}>
          {d.events.slice(0, 15).map((ev: any, idx: number) => (
            <div className="timeline-item" key={ev.id ?? idx}>
              <div style={{ display: 'flex', gap: 8, alignItems: 'center', flexWrap: 'wrap' }}>
                <span className="badge badge-blue">{ev.service}</span>
                <strong>{ev.eventType}</strong>
                <span className="mono" style={{ fontSize: 11, color: '#64748b' }}>{ev.correlationId?.slice(0, 12)}</span>
              </div>
              <div style={{ color: '#334155', marginTop: 2 }}>{ev.message}</div>
            </div>
          ))}
        </div>
      );
    }

    if (d.admitCard) {
      return (
        <div className="stat-grid" style={{ marginTop: 14 }}>
          <div className="stat-box"><small>Status</small><strong>{d.status}</strong></div>
          <div className="stat-box"><small>Centre</small><strong>{d.admitCard.centreId}</strong></div>
          <div className="stat-box"><small>Shift / Seat</small><strong>S{d.admitCard.shiftId} · {d.admitCard.seatNumber}</strong></div>
          <div className="stat-box"><small>Card / Photo</small><strong>v{d.admitCard.version} / v{d.admitCard.photoVersion}</strong></div>
        </div>
      );
    }

    return null;
  };

  return (
    <div className="app-shell">
      <header className="topbar">
        <div className="brand">
          <div className="brand-mark">PH</div>
          <div>
            <h1>ParikshaHub</h1>
            <p>Saptagiri State Recruitment Board · Event-Driven Exam Platform</p>
          </div>
        </div>
        {user && (
          <div className="user-bar">
            <span className="badge badge-dark">{user.role}</span>
            <span style={{ fontSize: 13 }}>{user.email}</span>
            <button className="btn btn-sm" onClick={() => { setToken(''); setUser(null); setLastResult(null); }}>
              Logout
            </button>
          </div>
        )}
      </header>

      <main className="container">
        {!user ? (
          <div className="login-wrap card">
            <h2 className="card-title">Sign in to ParikshaHub</h2>
            <p className="card-sub">Select a demo role below for instant access, or sign in with your credentials.</p>

            <div className="role-grid">
              {demoLogins.map((d) => (
                <button key={d.email} className="role-btn" disabled={loading} onClick={() => login(d.email, d.pass)}>
                  <strong>{d.label}</strong>
                  <span>{d.desc}</span>
                </button>
              ))}
            </div>

            <hr className="divider" />

            <div className="input-row">
              <input className="input" value={email} onChange={(e) => setEmail(e.target.value)} placeholder="Email" />
              <input className="input" type="password" value={password} onChange={(e) => setPassword(e.target.value)} placeholder="Password" />
              <button className="btn btn-primary" disabled={loading} onClick={() => login(email, password)}>
                {loading ? 'Signing in...' : 'Sign In'}
              </button>
            </div>
          </div>
        ) : (
          <div className="main-grid">
            <section className="card">
              <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: 12 }}>
                <div>
                  <h2 className="card-title">Control Workspace</h2>
                  <p className="card-sub" style={{ marginBottom: 0 }}>Role-authorized operations & live state</p>
                </div>
                {loading && <span className="badge badge-amber">Processing...</span>}
              </div>

              {user.role === 'admin' && (
                <>
                  <div className="btn-grid">
                    <button className="btn" onClick={() => apiCall('/centres')}>View Centres & Occupancy</button>
                    <button className="btn btn-primary" onClick={() => apiCall('/allocations/run', 'POST', { enqueueAdmitCards: true })}>
                      Run Deterministic Allocation
                    </button>
                    <button className="btn btn-danger" onClick={() => apiCall('/centres/centre-1-1/cancel', 'POST')}>
                      Cancel Centre-1-1
                    </button>
                    <button className="btn" onClick={() => apiCall('/answer-keys/revise', 'POST', { shiftId: 1, changes: { '1': ['A', 'B'] }, droppedQuestions: [2], isFinal: true })}>
                      Revise Shift 1 Key & Refund
                    </button>
                    <button className="btn" onClick={() => apiCall('/normalisation/compute', 'POST')}>
                      Compute Normalisation
                    </button>
                    <button className="btn btn-primary" onClick={() => apiCall('/results/publish', 'POST', { reason: 'INITIAL_PUBLICATION', force: true })}>
                      Publish Results Revision
                    </button>
                    <button className="btn" onClick={() => apiCall('/results/rebuild', 'POST')}>
                      Rebuild Merit List (Scen 18)
                    </button>
                    <button className="btn" onClick={() => apiCall('/merit')}>View Merit List</button>
                    <button className="btn" onClick={() => apiCall('/sim/config')}>Simulator Fault Config</button>
                  </div>

                  <hr className="divider" />
                  <h3 className="card-title" style={{ fontSize: 14 }}>SystemClock Control (Timed Publication)</h3>
                  <div className="input-row" style={{ marginTop: 8 }}>
                    <input className="input" value={simClockInput} onChange={(e) => setSimClockInput(e.target.value)} placeholder="ISO Time (blank to reset to real time)" />
                    <button className="btn btn-sm" onClick={() => apiCall('/system/clock', 'POST', { isoTime: simClockInput || null })}>Set Clock</button>
                  </div>
                </>
              )}

              {(user.role === 'candidate' || user.role === 'helpdesk') && (
                <>
                  <div className="input-row" style={{ marginBottom: 12 }}>
                    <input className="input" value={candIdInput} onChange={(e) => setCandIdInput(e.target.value)} placeholder="Candidate ID (e.g. cand-1)" />
                  </div>
                  <div className="btn-grid">
                    <button className="btn" onClick={() => apiCall(`/candidates/${candIdInput}`)}>Profile & Fee Ledger</button>
                    <button className="btn btn-primary" onClick={() => apiCall(`/candidates/${candIdInput}/photo`, 'PUT', { photoKey: `photos/${candIdInput}-new.png` })}>
                      Update Photo (Priority Card)
                    </button>
                    <button className="btn" onClick={() => apiCall(`/admit-cards/${candIdInput}`)}>Admit Card Status</button>
                    <button className="btn" onClick={() => apiCall(`/scores/${candIdInput}`)}>Score & Traceability</button>
                    <button className="btn btn-primary" onClick={() => apiCall(`/results/${candIdInput}`)}>Lookup Published Result</button>
                  </div>
                </>
              )}

              {user.role === 'reviewer' && (
                <div className="btn-grid">
                  <button className="btn btn-primary" onClick={() => apiCall('/review-queue')}>Load Unreadable Sheets Queue</button>
                </div>
              )}

              {user.role === 'hub' && (
                <div className="btn-grid">
                  <button className="btn btn-primary" onClick={() => apiCall('/sheets/stats')}>View Sheet Ingestion Stats</button>
                </div>
              )}

              {user.role === 'department' && (
                <div className="btn-grid">
                  <button className="btn btn-primary" onClick={() => apiCall('/merit')}>View Published Merit List</button>
                  <button className="btn" onClick={() => apiCall(`/sim/department/${user.departmentId || 'dept-1'}/received`)}>
                    View Signed Webhooks
                  </button>
                </div>
              )}

              <hr className="divider" />

              <h3 className="card-title" style={{ fontSize: 14 }}>Public QR Verification & Traceability</h3>
              <div className="input-row" style={{ marginTop: 8 }}>
                <input className="input mono" value={qrInput} onChange={(e) => setQrInput(e.target.value)} placeholder="Paste Admit Card QR Token..." />
                <button className="btn btn-sm" onClick={() => apiCall(`/qr/verify?token=${encodeURIComponent(qrInput)}`)}>Verify QR</button>
              </div>
              {user.role === 'admin' && (
                <div className="input-row" style={{ marginTop: 8 }}>
                  <input className="input mono" value={corrIdInput} onChange={(e) => setCorrIdInput(e.target.value)} placeholder="Correlation ID (or blank for recent traces)" />
                  <button className="btn btn-sm" onClick={() => apiCall(corrIdInput ? `/traces/${corrIdInput}` : '/traces')}>View Traces</button>
                </div>
              )}

              {renderStructuredView()}
            </section>

            <section className="console-box">
              <div className="console-head">
                <div>
                  <strong style={{ fontSize: 14 }}>API Inspector</strong>
                  {lastResult && (
                    <span className="mono" style={{ fontSize: 11, color: '#94a3b8', marginLeft: 10 }}>
                      {lastResult.endpoint}
                    </span>
                  )}
                </div>
                {lastResult && (
                  <span className={`badge ${lastResult.status < 300 ? 'badge-green' : lastResult.status < 500 ? 'badge-amber' : 'badge-red'}`}>
                    HTTP {lastResult.status}
                  </span>
                )}
              </div>
              <pre className="console-pre mono">
                {lastResult ? JSON.stringify(lastResult.data, null, 2) : 'Run any operation on the left to inspect the live response...'}
              </pre>
            </section>
          </div>
        )}
      </main>
    </div>
  );
}
