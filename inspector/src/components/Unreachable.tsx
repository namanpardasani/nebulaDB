import { adminBase } from '../api/client'

/** Shown when the page could not reach the admin server even once (wrong address, or the database is not running). */
export function Unreachable() {
  const base = adminBase()
  return (
    <div role="alert" style={{ margin: 12, padding: '14px 18px', border: '1px solid var(--magma)', borderRadius: 'var(--r-panel)', background: 'var(--magma-soft)', fontFamily: 'var(--mono)', fontSize: 13, lineHeight: 1.7 }}>
      <b>Cannot reach the database at {base}.</b>
      <div>1. Is it running? Start it with <span className="mono">bin/nebuladb -dir ./data -supervise</span></div>
      <div>2. Different port? Open this page with <span className="mono">?admin=http://127.0.0.1:PORT</span> at the end of the address, using your server&apos;s admin port.</div>
    </div>
  )
}
