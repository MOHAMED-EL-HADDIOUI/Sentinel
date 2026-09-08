"use client";
import {useState} from "react";
const api = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8080";
export default function Remediations(){
  const [action, setAction] = useState("rollback_deployment");
  const [out, setOut] = useState<any>(null); const [err, setErr] = useState("");
  async function sim(){
    setErr(""); setOut(null);
    try{
      const r = await fetch(`${api}/v1/remediations/simulate`,{method:"POST",headers:{"Content-Type":"application/json"},
        body:JSON.stringify({incident_id:"INC-2026-000001",action,risk:"high"})});
      if(!r.ok) throw new Error(`gateway ${r.status}`);
      setOut(await r.json());
    }catch(e:any){ setErr("Remediation service unreachable. "+e.message); }
  }
  return(<main style={{padding:24}}><h1>Remediations</h1>
    <input value={action} onChange={e=>setAction(e.target.value)} aria-label="Action" style={{marginRight:8}}/>
    <button onClick={sim}>Simulate</button>
    {err&&<p role="alert">{err}</p>}
    {out&&(<><p>Risk {out.risk} · Blast radius {out.blast} · Approval {out.requires_approval?"required":"auto"}</p><pre>{JSON.stringify(out,null,2)}</pre></>)}
  </main>);
}
