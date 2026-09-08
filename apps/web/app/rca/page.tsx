"use client";
import {useState} from "react";
const api = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8080";
export default function Rca(){
  const [iid, setIid] = useState("INC-2026-000001");
  const [out, setOut] = useState<any>(null); const [err, setErr] = useState("");
  async function run(){
    setErr(""); setOut(null);
    try{
      const r = await fetch(`${api}/v1/rca/analyze`,{method:"POST",headers:{"Content-Type":"application/json"},
        body:JSON.stringify({incident_id:iid,causal_chain:[],hypotheses:[{cause:"checkout-v2 deployment",temporal:0.9,dependency:0.8,blast:0.7,metric:0.9,trace:0.6,log:0.5,change:0.95,history:0.6,evidence:[]}]})});
      if(!r.ok) throw new Error(`gateway ${r.status}`);
      setOut(await r.json());
    }catch(e:any){ setErr("RCA service unreachable — start services or check gateway. "+e.message); }
  }
  return(<main style={{padding:24}}><h1>Root Cause</h1>
    <input value={iid} onChange={e=>setIid(e.target.value)} aria-label="Incident ID" style={{marginRight:8}}/>
    <button onClick={run}>Analyze</button>
    {err&&<p role="alert">{err}</p>}
    {out&&(<><h3>{out.probable_root_cause} ({((out.confidence||0)*100).toFixed(0)}%)</h3><pre>{JSON.stringify(out,null,2)}</pre></>)}
  </main>);
}
