"use client";
import useSWR from "swr";
const api = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8080";
const fet = (u:string)=>fetch(u).then(r=>r.json());
export default function Incidents(){
  const {data} = useSWR(`${api}/v1/incidents`,fet,{refreshInterval:3000});
  const items = data?.data || [];
  return(<main style={{padding:24}}><h1>Incidents</h1>
    {items.length===0?<p role="status">No active incidents. Healthy.</p>:
    items.map((i:any)=>(<div key={i.incident_id} style={{border:"1px solid #30363d",borderRadius:8,padding:16,margin:"12px 0",background:"#11161f"}}>
      <b>{i.incident_id}</b> — {i.title} · {i.severity} · {i.status} · confidence {((i.confidence||0)*100).toFixed(0)}%
      <div><a style={{color:"#58a6ff"}} href={`/incidents/${i.incident_id}`}>Open →</a></div>
    </div>))}
  </main>);
}
