"use client";
import useSWR from "swr";
const api = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8080";
export default function Inc({params}:{params:{id:string}}){
  const {data} = useSWR(`${api}/v1/incidents/${params.id}`,(u:string)=>fetch(u).then(r=>r.json()));
  if(!data) return <p>loading…</p>;
  return(<main style={{padding:24}}><h1>{data.incident_id} — {data.title}</h1>
    <p>Severity {data.severity} · Status {data.status} · Confidence {(data.confidence*100||0).toFixed(0)}%</p>
    <h3>Timeline</h3><ul>{(data.timeline||[]).map((t:any,k:number)=>(<li key={k}>{JSON.stringify(t)}</li>))}</ul>
    <h3>Evidence</h3><pre>{JSON.stringify(data.evidence||[],null,2)}</pre>
    <button onClick={async()=>{await fetch(`${api}/v1/query/clickhouse`,{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({query:"SELECT * FROM incidents WHERE tenant_id='default'"})});alert("guard-checked");}}>Simulate rollback</button>
  </main>);
}