"use client";
import useSWR from "swr";
const api = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8080";
const fet = (u:string)=>fetch(u).then(r=>r.json());
export default function Anomalies(){
  const {data} = useSWR(`${api}/v1/anomalies`,fet,{refreshInterval:5000});
  const items = data?.data || [];
  return(<main style={{padding:24}}><h1>Anomalies</h1>
    {items.length===0?<p role="status">No anomalies in window.</p>:
    <ul>{items.map((a:any,k:number)=>(<li key={k}>{a.service_id} · {a.metric} · score {a.score} — {a.explanation}</li>))}</ul>}
  </main>);
}
