"use client";
import useSWR from "swr";
const api = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8080";
const fet = (u:string)=>fetch(u).then(r=>r.json());
export default function Topology(){
  const {data} = useSWR(`${api}/v1/topology`,fet,{refreshInterval:5000});
  const nodes = data?.nodes || []; const edges = data?.edges || [];
  return(<main style={{padding:24}}><h1>Service Map</h1>
    {nodes.length===0?<p role="status">No services reporting yet — topology is discovered automatically from traces once collectors send data.</p>:
    <><h3>Nodes ({nodes.length})</h3><ul>{nodes.map((n:any)=>(<li key={n.id}>{n.id} — {n.health||"unknown"}</li>))}</ul>
    <h3>Edges ({edges.length})</h3><ul>{edges.map((e:any,k:number)=>(<li key={k}>{e.src} → {e.dst} · {e.rps} rps · {e.latency_ms}ms · err {e.err}</li>))}</ul></>}
  </main>);
}
