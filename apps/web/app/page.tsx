"use client";
import useSWR from "swr";
const api = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8080";
const fet = (u:string)=>fetch(u).then(r=>r.json());
export default function Overview(){
  const {data:inc} = useSWR(`${api}/v1/incidents`,fet,{refreshInterval:3000});
  const {data:slo} = useSWR(`${api}/v1/slos`,fet);
  const items = inc?.data || [];
  return(<main style={{padding:24,maxWidth:1200,margin:"0 auto"}}>
    <h1>Sentinel — Global health: {items.length?"DEGRADED":"HEALTHY"}</h1>
    <p>{items.length} active incidents · {slo?.data?.length||0} SLOs tracked</p>
    {items.map((i:any)=>(<div key={i.incident_id} style={{border:"1px solid #30363d",borderRadius:8,padding:16,margin:"12px 0",background:"#11161f"}}>
      <b>{i.incident_id}</b> — {i.title} <span>confidence {(i.confidence*100).toFixed(0)}%</span>
      <div><a style={{color:"#58a6ff"}} href={`/incidents/${i.incident_id}`}>Open incident → timeline, evidence, causal graph, actions</a></div>
    </div>))}
    <nav style={{marginTop:24,display:"flex",gap:12,flexWrap:"wrap"}}>
      {(["incidents","topology","rca","investigator","remediations","slos","changes","policies","audit"] as string[]).map(p=>(<a key={p} style={{color:"#58a6ff"}} href={`/${p}`}>{p}</a>))}
    </nav>
  </main>);
}