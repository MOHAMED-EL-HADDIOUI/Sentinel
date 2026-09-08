"use client";
import useSWR from "swr";
const api = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8080";
const fet = (u:string)=>fetch(u).then(r=>r.json());
export default function Slos(){
  const {data} = useSWR(`${api}/v1/slos`,fet,{refreshInterval:5000});
  const rows = data?.data || [];
  return(<main style={{padding:24}}><h1>SLOs</h1>
    {rows.length===0?<p role="status">No SLOs reporting yet.</p>:
    <table><thead><tr><th>Name</th><th>SLI</th><th>Target</th><th>Burn</th><th>Budget left</th></tr></thead>
    <tbody>{rows.map((s:any)=>(<tr key={s.name}><td>{s.name}</td><td>{s.sli}</td><td>{s.target}</td><td>{s.burn_rate}</td><td>{(s.budget_remaining*100).toFixed(0)}%</td></tr>))}</tbody></table>}
  </main>);
}
