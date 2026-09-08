"use client";
import {useState} from "react";
const api = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8080";
export default function Investigator(){
  const [q, setQ] = useState("Why is checkout slow?");
  const [out, setOut] = useState<any>(null); const [err, setErr] = useState("");
  async function ask(){
    setErr(""); setOut(null);
    try{
      const r = await fetch(`${api}/v1/investigate`,{method:"POST",headers:{"Content-Type":"application/json"},
        body:JSON.stringify({incident_id:"INC-adhoc",evidence:[{type:"log",finding:q}],suspect:"unknown"})});
      if(!r.ok) throw new Error(`gateway ${r.status}`);
      setOut(await r.json());
    }catch(e:any){ setErr("Investigation service unreachable. "+e.message); }
  }
  return(<main style={{padding:24}}><h1>AI Investigator</h1>
    <input value={q} onChange={e=>setQ(e.target.value)} aria-label="Question" style={{width:320,marginRight:8}}/>
    <button onClick={ask}>Ask</button>
    {err&&<p role="alert">{err}</p>}
    {out&&<pre>{JSON.stringify(out,null,2)}</pre>}
  </main>);
}
