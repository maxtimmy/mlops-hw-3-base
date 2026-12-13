import argparse, asyncio, json, os, statistics, time, uuid
from pathlib import Path
import httpx

async def run_one(client,sem,index):
    async with sem:
        start=time.perf_counter(); first=None; status="error"; http_status=None; error=None
        try:
            async with client.stream("POST","http://localhost:8000/chat/stream",headers={"Authorization":"Bearer local-alice"},json={"session_id":f"load-{uuid.uuid4()}","text":["Каков лимит файла на Team?","Какой сейчас статус загрузки?","Нужен ли root для Linux клиента?"][index%3]}) as r:
                http_status=r.status_code
                async for line in r.aiter_lines():
                    if line.startswith("event: token") and first is None: first=time.perf_counter()
                    if line.startswith("event: done"): status="success"
                    if line.startswith("event: error"): status="error"
        except Exception as e: status="error"; error=str(e)[:200]
        end=time.perf_counter(); return {"status":status,"http_status":http_status,"error":error,"ttft_s":first-start if first else None,"duration_s":end-start}

async def main_async(a):
    results=[]
    async with httpx.AsyncClient(timeout=45) as c:
        healthy=False
        for _ in range(40):
            try:
                r=await c.get("http://localhost:8000/health")
            except Exception: pass
            else:
                if r.status_code==200 and r.json().get("database")=="ok" and r.json().get("domain_api")=="ok":
                    health=r.json()
                    if a.require_llm and not health.get("model_configured"):
                        raise RuntimeError("LLM_BASE_URL and LLM_MODEL are required; use CONTRACT_ONLY=1 for fallback load measurement")
                    healthy=True; break
            await asyncio.sleep(.5)
        if not healthy: raise RuntimeError("app health check did not pass within 20 seconds")
        for level in [a.concurrency]:
            sem=asyncio.Semaphore(level)
            # Separate 3-request warm-up, excluded from sample.
            await asyncio.gather(*(run_one(c,sem,i) for i in range(3)))
            wall_start=time.perf_counter()
            rows=await asyncio.gather(*(run_one(c,sem,i) for i in range(30)))
            wall_elapsed=time.perf_counter()-wall_start
            good=[x for x in rows if x["status"]=="success"]
            ttfts=sorted(x["ttft_s"] for x in good if x["ttft_s"] is not None)
            durations=sorted(x["duration_s"] for x in rows)
            def percentile(xs,p): return xs[min(len(xs)-1,max(0,int(__import__('math').ceil(p*len(xs))-1)))] if xs else None
            results.append({"concurrency":level,"requests":len(rows),"successes":len(good),"errors":len(rows)-len(good),"ttft_p50_s":percentile(ttfts,.5),"ttft_p95_s":percentile(ttfts,.95),"duration_p50_s":percentile(durations,.5),"duration_p95_s":percentile(durations,.95),"throughput_rps":len(rows)/wall_elapsed if wall_elapsed else 0,"wall_elapsed_s":wall_elapsed,"samples":rows})
    path=Path("artifacts")/f"load-{a.config}-{int(time.time())}.json"; path.parent.mkdir(exist_ok=True); path.write_text(json.dumps({"config":a.config,"results":results},indent=2))
    print(path)

if __name__=="__main__":
    p=argparse.ArgumentParser(); p.add_argument("--config",default="baseline"); p.add_argument("--concurrency",type=int,choices=[1,4,8],default=4); p.add_argument("--require-llm",action="store_true"); args=p.parse_args(); asyncio.run(main_async(args))
