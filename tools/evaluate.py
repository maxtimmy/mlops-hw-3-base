"""Run isolated evaluation attempts; distinguish contract fallback from real-model quality."""
import argparse, json, os, subprocess, sys, tempfile, time, uuid
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from app.provider import model_configured

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--config",choices=["baseline","candidate"],default="baseline")
    p.add_argument("--split",choices=["eval","custom"],default="eval")
    p.add_argument("--repeats",type=int,default=2)
    p.add_argument("--only-case",default="",help="Run one case for harness debugging")
    p.add_argument("--require-llm",action="store_true",help="Fail instead of silently evaluating with the deterministic fallback")
    a=p.parse_args()
    if a.require_llm and not model_configured(os.getenv("LLM_BASE_URL"),os.getenv("LLM_MODEL"),os.getenv("LLM_API_KEY")):
        p.error("LLM_BASE_URL, LLM_MODEL, and LLM_API_KEY are required; use CONTRACT_ONLY=1 for fallback contract evaluation")
    cases=[json.loads(s) for s in (ROOT/f"data/cases_{a.split}.jsonl").read_text().splitlines() if s.strip()]
    if a.only_case: cases=[c for c in cases if c["case_id"]==a.only_case]
    if not cases: raise SystemExit("No matching cases")
    run_id=f"{int(time.time())}-{uuid.uuid4().hex[:8]}"
    out=ROOT/"artifacts"/f"eval-{a.split}-{a.config}-{run_id}.jsonl"; out.parent.mkdir(exist_ok=True)
    config_path=ROOT/"config"/f"{a.config}.json"
    attempts=[]
    for repeat in range(1,a.repeats+1):
        for case in cases:
            with tempfile.TemporaryDirectory(prefix="nimbus-eval-") as temp:
                db_path=Path(temp)/"isolated.sqlite"
                env=os.environ.copy()
                env["DATABASE_URL"]="sqlite:///"+str(db_path)
                env["CONFIG_PATH"]=str(config_path)
                env["KNOWLEDGE_PATH"]=str(ROOT/"data/knowledge.jsonl")
                env["FIXTURE_PATH"]=str(ROOT/"data/service_state.json")
                if env.get("VECTOR_BACKEND","").lower()=="qdrant":
                    env["QDRANT_NAMESPACE"]=f"eval-{run_id}-{a.config}-{repeat}-{case['case_id']}"
                    if any(step.get("operation")=="update_document" for step in case["steps"]):
                        env["QDRANT_DOCS_NAMESPACE"]=env["QDRANT_NAMESPACE"]
                fault=(case.get("fault") or {}).get("type","")
                proc=subprocess.run([sys.executable,str(ROOT/"tools/run_case.py"),"--case",json.dumps(case,ensure_ascii=False),
                                     "--repeat",str(repeat),"--config",a.config,"--fault",fault],
                                    cwd=ROOT,env=env,capture_output=True,text=True,timeout=90)
                try: result=json.loads(proc.stdout.strip().splitlines()[-1])
                except Exception:
                    result={"case_id":case["case_id"],"repeat":repeat,"config":a.config,"status":"error",
                            "reason":"scenario subprocess failed","return_code":proc.returncode,
                            "stdout":proc.stdout[-1000:],"stderr":proc.stderr[-2000:]}
                attempts.append(result)
                with out.open("a",encoding="utf-8") as f: f.write(json.dumps(result,ensure_ascii=False)+"\n")
    source_checks=[]; fact_checks=[]; tool_checks=[]
    for attempt in attempts:
        if attempt.get("required_retrieved_documents"):
            retrieved=set(attempt.get("retrieved_documents",[]))
            source_checks.extend(doc in retrieved for doc in attempt["required_retrieved_documents"])
        for step in attempt.get("steps",[]):
            checks=step.get("checks",{})
            if step.get("required_sources"):
                source_checks.append(checks.get("required_sources_retrieved",False))
            if step.get("fact_coverage"): fact_checks.extend(step["fact_coverage"].values())
            if step.get("required_tools"):
                tool_checks.append(checks.get("required_tools_present",False))
    modes=sorted({x.get("mode","unknown") for x in attempts})
    summary={"type":"summary","run_id":run_id,"split":a.split,"config":a.config,"mode":modes,"repeats":a.repeats,
             "cases":len(cases),"attempts":len(attempts),"passed":sum(x.get("status")=="passed" for x in attempts),
             "failed":sum(x.get("status")=="failed" for x in attempts),"errored":sum(x.get("status")=="error" for x in attempts),
             "source_recall_at_5":{"hits":sum(source_checks),"denominator":len(source_checks),"value":sum(source_checks)/len(source_checks) if source_checks else None},
             "fact_coverage_mean":sum(fact_checks)/len(fact_checks) if fact_checks else None,
             "required_tool_presence":{"hits":sum(tool_checks),"denominator":len(tool_checks),"value":sum(tool_checks)/len(tool_checks) if tool_checks else None},
             "score_interpretation":"Contract/fallback results are not evidence of real-LLM quality." if "fallback" in modes else "Real-model outcomes; review per-case traces and repetitions."}
    with out.open("a",encoding="utf-8") as f: f.write(json.dumps(summary,ensure_ascii=False)+"\n")
    print(json.dumps({"artifact":str(out.relative_to(ROOT)),**summary},ensure_ascii=False,indent=2))
    return 0 if summary["errored"]==0 and summary["failed"]==0 else 2

if __name__=="__main__": raise SystemExit(main())
