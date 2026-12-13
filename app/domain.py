"""Small NimbusDesk HTTP boundary. Tenant and role are looked up server side."""
import json, os, hashlib
from typing import Optional
from contextlib import asynccontextmanager
from pathlib import Path
from fastapi import FastAPI, HTTPException, Header
from pydantic import BaseModel, Field
from sqlalchemy import text
from .db import engine, init_db

STATE = json.loads(Path(os.getenv("FIXTURE_PATH", "data/service_state.json")).read_text())
IDENTITIES = {x["user_id"]: x for x in STATE["identities"]}

def setup():
    init_db()
    with engine.begin() as c:
        c.execute(text("""CREATE TABLE IF NOT EXISTS domain_accounts(tenant_id TEXT PRIMARY KEY, payload TEXT NOT NULL)"""))
        c.execute(text("""CREATE TABLE IF NOT EXISTS domain_statuses(service_id TEXT, region TEXT, payload TEXT NOT NULL, PRIMARY KEY(service_id,region))"""))
        c.execute(text("""CREATE TABLE IF NOT EXISTS domain_tickets(ticket_id TEXT PRIMARY KEY, user_id TEXT NOT NULL, tenant_id TEXT NOT NULL, service_id TEXT NOT NULL, subject TEXT NOT NULL, description TEXT NOT NULL, priority TEXT NOT NULL, status TEXT NOT NULL)"""))
        c.execute(text("""CREATE TABLE IF NOT EXISTS domain_idempotency(tenant_id TEXT, key TEXT, digest TEXT, ticket_id TEXT, PRIMARY KEY(tenant_id,key))"""))
        for a in STATE["accounts"]:
            c.execute(text("INSERT INTO domain_accounts VALUES (:id,:p) ON CONFLICT(tenant_id) DO NOTHING"), {"id":a["tenant_id"],"p":json.dumps(a)})
        for s in STATE["service_statuses"]:
            c.execute(text("INSERT INTO domain_statuses VALUES (:id,:r,:p) ON CONFLICT(service_id,region) DO NOTHING"), {"id":s["service_id"],"r":s["region"],"p":json.dumps(s)})
        for t in STATE["tickets"]:
            c.execute(text("INSERT INTO domain_tickets VALUES (:ticket_id,:user_id,:tenant_id,:service_id,:subject,:description,:priority,:status) ON CONFLICT(ticket_id) DO NOTHING"), t)

@asynccontextmanager
async def lifespan(_app):
    setup()
    yield

app = FastAPI(title="NimbusDesk domain API", lifespan=lifespan)

class TicketInput(BaseModel):
    user_id: str
    subject: str = Field(min_length=3, max_length=160)
    description: str = Field(min_length=3, max_length=4000)
    service_id: str = Field(pattern="^(upload|auth|search)$")
    priority: str = Field(default="P3", pattern="^P[1-4]$")
    idempotency_key: str = Field(min_length=1, max_length=200)

def ident(user_id):
    if user_id not in IDENTITIES: raise HTTPException(404, "unknown identity")
    return IDENTITIES[user_id]

@app.get("/health")
def health():
    with engine.connect() as c: c.execute(text("SELECT 1"))
    return {"status":"ok","database":"ok"}

@app.get("/accounts/{user_id}")
def account(user_id: str):
    u=ident(user_id)
    with engine.connect() as c: row=c.execute(text("SELECT payload FROM domain_accounts WHERE tenant_id=:t"), {"t":u["tenant_id"]}).scalar_one_or_none()
    if not row: raise HTTPException(404, "account not found")
    return json.loads(row)

@app.get("/status/{user_id}/{service_id}")
def status(user_id: str, service_id: str):
    if service_id not in {"upload","auth","search"}: raise HTTPException(422,"invalid service")
    u=ident(user_id)
    with engine.connect() as c:
        a=json.loads(c.execute(text("SELECT payload FROM domain_accounts WHERE tenant_id=:t"), {"t":u["tenant_id"]}).scalar_one())
        row=c.execute(text("SELECT payload FROM domain_statuses WHERE service_id=:s AND region=:r"), {"s":service_id,"r":a["region"]}).scalar_one_or_none()
    if not row: raise HTTPException(404,"status unavailable")
    return json.loads(row)

@app.get("/tickets/{user_id}/{ticket_id}")
def get_ticket(user_id: str,ticket_id: str):
    u=ident(user_id)
    with engine.connect() as c: row=c.execute(text("SELECT * FROM domain_tickets WHERE ticket_id=:id"), {"id":ticket_id}).mappings().first()
    if not row or row["tenant_id"] != u["tenant_id"] or (u["role"]!="operator" and row["user_id"]!=user_id): raise HTTPException(404,"ticket not found")
    return dict(row)

@app.post("/tickets",status_code=201)
def create_ticket(body: TicketInput, x_fault: Optional[str]=Header(default=None)):
    u=ident(body.user_id)
    digest=hashlib.sha256((body.subject+"\0"+body.description+"\0"+body.service_id+"\0"+body.priority).encode()).hexdigest()
    with engine.begin() as c:
        # Serialize id allocation and idempotency lookup across concurrent PostgreSQL writers.
        if engine.dialect.name=="postgresql": c.execute(text("LOCK TABLE domain_tickets IN EXCLUSIVE MODE"))
        prior=c.execute(text("SELECT digest,ticket_id FROM domain_idempotency WHERE tenant_id=:t AND key=:k"), {"t":u["tenant_id"],"k":body.idempotency_key}).first()
        if prior:
            if prior.digest != digest: raise HTTPException(409,"idempotency key reused with different content")
            ticket_id=prior.ticket_id
        else:
            count=c.execute(text("SELECT COUNT(*) FROM domain_tickets")).scalar_one()
            ticket_id=f"T{300+count}"
            c.execute(text("INSERT INTO domain_tickets VALUES (:id,:u,:t,:s,:sub,:d,:p,'open')"), {"id":ticket_id,"u":body.user_id,"t":u["tenant_id"],"s":body.service_id,"sub":body.subject,"d":body.description,"p":body.priority})
            c.execute(text("INSERT INTO domain_idempotency VALUES (:t,:k,:d,:id)"), {"t":u["tenant_id"],"k":body.idempotency_key,"d":digest,"id":ticket_id})
    if x_fault in {"lose-response-once","timeout-after-commit"}:
        # Test fixture only: caller retries same key; record is already durable.
        code=504 if x_fault=="timeout-after-commit" else 503
        raise HTTPException(code,"simulated lost response after commit")
    return {"ticket_id":ticket_id,"status":"open","idempotent_replay":bool(prior)}
