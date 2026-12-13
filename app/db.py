import os
from sqlalchemy import create_engine, inspect, text

URL = os.getenv("DATABASE_URL", "sqlite:///./nimbus.db")
engine = create_engine(URL, pool_pre_ping=True, connect_args={"check_same_thread": False} if URL.startswith("sqlite") else {})

def init_db():
    with engine.begin() as c:
        c.execute(text("""CREATE TABLE IF NOT EXISTS documents (
            document_id TEXT NOT NULL, version INTEGER NOT NULL, title TEXT NOT NULL, body TEXT NOT NULL,
            scope TEXT NOT NULL, tenant_id TEXT, status TEXT NOT NULL, PRIMARY KEY(document_id,version))"""))
        c.execute(text("""CREATE TABLE IF NOT EXISTS document_chunks (
            document_id TEXT NOT NULL, version INTEGER NOT NULL, chunk_id INTEGER NOT NULL, scope TEXT NOT NULL,
            tenant_id TEXT, body TEXT NOT NULL, embedding TEXT NOT NULL,
            PRIMARY KEY(document_id,version,chunk_id))"""))
        c.execute(text("""CREATE TABLE IF NOT EXISTS memories (
            owner TEXT NOT NULL, memory_key TEXT NOT NULL, value TEXT NOT NULL, version INTEGER NOT NULL,
            deleted INTEGER NOT NULL DEFAULT 0, embedding TEXT, updated_at TEXT DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY(owner,memory_key))"""))
        c.execute(text("""CREATE TABLE IF NOT EXISTS turns (
            user_id TEXT NOT NULL, session_id TEXT NOT NULL, turn_no INTEGER NOT NULL,
            role TEXT NOT NULL, content TEXT NOT NULL, status TEXT NOT NULL, request_id TEXT,
            PRIMARY KEY(user_id,session_id,turn_no))"""))
        c.execute(text("""CREATE TABLE IF NOT EXISTS proposals (
            proposal_id TEXT PRIMARY KEY, user_id TEXT NOT NULL, session_id TEXT NOT NULL,
            subject TEXT NOT NULL, description TEXT NOT NULL, digest TEXT NOT NULL,
            status TEXT NOT NULL, ticket_id TEXT, created_at TEXT DEFAULT CURRENT_TIMESTAMP)"""))
        c.execute(text("""CREATE TABLE IF NOT EXISTS traces (
            request_id TEXT PRIMARY KEY, user_id TEXT NOT NULL, session_id TEXT NOT NULL,
            state TEXT NOT NULL, config_version TEXT NOT NULL, events TEXT NOT NULL,
            started_at REAL NOT NULL, first_text_at REAL, finished_at REAL, error TEXT)"""))
        c.execute(text("CREATE TABLE IF NOT EXISTS session_locks (session_id TEXT PRIMARY KEY, user_id TEXT NOT NULL, request_id TEXT NOT NULL, lock_until REAL NOT NULL)"))
        c.execute(text("""CREATE TABLE IF NOT EXISTS request_idempotency (
            user_id TEXT NOT NULL, idempotency_key TEXT NOT NULL, digest TEXT NOT NULL, request_id TEXT NOT NULL,
            status TEXT NOT NULL, reply TEXT, sources TEXT, PRIMARY KEY(user_id,idempotency_key))"""))
    if engine.dialect.name=="postgresql":
        with engine.begin() as c: c.execute(text("ALTER TABLE memories ADD COLUMN IF NOT EXISTS embedding TEXT"))
    elif "embedding" not in {x["name"] for x in inspect(engine).get_columns("memories")}:
        with engine.begin() as c: c.execute(text("ALTER TABLE memories ADD COLUMN embedding TEXT"))
