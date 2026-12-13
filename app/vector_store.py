"""Qdrant collections backed by local multilingual FastEmbed vectors."""
import hashlib
import os
import uuid
from functools import lru_cache

MODEL_NAME = os.getenv("EMBEDDING_MODEL", "sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2")
DOCS = "nimbus_documents"
MEMORIES = "nimbus_memories"


def collection(base):
    namespace=os.getenv("QDRANT_DOCS_NAMESPACE" if base==DOCS else "QDRANT_NAMESPACE", "").strip().replace("-", "_")
    return f"{base}_{namespace}" if namespace else base


def enabled():
    return os.getenv("VECTOR_BACKEND", "local").lower() == "qdrant"


@lru_cache(maxsize=1)
def client():
    if not enabled():
        raise RuntimeError("Qdrant backend is not enabled")
    from qdrant_client import QdrantClient
    return QdrantClient(url=os.getenv("QDRANT_URL", "http://qdrant:6333"), timeout=10)


@lru_cache(maxsize=1)
def embedder():
    from fastembed import TextEmbedding
    return TextEmbedding(model_name=MODEL_NAME)


def embed_many(texts):
    return [v.tolist() for v in embedder().embed(texts)]


def _ensure(name):
    from qdrant_client.models import Distance, VectorParams, PayloadSchemaType
    name=collection(name)
    c = client()
    if not c.collection_exists(name):
        c.create_collection(collection_name=name, vectors_config=VectorParams(size=c.get_embedding_size(MODEL_NAME), distance=Distance.COSINE))
    if name == DOCS:
        fields = ("scope", "tenant_id", "status", "document_id", "version", "fixture_set")
    else:
        fields = ("owner", "memory_key", "version")
    for field in fields:
        try:
            schema=PayloadSchemaType.INTEGER if field=="version" else PayloadSchemaType.KEYWORD
            c.create_payload_index(collection_name=name, field_name=field, field_schema=schema, wait=True)
        except Exception as exc:
            # Index creation is idempotent; fail startup for errors other than an existing index.
            if "already exists" not in str(exc).lower():
                raise


def sync_documents(rows):
    """Idempotently replace the fixture-owned document index from PostgreSQL chunks."""
    from qdrant_client.models import PointStruct, PointIdsList
    name=collection(DOCS)
    _ensure(DOCS)
    c = client()
    existing={}
    offset=None
    while True:
        points_page,offset=c.scroll(collection_name=name,limit=256,offset=offset,with_payload=True,with_vectors=False)
        for point in points_page:
            if point.payload and point.payload.get("fixture_set")=="knowledge":
                existing[str(point.id)]=point.payload
        if offset is None: break
    expected={}
    for row in rows:
        key=f"{row['document_id']}:{row['version']}:{row['chunk_id']}"
        point_id=str(uuid.uuid5(uuid.NAMESPACE_URL, "nimbus:"+key))
        payload={
            "fixture_set":"knowledge", "document_id":row["document_id"], "version":row["version"],
            "chunk_id":row["chunk_id"], "scope":row["scope"], "tenant_id":row["tenant_id"],
            "status":row["status"], "title":row["title"], "body":row["body"],
            "text_hash":hashlib.sha256(row["body"].encode()).hexdigest()
        }
        expected[point_id]=payload
    stale=set(existing)-set(expected)
    if stale:
        c.delete(collection_name=name,points_selector=PointIdsList(points=list(stale)),wait=True)
    changed=[]
    for row in rows:
        point_id=str(uuid.uuid5(uuid.NAMESPACE_URL,"nimbus:"+f"{row['document_id']}:{row['version']}:{row['chunk_id']}"))
        payload=expected[point_id]
        if existing.get(point_id)!=payload:
            changed.append((row,point_id,payload))
    if changed:
        vectors=embed_many([row["body"] for row,_,_ in changed])
        c.upload_points(collection_name=name,points=[PointStruct(id=pid,vector=vector,payload=payload) for (_,pid,payload),vector in zip(changed,vectors)],wait=True)


def sync_memories(rows):
    """Rebuild user memory vectors from live PostgreSQL rows; tombstones stay out."""
    from qdrant_client.models import Filter, FieldCondition, MatchValue, FilterSelector, PointStruct
    name=collection(MEMORIES)
    _ensure(MEMORIES)
    c=client()
    c.delete(collection_name=name, points_selector=FilterSelector(filter=Filter(must=[FieldCondition(key="source", match=MatchValue(value="postgres_memory"))])), wait=True)
    if not rows:
        return
    vectors=embed_many([r["memory_key"]+" "+r["value"] for r in rows])
    points=[]
    for row,vector in zip(rows,vectors):
        point_id=str(uuid.uuid5(uuid.NAMESPACE_URL, f"nimbus-memory:{row['owner']}:{row['memory_key']}"))
        points.append(PointStruct(id=point_id,vector=vector,payload={"source":"postgres_memory","owner":row["owner"],"memory_key":row["memory_key"],"value":row["value"],"version":row["version"]}))
    c.upload_points(collection_name=name,points=points,wait=True)


def search_documents(query, user, limit=20):
    from qdrant_client.models import Filter, FieldCondition, MatchValue
    authorized = [Filter(must=[FieldCondition(key="scope", match=MatchValue(value="public"))])]
    authorized.append(Filter(must=[FieldCondition(key="scope", match=MatchValue(value="tenant")), FieldCondition(key="tenant_id", match=MatchValue(value=user["tenant_id"]))]))
    if user["role"] == "operator":
        authorized.append(Filter(must=[FieldCondition(key="scope", match=MatchValue(value="operator")), FieldCondition(key="tenant_id", match=MatchValue(value=user["tenant_id"]))]))
    query_filter=Filter(must=[FieldCondition(key="status", match=MatchValue(value="current"))], should=authorized)
    vector=embed_many([query])[0]
    result=client().query_points(collection_name=collection(DOCS), query=vector, query_filter=query_filter, limit=limit, with_payload=True)
    return [(point.score, point.payload) for point in result.points]


def upsert_memory(owner, key, value, version):
    from qdrant_client.models import PointStruct
    _ensure(MEMORIES)
    vector=embed_many([key+" "+value])[0]
    point_id=str(uuid.uuid5(uuid.NAMESPACE_URL, f"nimbus-memory:{owner}:{key}"))
    client().upsert(collection_name=collection(MEMORIES), points=[PointStruct(id=point_id, vector=vector, payload={"source":"postgres_memory","owner":owner,"memory_key":key,"value":value,"version":version})], wait=True)


def search_memories(owner, query, limit=20):
    from qdrant_client.models import Filter, FieldCondition, MatchValue
    vector=embed_many([query or "личная память пользователя"])[0]
    result=client().query_points(collection_name=collection(MEMORIES), query=vector, query_filter=Filter(must=[FieldCondition(key="owner", match=MatchValue(value=owner))]), limit=limit, with_payload=True)
    return [{"memory_key":p.payload["memory_key"],"value":p.payload["value"],"version":p.payload["version"],"deleted":0,"embedding":None} for p in result.points]


def drop_namespace():
    """Remove only evaluator-owned collections; live runtime collections stay intact."""
    if not (os.getenv("QDRANT_NAMESPACE", "").strip() or os.getenv("QDRANT_DOCS_NAMESPACE", "").strip()):
        return
    c=client()
    for base in (DOCS,MEMORIES):
        name=collection(base)
        if os.getenv("QDRANT_DOCS_NAMESPACE" if base==DOCS else "QDRANT_NAMESPACE", "").strip() and c.collection_exists(name):
            c.delete_collection(name)
