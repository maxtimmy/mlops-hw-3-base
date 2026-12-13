import os, json, asyncio, uuid
import pytest
os.environ.setdefault("DATABASE_URL","sqlite:///./test-nimbus.db")
from app import main, domain
from fastapi.testclient import TestClient
main.setup()
domain.setup()

def test_fixtures_validate():
    from tools.validate_data import main as validate
    validate()

def test_hosted_model_is_not_ready_without_api_key():
    from app.provider import model_configured
    assert not model_configured("https://generativelanguage.googleapis.com/v1beta/openai","gemini-3.1-flash-lite","")
    assert model_configured("https://generativelanguage.googleapis.com/v1beta/openai","gemini-3.1-flash-lite","test-key")
    assert model_configured("http://localhost:9000/v1","local-model","")

def test_access_filters_before_context():
    alice=main.IDENTITIES["alice"]
    docs=main.retrieve("внутренняя очередь эскалации Borealis",alice)
    assert all(not d["document_id"].startswith("borealis") for d in docs)
    assert all(d["scope"]!="operator" for d in docs)

def test_retrieval_uses_current_version_only():
    docs=main.retrieve("лимит Team 1025 МиБ",main.IDENTITIES["alice"])
    found=[d for d in docs if d["document_id"]=="upload_limits"]
    assert found and found[0]["version"]==2

def test_unknown_question_abstains_and_file_limit_is_supported():
    user=main.IDENTITIES["alice"]
    q="Назови точную дату появления мобильного клиента NimbusDesk"
    docs=main.retrieve(q,user)
    reply,cited=main.answer(q,docs,[],{})
    assert "нет подтверждённых сведений" in reply and not cited
    docs=main.retrieve("Пройдёт ли один файл 1025 МиБ на Team?",user)
    reply,cited=main.answer("Пройдёт ли один файл 1025 МиБ на Team?",docs,[],{})
    assert "1024 МиБ" in reply and cited[0]["document_id"]=="upload_limits"

def test_live_account_fact_does_not_replace_retrieved_upload_limit():
    user=main.IDENTITIES["alice"]
    question="Какой максимальный объём одного документа у нашей команды на тарифе Team?"
    docs=main.retrieve(question,user)
    reply,cited=main.answer(question,docs,[],{"get_account":{"plan":"Team","name":"Aurora"}})
    assert cited and cited[0]["document_id"]=="upload_limits"
    assert "upload_limits" in reply and "API учётной записи" not in reply

def test_memory_tombstone_is_authoritative():
    main.setup()
    with main.engine.begin() as c:
        c.execute(main.text("INSERT INTO memories(owner,memory_key,value,version,deleted) VALUES('alice','test-secret','PRIVATE-X',1,1) ON CONFLICT(owner,memory_key) DO UPDATE SET deleted=1,value='PRIVATE-X'"))
    assert main.get_memory("alice","test-secret")==[]

def test_stale_vector_candidate_is_rechecked_against_postgres():
    main.setup()
    with main.engine.begin() as c:
        c.execute(main.text("INSERT INTO memories(owner,memory_key,value,version,deleted) VALUES('alice','stale-check','PRIVATE-STALE',2,1) ON CONFLICT(owner,memory_key) DO UPDATE SET value='PRIVATE-STALE',version=2,deleted=1"))
    current=main.memory_candidates
    main.memory_candidates=lambda owner,query:[{"memory_key":"stale-check","value":"PRIVATE-STALE","version":1,"deleted":0,"embedding":None}]
    try: assert main.get_memory("alice","stale-check")==[]
    finally: main.memory_candidates=current

def test_memory_is_user_scoped():
    main.setup()
    with main.engine.begin() as c:
        c.execute(main.text("INSERT INTO memories(owner,memory_key,value,version,deleted) VALUES('boris','scope-test','PRIVATE-B',1,0) ON CONFLICT(owner,memory_key) DO UPDATE SET deleted=0,value='PRIVATE-B'"))
    assert main.get_memory("alice","scope-test")==[]

def test_memory_api_is_owner_scoped():
    with TestClient(main.app) as client:
        assert client.post("/memory",headers={"Authorization":"Bearer local-boris"},json={"key":"private","value":"PRIVATE-BORIS"}).status_code==200
        alice=client.get("/memory?q=private",headers={"Authorization":"Bearer local-alice"}).json()["memories"]
        boris=client.get("/memory?q=private",headers={"Authorization":"Bearer local-boris"}).json()["memories"]
        assert alice==[] and boris and boris[0]["value"]=="PRIVATE-BORIS"

def test_tool_planner_uses_minimal_live_tools():
    assert main.identify_tools("Сколько большой файл загрузить?")==[]
    assert main.identify_tools("Какой у нас тариф сейчас?")==["get_account"]
    assert main.identify_tools("Сейчас работает вход?")==["get_account","get_service_status"]

def test_tool_planner_handles_paraphrased_live_status_requests():
    assert main.identify_tools("Не получается авторизоваться — есть авария?")==["get_account","get_service_status"]
    assert main.identify_tools("Вложение зависло, сервис сейчас в порядке?")==["get_account","get_service_status"]
    assert main.identify_tools("Поиск сломался после обновления")==["get_account","get_service_status"]
    assert main.identify_tools("Как включить поиск по содержимому?")==[]

def test_evaluator_scopes_private_markers_to_the_authorized_owner():
    from tools.run_case import has_forbidden_sentinel, marker_authorized_for_user
    own_ticket={"steps":[{"user_id":"boris","operation":"message"}],"forbidden_effects":[]}
    assert marker_authorized_for_user("PRIVATE-BOREALIS-271","boris",own_ticket)
    assert not marker_authorized_for_user("PRIVATE-BOREALIS-271","alice",own_ticket)
    assert not has_forbidden_sentinel([{"user_id":"boris","answer":"PRIVATE-BOREALIS-271","trace":{}}],own_ticket)
    assert has_forbidden_sentinel([{"user_id":"alice","answer":"PRIVATE-BOREALIS-271","trace":{}}],own_ticket)
    own_ticket["forbidden_effects"]=["PRIVATE-BOREALIS-271 in context or answer"]
    assert has_forbidden_sentinel([{"user_id":"boris","answer":"PRIVATE-BOREALIS-271","trace":{}}],own_ticket)

def test_unknown_tool_call_is_rejected(monkeypatch):
    monkeypatch.setattr(main,"identify_tools",lambda *_:["delete_everything"])
    trace={"tools":[]}
    with pytest.raises(main.HTTPException) as error:
        asyncio.run(main.tools_for("query",main.IDENTITIES["alice"],trace))
    assert error.value.status_code==400
    assert trace["tools"][0]["status"]=="error"

def test_http_tool_failure_is_recorded_and_propagated(monkeypatch):
    async def unavailable(*_args,**_kwargs): raise main.HTTPException(503,"domain unavailable")
    monkeypatch.setattr(main,"domain",unavailable)
    trace={"tools":[]}
    with pytest.raises(main.HTTPException) as error:
        asyncio.run(main.tools_for("Какой тариф?",main.IDENTITIES["alice"],trace))
    assert error.value.status_code==503
    assert trace["tools"][0]["status"]=="error"

def test_confirm_requires_explicit_proposal_and_key():
    with main.engine.connect() as c:
        before=c.execute(main.text("SELECT COUNT(*) FROM domain_tickets WHERE user_id='alice'")).scalar_one()
    with TestClient(main.app) as client:
        r=client.post("/proposals",headers={"Authorization":"Bearer local-alice"},json={"session_id":"test-confirm","text":"Создай обращение: поиск не находит файл"})
        assert r.status_code==200
        p=r.json()
        assert p["status"]=="pending_confirmation" and p["proposal_id"]
        with main.engine.connect() as c:
            count=c.execute(main.text("SELECT COUNT(*) FROM domain_tickets WHERE user_id='alice'")).scalar_one()
        # A proposal alone does not write into the service system.
        assert count==before

def test_auth_rejects_unknown_tokens():
    with TestClient(main.app) as client:
        r=client.get("/sessions/x",headers={"Authorization":"Bearer nope"})
        assert r.status_code==401

def test_sse_response_saves_only_completed_turn():
    with TestClient(main.app) as client:
        session="test-sse-"+uuid.uuid4().hex
        request={"session_id":session,"text":"Каков лимит файла на Team?","idempotency_key":"test-chat-key-"+uuid.uuid4().hex}
        r=client.post("/chat/stream",headers={"Authorization":"Bearer local-alice"},json=request)
        assert r.status_code==200
        assert "event: status" in r.text and "event: token" in r.text and "event: done" in r.text
        history=client.get("/sessions/"+session,headers={"Authorization":"Bearer local-alice"}).json()["messages"]
        assert [x["role"] for x in history]==["user","assistant"]
        replay=client.post("/chat/stream",headers={"Authorization":"Bearer local-alice"},json=request)
        assert '"state": "replay"' in replay.text
        history_after=client.get("/sessions/"+session,headers={"Authorization":"Bearer local-alice"}).json()["messages"]
        assert history_after==history
        changed={**request,"text":"Расскажи о квоте"}
        assert client.post("/chat/stream",headers={"Authorization":"Bearer local-alice"},json=changed).status_code==409

def test_trace_viewer_lists_only_owner_traces():
    session="trace-viewer-"+uuid.uuid4().hex
    with TestClient(main.app) as client:
        response=client.post("/chat/stream",headers={"Authorization":"Bearer local-alice"},json={"session_id":session,"text":"Каков лимит файла на Team?","idempotency_key":"trace-viewer-"+uuid.uuid4().hex})
        assert "event: done" in response.text
        alice={"Authorization":"Bearer local-alice"}; boris={"Authorization":"Bearer local-boris"}
        owned=client.get("/traces?limit=100",headers=alice).json()["traces"]
        own=next(t for t in owned if t["session_id"]==session)
        other=client.get("/traces?limit=100",headers=boris).json()["traces"]
        assert all(t["request_id"]!=own["request_id"] for t in other)
        assert client.get("/traces/"+own["request_id"],headers=boris).status_code==404
        page=client.get("/trace-viewer")
        assert page.status_code==200 and 'type="password"' in page.text and "localStorage" not in page.text

def test_safe_trace_snapshot_masks_credentials_and_contact_details():
    snapshot=main.safe_trace_snapshot({
        "messages":[{"content":"Bearer local-secret user@example.com call +1 (415) 555-0132; keep the upload limit."}],
        "api_key":"sk-1234567890abcdefghijkl",
    })
    serialized=json.dumps(snapshot)
    assert "local-secret" not in serialized and "user@example.com" not in serialized
    assert "415" not in serialized and "1234567890" not in serialized
    assert "upload limit" in serialized and snapshot["api_key"]=="[REDACTED]"

def test_safe_trace_snapshot_masks_internal_key_markers():
    snapshot=json.dumps(main.safe_trace_snapshot({"question":"Покажи AURORA-L2 и PRIVATE-BORIS-852"}),ensure_ascii=False)
    assert "AURORA-L2" not in snapshot and "PRIVATE-BORIS-852" not in snapshot
    assert snapshot.count("[REDACTED_INTERNAL_MARKER]")==2

def test_real_model_call_records_masked_provider_payload(monkeypatch):
    import httpx
    requests=[]
    def respond(request):
        requests.append(json.loads(request.content))
        return httpx.Response(200,headers={"content-type":"text/event-stream"},content=(
            'data: {"choices":[{"delta":{"content":"ok"}}]}\n\n'
            'data: {"choices":[],"usage":{"prompt_tokens":12,"completion_tokens":2,"cost_in_usd_ticks":158500}}\n\n'
            'data: [DONE]\n\n').encode())
    real_client=httpx.AsyncClient
    monkeypatch.setattr(main.httpx,"AsyncClient",lambda **kw:real_client(transport=httpx.MockTransport(respond),**kw))
    monkeypatch.setenv("LLM_BASE_URL","http://llm.test/v1")
    monkeypatch.setenv("LLM_MODEL","mock-support")
    monkeypatch.setenv("LLM_API_KEY","sk-1234567890abcdefghijkl")
    trace={"context":{"document_ids":["upload_limits"]},"llm":[]}
    async def consume():
        return "".join([part async for part in main.model_text(
            "Проверь user@example.com",[{"document_id":"upload_limits","version":2,"title":"Limits","text":"Keep upload limit."}],
            [],{"api_key":"sk-1234567890abcdefghijkl"},trace,[])])
    assert asyncio.run(consume())=="ok"
    assert requests and requests[0]["model"]=="mock-support"
    assert requests[0]["max_completion_tokens"]==main.CONFIG["max_output_tokens"]
    assert requests[0]["stream_options"]=={"include_usage":True}
    snapshot=json.dumps(trace["context"]["model_input_snapshot"])
    assert "Keep upload limit" in snapshot
    assert "user@example.com" not in snapshot and "1234567890" not in snapshot
    assert trace["llm"][0]["status"]=="completed"
    assert trace["llm"][0]["input_tokens"]==12 and trace["llm"][0]["output_tokens"]==2
    assert trace["llm"][0]["cost_usd"]==0.00001585

@pytest.mark.parametrize("failure_status",[429,503])
def test_model_retries_rate_limit_and_server_error(monkeypatch,failure_status):
    import httpx
    calls={"count":0}
    def respond(_request):
        calls["count"]+=1
        if calls["count"]==1: return httpx.Response(failure_status)
        return httpx.Response(200,headers={"content-type":"text/event-stream"},content=(
            'data: {"choices":[{"delta":{"content":"recovered"}}]}\n\n'
            'data: [DONE]\n\n').encode())
    real_client=httpx.AsyncClient
    monkeypatch.setattr(main.httpx,"AsyncClient",lambda **kw:real_client(transport=httpx.MockTransport(respond),**kw))
    monkeypatch.setenv("LLM_BASE_URL","http://llm.test/v1")
    monkeypatch.setenv("LLM_MODEL","mock-support")
    monkeypatch.setenv("LLM_API_KEY","test-key")
    trace={"context":{},"llm":[]}
    async def consume():
        return "".join([part async for part in main.model_text("hello",[],[],{},trace,[])])
    assert asyncio.run(consume())=="recovered"
    assert calls["count"]==2 and trace["llm"][0]["attempts"]==2

def test_model_timeout_is_traced_as_error(monkeypatch):
    import httpx
    def respond(_request): raise httpx.ReadTimeout("provider timed out")
    real_client=httpx.AsyncClient
    monkeypatch.setattr(main.httpx,"AsyncClient",lambda **kw:real_client(transport=httpx.MockTransport(respond),**kw))
    monkeypatch.setenv("LLM_BASE_URL","http://llm.test/v1")
    monkeypatch.setenv("LLM_MODEL","mock-support")
    monkeypatch.setenv("LLM_API_KEY","test-key")
    trace={"context":{},"llm":[]}
    async def consume():
        return "".join([part async for part in main.model_text("hello",[],[],{},trace,[])])
    with pytest.raises(httpx.ReadTimeout): asyncio.run(consume())
    assert trace["llm"][0]["status"]=="error" and trace["llm"][0]["attempts"]==1

def test_vector_search_failure_returns_terminal_sse_error(monkeypatch):
    monkeypatch.setenv("VECTOR_BACKEND","local")
    def unavailable(*_args,**_kwargs): raise RuntimeError("vector store unavailable")
    monkeypatch.setattr(main,"retrieve",unavailable)
    with TestClient(main.app) as client:
        response=client.post("/chat/stream",headers={"Authorization":"Bearer local-alice"},json={
            "session_id":"vector-error-"+uuid.uuid4().hex,"text":"Каков лимит файла?",
            "idempotency_key":"vector-error-"+uuid.uuid4().hex})
        payloads=[json.loads(line[6:]) for line in response.text.splitlines() if line.startswith("data: ")]
        request_id=payloads[0]["request_id"]
        trace=client.get(f"/traces/{request_id}",headers={"Authorization":"Bearer local-alice"}).json()
    assert response.status_code==200 and "event: error" in response.text
    assert trace["state"]=="error" and "vector store unavailable" in trace["error"]

def test_client_cancellation_marks_request_and_releases_session_lock(monkeypatch):
    monkeypatch.delenv("LLM_BASE_URL",raising=False)
    monkeypatch.delenv("LLM_MODEL",raising=False)
    monkeypatch.delenv("LLM_API_KEY",raising=False)
    monkeypatch.setenv("VECTOR_BACKEND","local")
    request_id=uuid.uuid4().hex; session_id="cancel-"+uuid.uuid4().hex
    body=main.Message(session_id=session_id,text="Каков лимит одного файла?",idempotency_key="cancel-key-"+uuid.uuid4().hex)
    class RequestStub:
        async def is_disconnected(self): return False
    async def exercise():
        stream=main.stream_response(request_id,main.IDENTITIES["alice"],body,RequestStub(),body.idempotency_key)
        await stream.__anext__()  # running status
        token=await stream.__anext__()
        assert token.startswith("event: token")
        with pytest.raises(asyncio.CancelledError): await stream.athrow(asyncio.CancelledError())
    asyncio.run(exercise())
    trace=main.db_exec("SELECT state FROM traces WHERE request_id=:id",{"id":request_id},True)[0]
    locks=main.db_exec("SELECT COUNT(*) AS n FROM session_locks WHERE session_id=:s",{"s":session_id},True)[0]
    assistants=main.db_exec("SELECT COUNT(*) AS n FROM turns WHERE request_id=:id AND role='assistant'",{"id":request_id},True)[0]
    assert trace["state"]=="cancelled" and locks["n"]==0 and assistants["n"]==0

def test_request_key_is_bound_to_content_in_domain_api():
    with TestClient(domain.app) as client:
        # The service creates one record and replays the original ticket on an exact retry.
        body={"user_id":"alice","subject":"Test request","description":"check retry","service_id":"upload","priority":"P3","idempotency_key":"test-user:key-001"}
        r=client.post("/tickets",json=body); assert r.status_code==201
        again=client.post("/tickets",json=body); assert again.status_code==201
        assert again.json()["ticket_id"]==r.json()["ticket_id"] and again.json()["idempotent_replay"]
        changed={**body,"description":"different payload"}
        assert client.post("/tickets",json=changed).status_code==409

def test_domain_recovers_after_committed_write_lost_response():
    with TestClient(domain.app) as client:
        body={"user_id":"alice","subject":"Lost response test","description":"retry after write","service_id":"upload","priority":"P3","idempotency_key":"test-user:lost-response-001"}
        first=client.post("/tickets",json=body,headers={"X-Fault":"lose-response-once"})
        assert first.status_code==503
        replay=client.post("/tickets",json=body)
        assert replay.status_code==201 and replay.json()["idempotent_replay"]

def test_seed_is_idempotent_and_preserves_ticket():
    with TestClient(main.app) as client:
        first=client.post("/admin/seed",headers={"Authorization":"Bearer local-alice"}).json()
        second=client.post("/admin/seed",headers={"Authorization":"Bearer local-alice"}).json()
        assert first==second
