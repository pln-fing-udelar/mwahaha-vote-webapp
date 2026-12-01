import re
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import httpx2
import pytest
import sqlalchemy.ext.asyncio
from starlette.requests import Request

import mwahahavote.__main__ as main_mod
from mwahahavote import database
from mwahahavote.__main__ import (
    BattleId,
    CacheControlMiddleware,
    _decrypt_battle_token,
    _encrypt_as_battle_token,
    _generate_id,
    _get_battle_objects,
    _get_session_id,
    _lifespan,
    _passes_turnstile,
    _perturb_text,
    _perturb_url,
    _simplify_battle_object,
    app,
    fernet_cipher,
)
from mwahahavote.config import COMPETITIONS, get_web_competitions
from mwahahavote.database import Battle, Output, Prompt, System


def test_generate_id() -> None:
    session_id = _generate_id()
    assert len(session_id) == 16
    assert re.fullmatch(r"[0-9a-f]{16}", session_id)


def test_get_session_id() -> None:
    # Prolific query params take precedence
    scope_prolific: dict[str, Any] = {
        "type": "http",
        "query_string": b"PROLIFIC_PID=pid123&SESSION_ID=sess456",
        "headers": [(b"cookie", b"id=existingcookie")],
    }
    assert _get_session_id(Request(scope_prolific)) == "prolific-id-pid123-sess456"

    # Existing cookie used when not Prolific
    scope_cookie: dict[str, Any] = {
        "type": "http",
        "query_string": b"",
        "headers": [(b"cookie", b"id=mycookie12345678")],
    }
    assert _get_session_id(Request(scope_cookie)) == "mycookie12345678"

    # New ID generated when neither present
    scope_empty: dict[str, Any] = {
        "type": "http",
        "query_string": b"",
        "headers": [],
    }
    generated = _get_session_id(Request(scope_empty))
    assert len(generated) == 16


async def test_lifespan() -> None:
    mock_engine = MagicMock()

    @database.asynccontextmanager
    async def fake_create_engine() -> Any:
        yield mock_engine

    with patch("mwahahavote.database.create_engine", fake_create_engine):
        async with _lifespan(app) as state:
            assert state == {"database_engine": mock_engine}


async def test_cache_control_middleware_non_http() -> None:
    inner_app = AsyncMock()
    middleware = CacheControlMiddleware(inner_app)
    scope: dict[str, Any] = {"type": "lifespan"}
    receive = AsyncMock()
    send = AsyncMock()

    await middleware(scope, receive, send)
    inner_app.assert_awaited_once_with(scope, receive, send)


def test_encrypt_and_decrypt_battle_token() -> None:
    token = _encrypt_as_battle_token("en_1", "sys_a", "sys_b")
    decrypted = _decrypt_battle_token(token)
    assert decrypted == BattleId("en_1", "sys_a", "sys_b")

    # Tampered token
    with pytest.raises(ValueError, match="Invalid or tampered battle token"):
        _decrypt_battle_token("invalid-token-string")

    # Wrong number of parts
    bad_parts_token = fernet_cipher.encrypt(b"only_two|parts").decode("ascii")
    with pytest.raises(ValueError, match="Failed to decrypt battle token"):
        _decrypt_battle_token(bad_parts_token)

    # Empty ID in parts
    empty_id_token = fernet_cipher.encrypt(b"en_1||sys_b").decode("ascii")
    with pytest.raises(ValueError, match="Failed to decrypt battle token"):
        _decrypt_battle_token(empty_id_token)


def test_perturb_text() -> None:
    assert _perturb_text("") == ""

    sample = "Hello world. How are you! Good, thanks; yes: really? Sure. Next."
    # Force all perturbation branches (hash < rate) by mocking random.uniform to 1.0
    with patch("random.uniform", return_value=1.0):
        perturbed_high = _perturb_text(sample)
        assert "  " in perturbed_high
        assert ".H" in perturbed_high

    # Force non-perturbation branches (hash >= rate) by mocking random.uniform to 0.0
    with patch("random.uniform", return_value=0.0):
        perturbed_zero = _perturb_text(sample)
        assert perturbed_zero == sample


async def test_passes_turnstile(monkeypatch: pytest.MonkeyPatch) -> None:
    # Local development bypasses Turnstile
    monkeypatch.setattr(main_mod, "IS_LOCAL_DEVELOPMENT", True)
    assert await _passes_turnstile("") is True

    # Production checks
    monkeypatch.setattr(main_mod, "IS_LOCAL_DEVELOPMENT", False)

    # Missing secret key -> False
    monkeypatch.setattr(main_mod, "TURNSTILE_SECRET_KEY", "")
    assert await _passes_turnstile("some-token") is False

    # Missing token -> False
    monkeypatch.setattr(main_mod, "TURNSTILE_SECRET_KEY", "secret-key")
    assert await _passes_turnstile("") is False

    # Turnstile API returns success: True
    mock_response_ok = MagicMock()
    mock_response_ok.json.return_value = {"success": True}
    mock_client_ok = AsyncMock()
    mock_client_ok.post.return_value = mock_response_ok
    mock_client_ok.__aenter__.return_value = mock_client_ok

    with patch("httpx2.AsyncClient", return_value=mock_client_ok):
        assert await _passes_turnstile("valid-token") is True

    # Turnstile API returns success: False
    mock_response_fail = MagicMock()
    mock_response_fail.json.return_value = {"success": False}
    mock_client_fail = AsyncMock()
    mock_client_fail.post.return_value = mock_response_fail
    mock_client_fail.__aenter__.return_value = mock_client_fail

    with patch("httpx2.AsyncClient", return_value=mock_client_fail):
        assert await _passes_turnstile("invalid-token") is False

    # Turnstile API raises exception -> fails open (True)
    mock_client_err = AsyncMock()
    mock_client_err.post.side_effect = RuntimeError("Network error")
    mock_client_err.__aenter__.return_value = mock_client_err

    with patch("httpx2.AsyncClient", return_value=mock_client_err):
        assert await _passes_turnstile("token-on-error") is True


def test_simplify_battle_object() -> None:
    assert _perturb_url("") == ""
    assert re.fullmatch(r"https://example\.com/pic\.gif\?_=[0-9a-f]{16}", _perturb_url("https://example.com/pic.gif"))
    assert re.fullmatch(
        r"https://example\.com/pic\.gif\?v=1&_=[0-9a-f]{16}", _perturb_url("https://example.com/pic.gif?v=1")
    )

    prompt_with_text = Prompt(id="en_1", headline="Some news")
    battle = Battle(
        output_a=Output(prompt=prompt_with_text, system=System("sys_a"), text="Joke A"),
        output_b=Output(prompt=prompt_with_text, system=System("sys_b"), text="Joke B"),
    )
    simplified = _simplify_battle_object(battle)
    assert _decrypt_battle_token(simplified["token"]) == BattleId("en_1", "sys_a", "sys_b")
    assert simplified["prompt"] is not None
    assert simplified["prompt_image_url"] is None

    prompt_url_only = Prompt(id="img_1", url="https://example.com/pic.gif")
    battle_img = Battle(
        output_a=Output(prompt=prompt_url_only, system=System("sys_a"), text="Caption A"),
        output_b=Output(prompt=prompt_url_only, system=System("sys_b"), text="Caption B"),
    )
    simplified_img = _simplify_battle_object(battle_img)
    assert simplified_img["prompt"] is None
    assert simplified_img["prompt_image_url"] is not None
    assert re.fullmatch(r"https://example\.com/pic\.gif\?_=[0-9a-f]{16}", simplified_img["prompt_image_url"])


async def test_get_battle_objects(
    seeded_db_engine: sqlalchemy.ext.asyncio.AsyncEngine,
) -> None:
    prompt = Prompt(id="en_1", headline="News")
    sample_battle = Battle(
        output_a=Output(prompt=prompt, system=System("sys_a"), text="A"),
        output_b=Output(prompt=prompt, system=System("sys_b"), text="B"),
    )

    async def fake_unseen(*_args: Any, **_kwargs: Any) -> Any:
        yield sample_battle
        yield sample_battle

    with patch("mwahahavote.database.random_least_voted_unseen_battles", fake_unseen):
        results = [b async for b in _get_battle_objects(seeded_db_engine, 1, "sess_1", "t3", batch_size=2)]
        assert len(results) == 2


async def test_get_battle_objects_uses_required_system_ids(
    seeded_db_engine: sqlalchemy.ext.asyncio.AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(main_mod, "REQUIRED_SYSTEM_IDS", frozenset({"sys_c"}))
    battles = [
        b
        async for b in _get_battle_objects(
            seeded_db_engine,
            main_mod.WEB_COMPETITIONS[0].phase_id,
            "sess_1",
            main_mod.DEFAULT_TASK,
            batch_size=2,
        )
    ]
    assert len(battles) == 2
    for battle in battles:
        _, system_id_a, system_id_b = main_mod._decrypt_battle_token(battle["token"])
        assert "sys_c" in {system_id_a, system_id_b}


async def test_several_competitions(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(main_mod, "WEB_COMPETITIONS", get_web_competitions("mwahaha,haha"))

    request: Any = SimpleNamespace()  # Without `annotation`, it doesn't use the request.
    config = await main_mod.config_route(request)
    assert config["competition"] == "mwahaha,haha"
    assert [task["id"] for task in config["tasks"]] == ["a-en", "a-es", "a-zh", "b1", "b2", "t3"]
    assert config["default_task"] == "a-en"  # The first competition's.

    assert main_mod._normalize_task("t3") == "t3"
    assert main_mod._normalize_task("unknown") == "a-en"
    assert main_mod._task_competition("t3").phase_id == COMPETITIONS["haha"].phase_id
    assert main_mod._task_competition("a-es").phase_id == COMPETITIONS["mwahaha"].phase_id
    assert main_mod._phase_ids() == [COMPETITIONS["mwahaha"].phase_id, COMPETITIONS["haha"].phase_id]


async def test_config_lists_only_the_tasks_of_the_required_systems(
    db_engine: sqlalchemy.ext.asyncio.AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    phase = main_mod.WEB_COMPETITIONS[0].phase_id
    async with db_engine.begin() as conn:
        await conn.execute(
            sqlalchemy.sql.text(f"""
                INSERT INTO prompts (prompt_id, word1, word2, headline, url, prompt, task, phase_id) VALUES
                ('en_1', NULL, NULL, 'H1', NULL, NULL, 'a-en', {phase}),
                ('es_1', NULL, NULL, 'H2', NULL, NULL, 'a-es', {phase}),
                ('zh_1', NULL, NULL, 'H3', NULL, NULL, 'a-zh', {phase}),
                ('es_9', NULL, NULL, 'H4', NULL, NULL, 'a-es', {phase + 1})
            """)
        )
        await conn.execute(sqlalchemy.sql.text("INSERT INTO systems (system_id) VALUES ('old'), ('new'), ('other')"))
        await conn.execute(
            sqlalchemy.sql.text("""
                INSERT INTO outputs (prompt_id, system_id, text) VALUES
                ('en_1', 'old', 'A'), ('es_1', 'old', 'B'), ('zh_1', 'old', 'C'),
                ('es_1', 'new', 'D'), ('zh_1', 'new', 'E'),
                ('es_9', 'other', 'F')
            """)
        )
    request: Any = SimpleNamespace(state=SimpleNamespace(database_engine=db_engine))

    def task_ids(config: dict[str, Any]) -> list[str]:
        return [task["id"] for task in config["tasks"]]

    all_tasks = list(main_mod.WEB_COMPETITIONS[0].task_ids)

    monkeypatch.setattr(main_mod, "REQUIRED_SYSTEM_IDS", frozenset({"new"}))
    config = await main_mod.config_route(request, annotation=True)
    assert task_ids(config) == ["a-es", "a-zh"]
    assert config["default_task"] == "a-es"  # The default task (`a-en`) has no outputs from `new`.

    # The leaderboard still gets every task.
    config = await main_mod.config_route(request)
    assert task_ids(config) == all_tasks
    assert config["default_task"] == "a-en"

    # Outputs from another phase don't count.
    monkeypatch.setattr(main_mod, "REQUIRED_SYSTEM_IDS", frozenset({"other"}))
    config = await main_mod.config_route(request, annotation=True)
    assert task_ids(config) == []
    assert config["default_task"] == "a-en"

    monkeypatch.setattr(main_mod, "REQUIRED_SYSTEM_IDS", frozenset())
    assert task_ids(await main_mod.config_route(request, annotation=True)) == all_tasks

    assert await database.get_tasks_with_outputs_from_systems(db_engine, ()) == frozenset()

    # With several competitions, each task counts the outputs in its own competition's phase.
    haha_phase = COMPETITIONS["haha"].phase_id
    async with db_engine.begin() as conn:
        await conn.execute(
            sqlalchemy.sql.text(
                "INSERT INTO prompts (prompt_id, word1, word2, headline, url, prompt, task, phase_id)"
                f" VALUES ('t3_1', NULL, NULL, 'H5', NULL, NULL, 't3', {haha_phase})"
            )
        )
        await conn.execute(
            sqlalchemy.sql.text("INSERT INTO outputs (prompt_id, system_id, text) VALUES ('t3_1', 'new', 'G')")
        )
    monkeypatch.setattr(main_mod, "WEB_COMPETITIONS", get_web_competitions("mwahaha,haha"))
    monkeypatch.setattr(main_mod, "REQUIRED_SYSTEM_IDS", frozenset({"new"}))
    config = await main_mod.config_route(request, annotation=True)
    assert task_ids(config) == ["a-es", "a-zh", "t3"]
    assert config["default_task"] == "a-es"


async def test_routes_end_to_end(
    seeded_db_engine: sqlalchemy.ext.asyncio.AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(main_mod, "IS_LOCAL_DEVELOPMENT", True)

    # Inject seeded_db_engine into request.state via middleware wrapper
    async def inject_db(scope: Any, receive: Any, send: Any) -> None:
        scope.setdefault("state", {})["database_engine"] = seeded_db_engine
        await app(scope, receive, send)

    transport = httpx2.ASGITransport(app=inject_db)
    async with httpx2.AsyncClient(transport=transport, base_url="http://testserver") as client:
        # Test /healthz
        resp_healthz = await client.get("/healthz")
        assert resp_healthz.status_code == 200
        assert resp_healthz.json() == {"status": "ok"}

        # GET /battles with invalid task (falls back to 't3') and out-of-range batch_size (clamped to [1, 4])
        resp_battles_clamped = await client.get("/battles", params={"task": "invalid_task", "batch_size": "99"})
        assert resp_battles_clamped.status_code == 200
        assert len(resp_battles_clamped.json()) <= 4

        resp_battles_min = await client.get("/battles", params={"task": "invalid_task", "batch_size": "0"})
        assert resp_battles_min.status_code == 200
        assert len(resp_battles_min.json()) == 1

        # GET /battles with valid and invalid ignored_tokens
        valid_ignored = _encrypt_as_battle_token("en_1", "sys_a", "sys_b")
        resp_battles = await client.get(
            "/battles",
            params=[
                ("task", "t3"),
                ("batch_size", "2"),
                ("ignored_tokens[]", valid_ignored),
                ("ignored_tokens[]", "invalid-token"),
            ],
        )
        assert resp_battles.status_code == 200
        assert resp_battles.headers["cache-control"] == "max-age=0, no-cache"
        assert resp_battles.headers["x-content-type-options"] == "nosniff"
        assert resp_battles.headers["x-frame-options"] == "SAMEORIGIN"
        assert "httponly" in resp_battles.headers["set-cookie"].lower()
        assert resp_battles.headers["referrer-policy"] == "strict-origin-when-cross-origin"
        assert "id=" in resp_battles.headers["set-cookie"]
        battles_data = resp_battles.json()
        assert len(battles_data) == 2
        battle_token = battles_data[0]["token"]

        # POST /vote - valid vote
        resp_vote = await client.post(
            "/vote",
            data={
                "token": battle_token,
                "vote": "a",
                "is_offensive_a": "false",
                "is_offensive_b": "true",
                "turnstile_token": "tok",
            },
        )
        assert resp_vote.status_code == 204

        # POST /vote - missing form fields (no-op 204)
        resp_vote_incomplete = await client.post("/vote", data={"turnstile_token": "tok"})
        assert resp_vote_incomplete.status_code == 204

        # POST /vote - invalid vote string (400)
        resp_vote_bad_choice = await client.post(
            "/vote",
            data={
                "token": battle_token,
                "vote": "invalid",
                "is_offensive_a": "false",
                "is_offensive_b": "false",
            },
        )
        assert resp_vote_bad_choice.status_code == 400

        # POST /vote - missing battle token (400)
        resp_vote_no_token = await client.post(
            "/vote",
            data={
                "token": "",
                "vote": "a",
                "is_offensive_a": "false",
                "is_offensive_b": "false",
            },
        )
        assert resp_vote_no_token.status_code == 400

        # POST /vote - invalid battle token (400)
        resp_vote_bad_token = await client.post(
            "/vote",
            data={
                "token": "tampered-token",
                "vote": "a",
                "is_offensive_a": "false",
                "is_offensive_b": "false",
            },
        )
        assert resp_vote_bad_token.status_code == 400

        # POST /vote - Turnstile failure (403)
        with patch("mwahahavote.__main__._passes_turnstile", AsyncMock(return_value=False)):
            resp_vote_403 = await client.post(
                "/vote",
                data={
                    "token": battle_token,
                    "vote": "a",
                    "is_offensive_a": "false",
                    "is_offensive_b": "false",
                },
            )
            assert resp_vote_403.status_code == 403

        # GET /session-vote-count & /vote-count & /votes-per-session
        resp_svc = await client.get("/session-vote-count")
        assert resp_svc.status_code == 200
        assert resp_svc.json() == 1

        resp_vc = await client.get("/vote-count")
        assert resp_vc.status_code == 200
        assert resp_vc.json() == 1

        resp_vps = await client.get("/votes-per-session")
        assert resp_vps.status_code == 200
        assert sum(resp_vps.json().values()) == 1

        # GET /votes.csv
        resp_csv = await client.get("/votes.csv")
        assert resp_csv.status_code == 200
        assert resp_csv.headers["content-type"].startswith("text/csv")
        assert "attachment; filename=votes.csv" in resp_csv.headers["content-disposition"]
        assert "sys_a" in resp_csv.text or "sys_b" in resp_csv.text

        # GET /leaderboard
        resp_lb = await client.get("/leaderboard")
        assert resp_lb.status_code == 200
        assert "MWAHAHA Humor Gen Comp Leaderboard" in resp_lb.text

        # GET /api/config
        resp_config = await client.get("/api/config")
        assert resp_config.status_code == 200
        config_data = resp_config.json()
        assert "competition" in config_data
        assert "tasks" in config_data
        assert "default_task" in config_data

        # POST /prolific-consent & /prolific-finish
        resp_consent = await client.post("/prolific-consent")
        assert resp_consent.status_code == 204

        resp_finish = await client.post(
            "/prolific-finish",
            data={"comments": "Nice jokes!", "task": "t3"},
            follow_redirects=False,
        )
        assert resp_finish.status_code == 303
        assert resp_finish.headers["location"].startswith("https://app.prolific.com/submissions/complete?cc=")

        # GET /stats
        resp_stats = await client.get("/stats")
        assert resp_stats.status_code == 200
        assert "Estadísticas" in resp_stats.text

        # GET / (static index.html)
        resp_index = await client.get("/")
        assert resp_index.status_code == 200
        assert "Which Computer Program Output is Funnier?" in resp_index.text


async def test_prolific_finish_uses_the_completion_code_of_the_task(monkeypatch: pytest.MonkeyPatch) -> None:
    async def with_engine(scope: Any, receive: Any, send: Any) -> None:
        scope.setdefault("state", {})["database_engine"] = MagicMock()
        await app(scope, receive, send)

    async def finish(task: str) -> str:
        async with httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=with_engine), base_url="http://test"
        ) as client:
            response = await client.post("/prolific-finish", data={"task": task}, follow_redirects=False)
        assert response.status_code == 303
        return response.headers["location"]

    monkeypatch.setattr(main_mod, "WEB_COMPETITIONS", get_web_competitions("mwahaha,haha"))
    monkeypatch.setattr(database, "prolific_finish", AsyncMock())

    a_es_code = COMPETITIONS["mwahaha"].prolific_completion_codes["a-es"]
    assert await finish("a-es") == f"https://app.prolific.com/submissions/complete?cc={a_es_code}"
    # HAHA has no code yet, so it goes back without one.
    assert await finish("t3") == "https://app.prolific.com/submissions/complete?cc="


async def test_prolific_only(monkeypatch: pytest.MonkeyPatch) -> None:
    async def with_engine(scope: Any, receive: Any, send: Any) -> None:
        scope.setdefault("state", {})["database_engine"] = MagicMock()
        await app(scope, receive, send)

    monkeypatch.setattr(main_mod, "PROLIFIC_ONLY", True)
    transport = httpx2.ASGITransport(app=with_engine)

    async with httpx2.AsyncClient(transport=transport, base_url="http://test") as client:
        for path in ("/", "/index.html"):
            response = await client.get(path)
            assert response.status_code == 403
            assert "only available through Prolific" in response.text
        assert (await client.get("/battles")).status_code == 403
        assert (await client.post("/vote", data={})).status_code == 403
        assert (await client.get("/leaderboard")).status_code == 200

    async with httpx2.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.get("/", params={"PROLIFIC_PID": "pid1", "SESSION_ID": "sess1"})
        assert response.status_code == 200
        assert "only available through Prolific" not in response.text
        # The API calls come with the cookie, without the URL parameters.
        assert (await client.get("/battles")).status_code != 403
        # But the page needs the parameters, as it shows the Prolific consent, progress, and completion code only then.
        assert (await client.get("/index.html")).status_code == 403

    monkeypatch.setattr(main_mod, "PROLIFIC_ONLY", False)
    async with httpx2.AsyncClient(transport=transport, base_url="http://test") as client:
        assert (await client.get("/")).status_code == 200
