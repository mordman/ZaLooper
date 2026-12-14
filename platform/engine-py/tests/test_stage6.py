"""Тесты этапа 6: CLI и статические проверки редактора.

DoD этапа 6: «сборка конвейера из листинга 1 мышью; визуальный тест без
токенов; черновик переживает перезагрузку». Взаимодействие с редактором
проверено вручную в браузере (agent-browser, см. журнал); здесь — CLI
обоих режимов (in-process dry-run и REST-клиент) и статические инварианты
страницы редактора: самодостаточный HTML без CDN, адаптивность, наличие
контрактов с API этапа 5 и автосохранения.
"""
from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


PLATFORM = Path(__file__).resolve().parents[2]
EXAMPLES = PLATFORM / "examples"
EDITOR = PLATFORM / "editor" / "index.html"

APPROVED = json.dumps({"verdict": "approved", "notes": "ок"}, ensure_ascii=False)
PY = sys.executable


def run_cli(*argv: str) -> subprocess.CompletedProcess:
    """CLI в отдельном процессе — как из CI."""
    return subprocess.run([PY, "-m", "llmpipes.cli", *argv],
                          check=False, capture_output=True, text=True,
                          cwd=PLATFORM / "engine-py")


# ── CLI: in-process режим ──────────────────────────────────────────────────

def test_cli_validate_ok_and_fail(tmp_path):
    good = run_cli("validate", str(EXAMPLES / "doc-review.json"))
    assert good.returncode == 0, good.stderr
    assert "валиден" in good.stdout

    bad = tmp_path / "bad.json"
    bad.write_text(json.dumps({"schema_version": "1.1", "id": "x",
                               "nodes": [], "edges": []}),
                   encoding="utf-8")
    result = run_cli("validate", str(bad))
    assert result.returncode == 1
    assert "ошибка" in result.stdout


def test_cli_run_dry_with_fixtures(tmp_path):
    fx = tmp_path / "fx.json"
    fx.write_text(json.dumps({"critique": APPROVED}), encoding="utf-8")
    result = run_cli("run", str(EXAMPLES / "doc-review.json"),
                     str(EXAMPLES / "doc-review.input.json"),
                     "--fixtures", str(fx), "--trace")
    assert result.returncode == 0, result.stderr
    assert "Статус: success" in result.stdout
    assert "edge_taken" in result.stdout          # трасса печатается


def test_cli_run_crash_and_resume(tmp_path):
    """CLI-цикл §8.4: сбой через --fail-on, затем чекпоинт и --resume."""
    needs_fix = json.dumps({"verdict": "needs_fix", "notes": "x"},
                           ensure_ascii=False)
    bad_fx = tmp_path / "bad.json"
    bad_fx.write_text(json.dumps({"critique": needs_fix}), encoding="utf-8")
    ok_fx = tmp_path / "ok.json"
    ok_fx.write_text(json.dumps({"critique": APPROVED}), encoding="utf-8")
    cp = tmp_path / "cp"

    crashed = run_cli("run", str(EXAMPLES / "doc-review.json"),
                       str(EXAMPLES / "doc-review.input.json"),
                       "--fixtures", str(bad_fx), "--checkpoints", str(cp),
                       "--run-id", "cli-demo", "--fail-on", "fix")
    assert crashed.returncode == 1                 # сбой узла
    assert "NodeCrash:fix" in crashed.stdout
    assert (cp / "cli-demo.json").exists()         # чекпоинт на диске

    from llmpipes.checkpoints import JsonFileCheckpointer
    snapshot = JsonFileCheckpointer(cp).load("cli-demo")
    assert snapshot is not None and snapshot.status == "failed"

    # resume: вход уже в чекпоинте, фикстуры одобряют — прогон до END
    resumed = run_cli("run", str(EXAMPLES / "doc-review.json"),
                      "--fixtures", str(ok_fx), "--checkpoints", str(cp),
                      "--resume", "cli-demo", "--trace")
    assert resumed.returncode == 0, resumed.stdout + resumed.stderr
    assert "Статус: success" in resumed.stdout
    assert resumed.stdout.count("node_started") >= 4   # трасса вместе с resume


# ── CLI: REST-клиент против живого приложения ─────────────────────────────

@pytest.fixture
def api_client():
    """Тестовое приложение: CLI ходит по HTTP, как в бою."""
    import uvicorn

    from llmpipes.api import create_app as build

    application = build(broker_url=None, workers=2)
    config = uvicorn.Config(application, host="127.0.0.1", port=8210,
                            log_level="warning")
    server = uvicorn.Server(config)
    import threading
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    import time
    for _ in range(50):
        try:
            import httpx
            httpx.get("http://127.0.0.1:8210/openapi.json", timeout=1)
            break
        except OSError:  # сервер ещё не слушает порт
            time.sleep(0.2)
    yield "http://127.0.0.1:8210"
    server.should_exit = True
    thread.join(timeout=5)


def test_cli_publish_run_status_resume(api_client):
    """Полный цикл через REST: publish → run-api --wait → status → resume."""
    assert run_cli("publish", str(EXAMPLES / "doc-review.json"),
                   "--api", api_client).returncode == 0
    fx = "/tmp/cli-fx.json"
    Path(fx).write_text(json.dumps({"critique": APPROVED}), encoding="utf-8")

    started = run_cli("run-api", "urn:pipeline:doc-review:1",
                      str(EXAMPLES / "doc-review.input.json"),
                      "--api", api_client, "--fixtures", fx, "--wait")
    assert started.returncode == 0, started.stderr
    assert "Статус: success" in started.stdout

    run_id = (started.stdout.split("прогон поставлен: ")[1].splitlines()[0]
              .strip())
    status = run_cli("status", run_id, "--api", api_client)
    assert status.returncode == 0
    assert '"status": "success"' in status.stdout


# ── Редактор: статические инварианты ──────────────────────────────────────

def test_editor_is_selfcontained_no_cdn():
    """Страница редактора самодостаточна: без внешних скриптов и стилей."""
    html = EDITOR.read_text(encoding="utf-8")
    assert "<script src=" not in html          # нет внешних JS
    assert 'link rel="stylesheet"' not in html  # нет внешних CSS
    assert "unpkg" not in html
    assert 'charset="utf-8"' in html


def test_editor_has_stage5_api_contract_and_autosave():
    """Контракты с API этапа 5 и автосохранение черновика на месте."""
    html = EDITOR.read_text(encoding="utf-8")
    for fragment in ('"/pipelines"', '"/runs"', "localStorage",
                     "llmpipes.editor.draft", "input_schema",
                     "Визуальный тест", "schema_version"):
        assert fragment in html, f"нет фрагмента {fragment!r}"


def test_editor_responsive_meta_and_media_queries():
    """Адаптивность: viewport и коллапс колонок на узких экранах."""
    html = EDITOR.read_text(encoding="utf-8")
    assert 'name="viewport"' in html
    assert "max-width: 640px" in html or "max-width: 900px" in html


def test_editor_listing1_matches_valid_dsl():
    """Встроенный листинг 1 — валидный DSL: редактор стартует с валидного."""
    html = EDITOR.read_text(encoding="utf-8")
    start = html.index('id="listing1-json">') + len('id="listing1-json">')
    end = html.index("</script>", start)
    listing = json.loads(html[start:end])
    from llmpipes.validate import validate_document
    result = validate_document(listing)
    assert result.ok, [str(e) for e in result.errors]


def test_editor_js_parses(tmp_path):
    """Встроенный JS синтаксически корректен (node --check)."""
    html = EDITOR.read_text(encoding="utf-8")
    start = html.index("<script>") + len("<script>")
    end = html.index("</script>", start)
    js_file = tmp_path / "editor.js"
    js_file.write_text(html[start:end], encoding="utf-8")
    proc = subprocess.run(["node", "--check", str(js_file)],
                          check=False, capture_output=True, text=True)
    assert proc.returncode == 0, proc.stderr[:500]
