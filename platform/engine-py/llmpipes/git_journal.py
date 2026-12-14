"""Журнал изменений (план, §8.4, этап 7): порт IGitJournal.

Всё, что производит платформа — версии DSL, артефакты прогонов, правки
кода агентов — фиксируется в Git-репозитории ZaLooper:
  - ветка runs/<id прогона> от main;
  - коммиты в формате conventional commits (feat:/fix:/docs:/chore:);
  - pull request по завершении прогона (branch.push + PR-заголовок).

Реализация — subprocess-git (git установлен в контейнере воркера);
порт IGitJournal позволяет заменить на LibGit2Sharp/dulwich без
изменения ядра. Токен авторизации передаётся через переменную
окружения (Secret в compose) и никогда не попадает в DSL.
"""
from __future__ import annotations

import json
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

DEFAULT_REMOTE = "https://github.com/mordman/ZaLooper.git"


class GitJournalError(RuntimeError):
    """Сбой журнала: не должен валить прогон — логируется в трассу."""


@dataclass
class JournalEntry:
    """Единица журнала: коммит в ветке прогона."""

    kind: str            # feat | fix | docs | chore
    message: str
    files: dict[str, str]        # путь относительно корня репо → содержимое


class GitJournal(Protocol):
    """Порт IGitJournal (§8.4): коммит артефактов и pull request."""

    def commit(self, entry: JournalEntry) -> str: ...

    def pull_request(self, title: str, body: str) -> str: ...


class SubprocessGitJournal:
    """Журнал через git-CLI в рабочей копии репозитория.

    Рабочая копия (repo_dir) смонтирована томом в контейнер воркера;
    ветка runs/<run_id> создаётся от origin/main при первом коммите
    прогона. Пуш и PR выполняются, если задан токен (GITHUB_TOKEN):
    в CI без токена журнал работает локально (коммиты без push).
    """

    def __init__(self, repo_dir: str | Path, run_id: str,
                 remote: str = DEFAULT_REMOTE, token: str | None = None):
        self.repo_dir = Path(repo_dir)
        self.run_id = run_id
        self.remote = remote
        self.token = token
        self.branch = f"runs/{run_id}"

    def _git(self, *args: str, check: bool = True) -> subprocess.CompletedProcess:
        return subprocess.run(
            ["git", "-C", str(self.repo_dir), *args],
            capture_output=True, text=True, check=check, timeout=120,
        )

    def _ensure_branch(self) -> None:
        """Ветка прогона от origin/main: создана и активна."""
        heads = self._git("branch", "--list", self.branch, check=False)
        if self.branch not in heads.stdout:
            base = self._git("rev-parse", "--verify", "origin/main",
                             check=False)
            if base.returncode == 0:
                self._git("checkout", "-b", self.branch, "origin/main")
            else:
                self._git("checkout", "-b", self.branch)
        else:
            self._git("checkout", self.branch)

    def commit(self, entry: JournalEntry) -> str:
        """Записать файлы и закоммитить: conventional commit в ветке прогона.

        Возвращает короткий SHA коммита. Ошибки журнала не должны валить
        прогон — вызывающий (воркер) ловит GitJournalError и пишет
        событие в трассу.
        """
        try:
            self._ensure_branch()
            for rel_path, content in entry.files.items():
                target = self.repo_dir / rel_path
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(content, encoding="utf-8")
                self._git("add", "--", rel_path)
            message = f"{entry.kind}: {entry.message} [run {self.run_id}]"
            self._git("commit", "-m", message,
                      "--allow-empty")
            sha = self._git("rev-parse", "--short", "HEAD").stdout.strip()
            return sha
        except subprocess.CalledProcessError as exc:
            raise GitJournalError(
                f"журнал: коммит не прошёл: {exc.stderr[:200]}") from exc

    def push(self) -> str:
        """Запушить ветку прогона; нужен GITHUB_TOKEN (Secret)."""
        if not self.token:
            raise GitJournalError("журнал: push без токена запрещён")
        remote_url = self._remote_with_token()
        pushed = self._git("push", remote_url, f"{self.branch}:{self.branch}",
                           check=False)
        if pushed.returncode != 0:
            raise GitJournalError(f"журнал: push не прошёл: "
                                  f"{pushed.stderr[:200]}")
        return self.branch

    def pull_request(self, title: str, body: str) -> str:
        """Pull request ветки прогона в main — через GitHub API."""
        if not self.token:
            raise GitJournalError("журнал: PR без токена запрещён")
        api = "https://api.github.com/repos/mordman/ZaLooper/pulls"
        response = __import__("httpx").post(
            api,
            json={"title": title, "body": body, "head": self.branch,
                  "base": "main"},
            headers={"Authorization": f"Bearer {self.token}",
                     "Accept": "application/vnd.github+json"},
            timeout=30)
        if response.status_code == 422:
            # PR уже существует (например, прогон коммитил ранее) — ссылка
            data = response.json()
            for item in _list_pulls(self.token):
                if item.get("head", {}).get("ref") == self.branch:
                    return item["html_url"]
            raise GitJournalError(f"журнал: PR отклонён: {data}")
        response.raise_for_status()
        return response.json()["html_url"]

    def _remote_with_token(self) -> str:
        """URL с токеном x-access-token — как в CLI git."""
        if "github.com" not in self.remote:
            return self.remote
        scheme, rest = self.remote.split("://", 1)
        return f"{scheme}://x-access-token:{self.token}@{rest}"


def _list_pulls(token: str) -> list[dict]:
    response = __import__("httpx").get(
        "https://api.github.com/repos/mordman/ZaLooper/pulls",
        headers={"Authorization": f"Bearer {token}",
                 "Accept": "application/vnd.github+json"},
        timeout=30)
    response.raise_for_status()
    return response.json()


class NullJournal:
    """Журнал-заглушка: dry-run и CI без рабочей копии ZaLooper.

    Коммиты считаются (счётчик для трассы), но никуда не пишутся —
    прогон без change_journal в DSL вообще не трогает журнал.
    """

    def __init__(self):
        self.commits: list[JournalEntry] = []

    def commit(self, entry: JournalEntry) -> str:
        self.commits.append(entry)
        return f"null-{len(self.commits):04d}"

    def pull_request(self, title: str, body: str) -> str:
        return "null-pr"


def journal_from_config(doc: dict, run_id: str, *,
                        repo_dir: str | Path | None = None,
                        token: str | None = None) -> GitJournal:
    """Сборка журнала: change_journal в DSL + рабочая копия — git, иначе null.

    token берётся из переменной окружения GITHUB_TOKEN воркера
    (Secret в compose); в DSL токены не хранятся (§8.1).
    """
    import os

    block = doc.get("change_journal") or {}
    if not block or repo_dir is None:
        return NullJournal()
    return SubprocessGitJournal(
        repo_dir, run_id,
        remote=block.get("target", DEFAULT_REMOTE).replace(
            "git@github.com:", "https://github.com/"),
        token=token or os.environ.get("GITHUB_TOKEN"))


def run_artifacts(run_id: str, pipeline_id: str, dsl: dict,
                  result_summary: dict) -> JournalEntry:
    """Стандартный артефакт прогона: DSL + итог в runs/<id>/.

    Коммитится в ветку прогона (§8.4): воспроизводимость — любой может
    увидеть схему и итог конкретного прогона.
    """
    return JournalEntry(
        kind="chore",
        message=f"артефакты прогона {run_id} конвейера {pipeline_id}",
        files={
            f"runs/{run_id}/pipeline.json":
                json.dumps(dsl, ensure_ascii=False, indent=2),
            f"runs/{run_id}/result.json":
                json.dumps(result_summary, ensure_ascii=False, indent=2),
        })
