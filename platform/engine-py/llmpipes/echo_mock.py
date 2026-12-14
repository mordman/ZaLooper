"""Мок-провайдер EchoMock: ответы моделей без траты токенов (план, §6 и §8.3).

Режимы (выбираются реестром моделей по псевдониму mock-*):
  echo     — возвращает подставленный промпт (детерминированный);
  template — возвращает фиксированный шаблон ответа;
  fixture  — возвращает заготовленный ответ по ключу узла (для CI).

EchoMock реализует тот же контракт, что и боевой шлюз ILLMGateway:
пишет события трассировки, возвращает метрики и счётчики токенов
(всегда нулевые) — взаимозаменяемость по Лискову (план, §4.1).
"""
from __future__ import annotations

import json
import time
from dataclasses import dataclass, field


@dataclass
class ModelReply:
    """Ответ шлюза: текст, структурированный выход, метрики шага."""
    text: str
    usage: dict = field(default_factory=dict)
    latency_ms: int = 0

    def as_json(self) -> dict:
        try:
            return json.loads(self.text)
        except (json.JSONDecodeError, TypeError):
            return {"text": self.text}


@dataclass
class EchoMock:
    """Заглушка провайдера для визуального теста, dry-run и контрактных тестов."""
    mode: str = "echo"                 # echo | template | fixture
    template: str = "EchoMock: ok"
    fixtures: dict[str, str] = field(default_factory=dict)
    fail_on: set[str] = field(default_factory=set)  # id узлов, эмулирующих ошибку
    calls: list[str] = field(default_factory=list)  # журнал вызовов для тестов
    delay_s: float = 0.0                # эмулируемая латентность (для тестов
                                        # параллельности и отмены, §9)

    def complete(self, node_id: str, prompt: str, output_format: str = "text",
                 model: str = "echo") -> ModelReply:
        self.calls.append(node_id)
        if self.delay_s:
            time.sleep(self.delay_s)
        if node_id in self.fail_on:
            raise RuntimeError(f"EchoMock: эмулированный сбой узла {node_id}")
        if self.mode == "fixture" and node_id in self.fixtures:
            # заготовка отвечает в целевом формате; dict/list — JSON-строкой
            fx = self.fixtures[node_id]
            text = (json.dumps(fx, ensure_ascii=False)
                    if isinstance(fx, (dict, list)) else str(fx))
        elif self.mode == "template":
            text = self.template
        else:
            text = prompt
        if output_format == "json" and self.mode != "fixture":
            # у эхо-ответа нет структуры — отдаём обёртку с текстом
            text = json.dumps({"text": text}, ensure_ascii=False)
        return ModelReply(
            text=text,
            usage={"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0},
            latency_ms=int(self.delay_s * 1000),
        )


# ── Реестр моделей (план, §6) ───────────────────────────────────────────────

@dataclass
class ModelRegistry:
    """Псевдонимы → провайдер; псевдонимы mock-* ведут на EchoMock."""
    entries: dict[str, dict]
    mock: EchoMock | None = None

    @classmethod
    def from_spec(cls, spec) -> ModelRegistry:
        mock = EchoMock()
        return cls(entries=dict(spec.models), mock=mock)

    def gateway_for(self, alias: str) -> EchoMock:
        """Всегда EchoMock в dry-run; боевой шлюз подключается на этапе 3."""
        if alias not in self.entries:
            raise KeyError(f"неизвестный псевдоним: {alias}")
        return self.mock or EchoMock()
