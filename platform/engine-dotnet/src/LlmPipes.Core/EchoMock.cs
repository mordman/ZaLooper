// Мок-провайдер EchoMock: ответы моделей без траты токенов (план, §6, §8.3).
// Тот же контракт, что боевой шлюз ILLMGateway поверх IChatClient
// (Microsoft.Extensions.AI, этап 5): взаимозаменяемость по Лискову (§4.1).
using System.Text.Json.Nodes;

namespace LlmPipes.Core;

/// <summary>Ответ шлюза: текст, структурированный выход, метрики шага.</summary>
public sealed record ModelReply(string Text, int TotalTokens = 0)
{
    /// <summary>JSON-выход узла: парсинг текста, при сбое — обёртка с текстом.</summary>
    public JsonObject AsJson()
    {
        try
        {
            if (JsonNode.Parse(Text) is JsonObject obj) return obj;
        }
        catch (Exception)
        {
            // повреждённый JSON — обёртка, как у Python-ядра
        }
        return new JsonObject { ["text"] = Text };
    }
}

/// <summary>Шлюз вызова модели: EchoMock в dry-run, IChatClient в бою (§7.2).</summary>
public interface ILLMGateway
{
    ModelReply Complete(string nodeId, string prompt, string outputFormat = "text");
}

/// <summary>Заглушка провайдера для dry-run, визуального теста и контрактных тестов.</summary>
public class EchoMock : ILLMGateway
{
    private readonly Dictionary<string, Queue<string>> _verdicts = [];

    public EchoMock(string mode = "echo")
    {
        Mode = mode;
    }

    public string Mode { get; }                     // echo | template | fixture
    public string Template { get; init; } = "EchoMock: ok";
    public Dictionary<string, string> Fixtures { get; init; } = [];
    public HashSet<string> FailOn { get; init; } = [];   // узлы с эмулированным сбоем
    public Dictionary<string, int> FailOnCall { get; init; } = [];  // сбой на N-м вызове узла
    public List<string> Calls { get; } = [];             // журнал вызовов для тестов

    /// <summary>Сценарные ответы узла: очередь текстов по порядку вызовов.</summary>
    public EchoMock WithVerdicts(string nodeId, params string[] verdicts)
    {
        var queue = _verdicts.TryGetValue(nodeId, out var q) ? q
                    : _verdicts[nodeId] = new Queue<string>();
        foreach (var v in verdicts) queue.Enqueue(v);
        return this;
    }

    public virtual ModelReply Complete(string nodeId, string prompt,
                                       string outputFormat = "text")
    {
        Calls.Add(nodeId);
        if (FailOn.Contains(nodeId)
            || (FailOnCall.TryGetValue(nodeId, out var n)
                && Calls.Count(c => c == nodeId) == n))
            throw new InvalidOperationException($"EchoMock: эмулированный сбой узла {nodeId}");
        string text;
        bool scripted = false;
        if (Mode == "fixture" && Fixtures.TryGetValue(nodeId, out var fixture))
            text = fixture;   // заготовка отвечает в целевом формате
        else if (Mode == "template")
            text = Template;
        else if (_verdicts.TryGetValue(nodeId, out var q) && q.Count > 0)
        {
            text = q.Dequeue();   // сценарий ответов (контрактные тесты)
            scripted = true;
        }
        else
            text = prompt;        // эхо
        if (outputFormat == "json" && Mode != "fixture" && !scripted)
            text = new JsonObject { ["text"] = text }.ToJsonString();
        return new ModelReply(text, TotalTokens: 0);
    }
}

/// <summary>Реестр моделей (план, §6): псевдонимы → провайдер.</summary>
public sealed class ModelRegistry(PipelineSpec spec)
{
    public PipelineSpec Spec { get; } = spec;
    public EchoMock Mock { get; set; } = new();

    public ILLMGateway GatewayFor(string alias)
    {
        if (Spec.Models[alias] is null)
            throw new KeyNotFoundException($"неизвестный псевдоним: {alias}");
        return Mock;
    }
}
