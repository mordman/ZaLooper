// Разрешение шаблонов подстановок {{...}} (план, §5.3) — порт templates.py.
// Контекст: input (вход прогона), nodes (выходы шагов), state (счётчики),
// memory (заметки). Валидатор уже проверил разрешимость ссылок — здесь
// только аккуратная подстановка.
using System.Text.RegularExpressions;
using System.Text.Json.Nodes;

namespace LlmPipes.Core;

public partial class Templates
{
    [GeneratedRegex(@"\{\{\s*([a-z_]+)\.([a-zA-Z0-9_.]+)\s*\}\}")]
    private static partial Regex TemplateRe();

    public static Regex Pattern => TemplateRe();
}

/// <summary>Слот существует в схеме, но значения нет в рантайме (баг движка).</summary>
public sealed class UnknownSlotException(string slot) : Exception($"неизвестный слот: {slot}")
{
    public string Slot { get; } = slot;
}

/// <summary>Контекст подстановок этапа исполнения (§5.3).</summary>
public sealed class SlotContext
{
    public required JsonObject Input { get; init; }
    public required Dictionary<string, JsonObject> Nodes { get; init; }
    public required Dictionary<string, JsonNode> State { get; init; }
    public required JsonObject Memory { get; init; }

    public JsonNode Lookup(string kind, string rest)
    {
        JsonObject? bucket = kind switch
        {
            "input" => Input,
            "memory" => Memory,
            _ => null,
        };
        if (kind is "nodes" or "state")
        {
            var dict = kind == "nodes"
                ? Nodes.ToDictionary(kv => kv.Key, kv => (JsonNode)kv.Value)
                : State;
            return Navigate(dict, kind, rest);
        }
        if (bucket is null)
            throw new UnknownSlotException(kind);
        return NavigateObject(bucket, kind, rest);
    }

    private static JsonNode Navigate(IReadOnlyDictionary<string, JsonNode> bucket,
        string kind, string rest)
    {
        JsonNode? cur = null;
        foreach (var part in rest.Split('.'))
        {
            if (cur is null)
            {
                if (!bucket.TryGetValue(part, out cur))
                    throw new UnknownSlotException($"{kind}.{rest}");
            }
            else if (cur is JsonObject obj && obj.TryGetPropertyValue(part, out var next))
                cur = next;
            else
                throw new UnknownSlotException($"{kind}.{rest}");
        }
        return cur!;
    }

    private static JsonNode NavigateObject(JsonObject bucket, string kind, string rest)
    {
        JsonNode? cur = bucket;
        foreach (var part in rest.Split('.'))
        {
            if (cur is JsonObject obj && obj.TryGetPropertyValue(part, out var next))
                cur = next;
            else
                throw new UnknownSlotException($"{kind}.{rest}");
        }
        return cur!;
    }

    /// <summary>Подставить все {{...}} в тексте; неразрешённый слот — исключение.</summary>
    public string Resolve(string text) =>
        Templates.Pattern.Replace(text, m =>
            Stringify(Lookup(m.Groups[1].Value, m.Groups[2].Value)));

    /// <summary>Строка — как есть; структуры — JSON; как str() в Python-ядре.</summary>
    private static string Stringify(JsonNode value) => value switch
    {
        JsonValue v when v.TryGetValue<string>(out var s) => s,
        JsonObject or JsonArray => value.ToJsonString(),
        _ => value.ToString() ?? "",
    };
}
