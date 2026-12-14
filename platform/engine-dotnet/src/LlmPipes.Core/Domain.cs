// Домен C#-движка: конвейер, узлы, рёбра, трасса и результат прогона.
// Порт Python-ядра (platform/engine-py/llmpipes/domain.py) — Clean Architecture,
// план §4: домен без привязки к фреймворкам и инфраструктуре.
using System.Text.Json.Nodes;

namespace LlmPipes.Core;

/// <summary>Коды ошибок валидации — те же значения, что у Python-валидатора.</summary>
public enum ErrorCode
{
    DupNode,        // dup_node
    UnknownNode,    // unknown_node
    NoStart,        // no_start
    NoEnd,          // no_end
    Unreachable,    // unreachable
    LoopNoLimit,    // loop_no_limit
    LoopOverlap,    // loop_overlap
    BadTemplate,    // bad_template
    UnknownModel,   // unknown_model
    McpNotAllowed,  // mcp_not_allowed
    RouteConflict,  // route_conflict
}

public sealed record ValidationError(ErrorCode Code, string Path, string Message)
{
    public string CodeName() => Code switch
    {
        ErrorCode.DupNode => "dup_node",
        ErrorCode.UnknownNode => "unknown_node",
        ErrorCode.NoStart => "no_start",
        ErrorCode.NoEnd => "no_end",
        ErrorCode.Unreachable => "unreachable",
        ErrorCode.LoopNoLimit => "loop_no_limit",
        ErrorCode.LoopOverlap => "loop_overlap",
        ErrorCode.BadTemplate => "bad_template",
        ErrorCode.UnknownModel => "unknown_model",
        ErrorCode.McpNotAllowed => "mcp_not_allowed",
        ErrorCode.RouteConflict => "route_conflict",
        _ => "unknown",
    };

    public override string ToString() => $"[{CodeName()}] {Path}: {Message}";
}

public sealed class ValidationResult
{
    public List<ValidationError> Errors { get; } = [];
    public bool Ok => Errors.Count == 0;
    public void Add(ErrorCode code, string path, string message) =>
        Errors.Add(new ValidationError(code, path, message));
}

/// <summary>Устойчивое чтение чисел из JsonNode: int/long/double — без исключений
/// конверсии (JsonValue сохраняет исходный тип).</summary>
public static class JsonEx
{
    public static long? AsLong(JsonNode? node) => node switch
    {
        null => null,
        JsonValue v when v.TryGetValue<long>(out var l) => l,
        JsonValue v when v.TryGetValue<int>(out var i) => i,
        JsonValue v when v.TryGetValue<double>(out var d) => (long)d,
        _ => null,
    };

    public static int AsInt(JsonNode? node, int fallback = 0) => (int)(AsLong(node) ?? fallback);
}

/// <summary>Узел конвейера. Полное описание полей — schemas/pipeline.schema.json.</summary>
public sealed class Node
{
    public required string Id { get; init; }
    public required string Type { get; init; }
    public string? Model { get; init; }
    public JsonObject Raw { get; init; } = [];

    /// <summary>Узлы с побочными эффектами: tool и agent (план, §9.2).</summary>
    public bool IsEffectful => Type is "tool" or "agent";
}

/// <summary>Ребро: безусловное, условное (When) или петля (Loop).</summary>
public sealed class Edge
{
    public required string From { get; init; }
    public required string To { get; init; }
    public string? When { get; init; }
    public JsonObject? Loop { get; init; }
    public bool IsLoop => Loop is not null;

    public string CounterName => Loop?["counter"]?.GetValue<string>() ?? $"loop_{From}";
    public int MaxIterations => JsonEx.AsInt(Loop?["max_iterations"], fallback: 1);
}

/// <summary>Скомпилированный документ DSL: то, с чем работают движки.</summary>
public sealed class PipelineSpec
{
    public required string Id { get; init; }
    public required string Name { get; init; }
    public required IReadOnlyList<Node> Nodes { get; init; }
    public required IReadOnlyList<Edge> Edges { get; init; }
    public JsonObject Models { get; init; } = [];
    public JsonObject McpServers { get; init; } = [];
    public JsonObject? Memory { get; init; }
    public JsonObject? ChangeJournal { get; init; }
    public long? BudgetTokens { get; init; }
    public JsonObject Raw { get; init; } = [];

    public Node? Node(string id) => Nodes.FirstOrDefault(n => n.Id == id);
    public IEnumerable<Edge> Outgoing(string nodeId) => Edges.Where(e => e.From == nodeId);
    public IEnumerable<Edge> Incoming(string nodeId) => Edges.Where(e => e.To == nodeId);
}

/// <summary>Событие трассы: единый формат с Python-движком (план, §7.2).</summary>
public sealed record TraceEvent
{
    public required string Type { get; init; }
    public string? Node { get; init; }
    public string? Detail { get; init; }

    public override string ToString()
    {
        var loc = Node is null ? "" : $" node={Node}";
        var det = Detail is null ? "" : $" detail={Detail}";
        return $"{Type}{loc}{det}";
    }
}

/// <summary>Итог прогона: та же структура, что RunResult Python-движка.</summary>
public sealed class RunResult
{
    public required string Status { get; set; }             // success | failed
    public List<string> NodesExecuted { get; set; } = [];
    public Dictionary<string, JsonNode> NodeOutputs { get; set; } = [];
    public Dictionary<string, JsonNode> State { get; set; } = [];
    public List<TraceEvent> Events { get; set; } = [];
    public string? Error { get; set; }
    public string RunId { get; set; } = "";
    public bool Resumed { get; set; }

    public IEnumerable<string> EventTypes => Events.Select(e => e.Type);
}
