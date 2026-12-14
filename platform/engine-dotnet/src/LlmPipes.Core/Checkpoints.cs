// Чекпоинты прогона (§8.4) — контракт тот же, что у Python-ядра:
// снимок после каждого узла, сбой узла или бюджета оставляет возобновимое
// состояние, в очереди только оценённые рёбра (формат v2).
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization;

namespace LlmPipes.Core;

/// <summary>Слепок рёбер конвейера: изменилась схема — чекпоинты несовместимы.</summary>
public static class EdgesFingerprint
{
    public static string Of(PipelineSpec spec)
    {
        var sb = new StringBuilder();
        foreach (var e in spec.Edges)
        {
            sb.Append('[').Append(e.From).Append(',').Append(e.To)
              .Append(',').Append(e.When ?? "null");
            if (e.Loop is null)
                sb.Append(",null]");
            else
                sb.Append(",{").Append(string.Join(",", e.Loop
                    .OrderBy(kv => kv.Key, StringComparer.Ordinal)
                    .Select(kv => $"{kv.Key}={kv.Value}"))).Append("}]");
        }
        var hash = SHA1.HashData(Encoding.UTF8.GetBytes(sb.ToString()));
        return Convert.ToHexString(hash)[..12].ToLowerInvariant();
    }
}

/// <summary>Снимок прогона между узлами: всё, что нужно продолжить исполнение.</summary>
public sealed class Checkpoint
{
    public const int CurrentVersion = 2;   // v2 — в очереди только оценённые рёбра

    [JsonPropertyName("run_id")] public required string RunId { get; set; }
    [JsonPropertyName("pipeline_id")] public required string PipelineId { get; set; }
    [JsonPropertyName("edges_fingerprint")] public required string EdgesFingerprint { get; set; }
    [JsonPropertyName("status")] public required string Status { get; set; }
    [JsonPropertyName("error")] public string? Error { get; set; }
    [JsonPropertyName("input")] public required JsonObject Input { get; set; }
    [JsonPropertyName("memory")] public required JsonObject Memory { get; set; }
    [JsonPropertyName("nodes")] public required Dictionary<string, JsonObject> Nodes { get; set; }
    [JsonPropertyName("state")] public required Dictionary<string, JsonNode> State { get; set; }
    [JsonPropertyName("nodes_executed")] public required List<string> NodesExecuted { get; set; }
    [JsonPropertyName("executed")] public required List<string> Executed { get; set; }
    [JsonPropertyName("queue")] public required List<int> Queue { get; set; }
    [JsonPropertyName("events")] public required List<TraceEventRecord> Events { get; set; }
    [JsonPropertyName("guard_fired")] public bool GuardFired { get; set; }
    [JsonPropertyName("version")] public int Version { get; set; } = CurrentVersion;
}

/// <summary>Событие трассы в сериализуемой форме чекпоинта.</summary>
public sealed class TraceEventRecord
{
    [JsonPropertyName("type")] public required string Type { get; set; }
    [JsonPropertyName("node")] public string? Node { get; set; }
    [JsonPropertyName("detail")] public string? Detail { get; set; }
}

/// <summary>Хранилище чекпоинтов: один прогон — один снимок с перезаписью.</summary>
public interface ICheckpointer
{
    void Save(Checkpoint checkpoint);
    Checkpoint? Load(string runId);
}

/// <summary>Чекпоинты в памяти процесса: тесты и визуальный редактор.</summary>
public sealed class MemoryCheckpointer : ICheckpointer
{
    private readonly Dictionary<string, Checkpoint> _runs = [];

    public void Save(Checkpoint checkpoint) => _runs[checkpoint.RunId] = checkpoint;
    public Checkpoint? Load(string runId) => _runs.GetValueOrDefault(runId);
    public IReadOnlyDictionary<string, Checkpoint> Runs => _runs;
}

/// <summary>Чекпоинты в каталоге файлов JSON — CLI и локальная отладка.
/// Файл пишется атомарно (временный файл + замена), обрыв процесса
/// не оставляет битый снимок.</summary>
public sealed class JsonFileCheckpointer(string directory) : ICheckpointer
{
    private static readonly JsonSerializerOptions Options = new()
    {
        WriteIndented = false,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    };

    public string Directory { get; } = directory;

    public JsonFileCheckpointer() : this(Path.GetTempPath()) { }

    private string PathOf(string runId)
    {
        var safe = new string(runId.Select(c =>
            char.IsAsciiLetterOrDigit(c) || c is '.' or '_' or '-' ? c : '_').ToArray());
        return System.IO.Path.Combine(Directory, safe + ".json");
    }

    public void Save(Checkpoint checkpoint)
    {
        System.IO.Directory.CreateDirectory(Directory);
        var target = PathOf(checkpoint.RunId);
        var tmp = target + ".tmp";
        File.WriteAllText(tmp, JsonSerializer.Serialize(checkpoint, Options));
        File.Move(tmp, target, overwrite: true);
    }

    public Checkpoint? Load(string runId)
    {
        var path = PathOf(runId);
        return File.Exists(path)
            ? JsonSerializer.Deserialize<Checkpoint>(File.ReadAllText(path), Options)
            : null;
    }

    public IReadOnlyList<string> Runs()
    {
        return System.IO.Directory.Exists(Directory)
            ? [.. System.IO.Directory.EnumerateFiles(Directory, "*.json")
                 .Select(System.IO.Path.GetFileNameWithoutExtension).OrderBy(x => x)]
            : [];
    }
}
