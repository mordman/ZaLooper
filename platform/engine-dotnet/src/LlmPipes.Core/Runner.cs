// Исполнитель графа — порт Python-ядра (runner.py) с той же семантикой (§7.2):
// рёбра оцениваются при завершении узла-источника, петли с лимитом (§5.4),
// бюджет токенов, барьер сбоя узла и чекпоинты (§8.4). Трассы движков
// совпадают по типам и порядку событий — это закрепляют контрактные тесты.
using System.Text.RegularExpressions;
using System.Text.Json.Nodes;

namespace LlmPipes.Core;

public partial class GraphRunner
{
    [GeneratedRegex(@"^\{\{\s*nodes\.([a-z0-9_]+)\.([a-z0-9_]+)\s*\}\}\s*==\s*'([^']*)'")]
    private static partial Regex ConditionRe();

    private readonly PipelineSpec _spec;
    private readonly Dictionary<Edge, int> _edgePos;

    public ModelRegistry Registry { get; }
    public ICheckpointer? Checkpointer { get; }

    public GraphRunner(PipelineSpec spec, ICheckpointer? checkpointer = null)
    {
        _spec = spec;
        Registry = new ModelRegistry(spec);
        Checkpointer = checkpointer;
        _edgePos = spec.Edges.Select((e, i) => (e, i)).ToDictionary(p => p.e, p => p.i);
    }

    // ── Основной цикл ──────────────────────────────────────────────────────
    public RunResult Run(JsonObject? input = null, string? runId = null,
                         string? resumeRunId = null)
    {
        if (resumeRunId is not null) return Resume(resumeRunId);
        if (input is null)
            throw new ArgumentException("для нового прогона нужен input");

        var ctx = new SlotContext
        {
            Input = (JsonObject)input.DeepClone(),
            Nodes = [],
            State = [],
            Memory = MockMemory(),
        };
        var result = new RunResult
        {
            Status = "success",
            RunId = runId ?? Guid.NewGuid().ToString("N")[..12],
        };
        Emit(result, "run_started", detail: $"pipeline={_spec.Id} run={result.RunId}");
        var queue = TakeEdges("START", ctx, result, executed: []);
        return Loop(ctx, result, executed: [], queue, spent: 0,
                    input: input, memory: ctx.Memory);
    }

    private RunResult Resume(string runId)
    {
        if (Checkpointer is null)
            throw new ArgumentException("возобновление требует checkpointer");
        var cp = Checkpointer.Load(runId)
                 ?? throw new KeyNotFoundException($"чекпоинт прогона '{runId}' не найден");
        var fp = EdgesFingerprint.Of(_spec);
        if (cp.PipelineId != _spec.Id || cp.EdgesFingerprint != fp)
            throw new InvalidOperationException(
                $"чекпоинт {cp.RunId} несовместим со схемой конвейера: " +
                $"чекпоинт {cp.PipelineId}/{cp.EdgesFingerprint}, сейчас {_spec.Id}/{fp}");
        if (cp.Version != Checkpoint.CurrentVersion)
            throw new InvalidOperationException(
                $"чекпоинт {cp.RunId} записан в формате v{cp.Version} " +
                $"(актуален v{Checkpoint.CurrentVersion}) — перезапустите прогон");

        var ctx = new SlotContext
        {
            Input = cp.Input,
            Nodes = cp.Nodes.ToDictionary(kv => kv.Key, kv => kv.Value),
            State = cp.State,
            Memory = cp.Memory,
        };
        var result = new RunResult
        {
            Status = "success",
            RunId = cp.RunId,
            Resumed = true,
            NodesExecuted = [.. cp.NodesExecuted],
            NodeOutputs = cp.Nodes.ToDictionary(kv => kv.Key, kv => (JsonNode)kv.Value),
            Events = [.. cp.Events.Select(e => new TraceEvent
            {
                Type = e.Type, Node = e.Node, Detail = e.Detail,
            })],
        };
        if (cp.Status == "success")
        {
            // завершённый успехом прогон не исполняется заново
            result.State = new Dictionary<string, JsonNode>(cp.State);
            Emit(result, "run_finished", detail: "прогон уже завершён (успех)");
            return result;
        }
        Emit(result, "run_resumed",
              detail: $"восстановлено узлов: {cp.Nodes.Count}, в очереди рёбер: {cp.Queue.Count}");
        return Loop(ctx, result, executed: [.. cp.Executed],
                    queue: cp.Queue.Select(i => _spec.Edges[i]).ToList(),
                    spent: (int)(cp.State.TryGetValue("tokens_spent", out var spent)
                                 ? spent.GetValue<long>() : 0),
                    input: cp.Input, memory: cp.Memory);
    }

    /// <summary>Оценить исходящие рёбра узла-источника (§5.4): события и отбор.
    /// Условие when и лимит петли вычисляются в момент завершения источника —
    /// тот же момент, что у Python-ядра и LangGraph-компиляции (§7.2).
    /// emit=false — «тихая» оценка для чекпоинта при исчерпании бюджета.</summary>
    private List<Edge> TakeEdges(string src, SlotContext ctx, RunResult result,
                                 HashSet<string> executed, bool emit = true)
    {
        var taken = new List<Edge>();
        foreach (var edge in _spec.Outgoing(src))
        {
            // порядок единый с Python-ядром: сначала условие, затем защита петли
            if (edge.When is not null && !ConditionHolds(edge.When, ctx))
            {
                if (emit)
                    Emit(result, "edge_skipped", node: edge.From,
                         detail: $"-> {edge.To}: условие ложно");
                continue;
            }
            if (edge.IsLoop)
            {
                var passes = result.NodesExecuted.Count(id => id == edge.From);
                ctx.State[edge.CounterName] = JsonValue.Create((long)passes);
                if (passes >= edge.MaxIterations)
                {
                    if (emit)
                        Emit(result, "loop_guard", node: edge.From,
                             detail: $"лимит {edge.CounterName} исчерпан, ребро не выполняется");
                    continue;
                }
                if (emit)
                    Emit(result, "loop_iteration", node: edge.From,
                         detail: $"{edge.CounterName}={passes}");
                executed.Clear();   // новая итерация: тело исполняется заново
            }
            if (emit)
                Emit(result, "edge_taken", node: edge.From, detail: $"-> {edge.To}");
            taken.Add(edge);
        }
        return taken;
    }

    // ── Цикл исполнения: общий для нового прогона и возобновления ──────────
    private RunResult Loop(SlotContext ctx, RunResult result, HashSet<string> executed,
                           List<Edge> queue, long spent, JsonObject input, JsonObject memory)
    {
        var budget = _spec.BudgetTokens ?? 1_000_000_000L;
        // рёбра в очереди уже оценены при завершении источника (TakeEdges)
        while (queue.Count > 0)
        {
            var edge = queue[0];
            queue.RemoveAt(0);
            if (edge.To == "END")
            {
                result.State = new Dictionary<string, JsonNode>(ctx.State);
                Emit(result, "run_finished", detail: "END");
                Snapshot(result, ctx, executed, queue, input, memory);
                return result;
            }
            var node = _spec.Node(edge.To);
            if (node is null) continue;
            // повторный вход по обычному ребру — ромб сходится в один проход;
            // в петле executed.Clear() разрешает телу исполниться заново
            if (executed.Contains(node.Id)) continue;

            ModelReply reply;
            try
            {
                reply = ExecuteNode(node, ctx, result);
            }
            catch (Exception exc)   // барьер сбоя: чекпоинт, а не обвал (§8.4)
            {
                result.Status = "failed";
                result.Error = $"NodeCrash:{node.Id}";
                result.State = new Dictionary<string, JsonNode>(ctx.State);
                Emit(result, "node_failed", node: node.Id,
                     detail: exc.Message.Length > 160
                             ? exc.Message[..160] : exc.Message);
                Emit(result, "run_finished",
                     detail: $"сбой узла {node.Id}; прогон возобновим по чекпоинту");
                queue.Insert(0, edge);
                Snapshot(result, ctx, executed, queue, input, memory);
                return result;
            }

            executed.Add(node.Id);
            result.NodesExecuted.Add(node.Id);
            spent += reply.TotalTokens;
            ctx.State["tokens_spent"] = JsonValue.Create(spent);
            if (spent > budget)
            {
                result.Status = "failed";
                result.Error = "TokenBudgetExceeded";
                result.State = new Dictionary<string, JsonNode>(ctx.State);
                Emit(result, "run_finished", detail: "бюджет токенов исчерпан");
                // исходящие рёбра ещё не оценены — «тихая» оценка без событий
                var pending = TakeEdges(node.Id, ctx, result, executed, emit: false);
                pending.AddRange(queue);
                Snapshot(result, ctx, executed, pending, input, memory);
                return result;
            }

            // маршрутизация: оценка исходящих рёбер при завершении узла (§7.2)
            queue.AddRange(TakeEdges(node.Id, ctx, result, executed));
            Snapshot(result, ctx, executed, queue, input, memory);
        }

        // очередь пуста, END не достигнут: тупик либо исчерпанная петля (§5.4)
        result.State = new Dictionary<string, JsonNode>(ctx.State);
        result.Status = "failed";
        if (result.Events.Any(e => e.Type == "loop_guard"))
        {
            result.Error = "LoopLimitExceeded";
            Emit(result, "run_finished", detail: "лимит петли исчерпан, обходной ветки нет");
        }
        else
        {
            result.Error = "DeadEnd";
            Emit(result, "run_finished",
                 detail: "тупик: условные рёбра не дали маршрута к END");
        }
        Snapshot(result, ctx, executed, queue, input, memory);
        return result;
    }

    private void Snapshot(RunResult result, SlotContext ctx, HashSet<string> executed,
                          List<Edge> queue, JsonObject input, JsonObject memory)
    {
        if (Checkpointer is null) return;
        Checkpointer.Save(new Checkpoint
        {
            RunId = result.RunId,
            PipelineId = _spec.Id,
            EdgesFingerprint = EdgesFingerprint.Of(_spec),
            Status = result.Status,
            Error = result.Error,
            Input = (JsonObject)input.DeepClone(),
            Memory = (JsonObject)memory.DeepClone(),
            Nodes = ctx.Nodes.ToDictionary(kv => kv.Key, kv => (JsonObject)kv.Value.DeepClone()),
            State = ctx.State.ToDictionary(kv => kv.Key, kv => kv.Value.DeepClone()),
            NodesExecuted = [.. result.NodesExecuted],
            Executed = [.. executed.OrderBy(x => x)],
            Queue = queue.Select(e => _edgePos[e]).ToList(),
            Events = result.Events.Select(e => new TraceEventRecord
            {
                Type = e.Type, Node = e.Node, Detail = e.Detail,
            }).ToList(),
            GuardFired = result.Events.Any(e => e.Type == "loop_guard"),
        });
    }

    /// <summary>Пустые заглушки для всех {{memory.*}} — визуальный тест без БД.</summary>
    private JsonObject MockMemory()
    {
        var mem = new JsonObject();
        foreach (var node in _spec.Nodes)
            foreach (var key in new[] { "prompt", "task", "payload", "items" })
            {
                if (node.Raw[key] is not JsonValue v || !v.TryGetValue<string>(out var text))
                    continue;
                foreach (Match m in Templates.Pattern.Matches(text))
                {
                    if (m.Groups[1].Value != "memory") continue;
                    var cur = mem;
                    var parts = m.Groups[2].Value.Split('.');
                    foreach (var part in parts[..^1])
                    {
                        if (cur[part] is not JsonObject next)
                        {
                            next = new JsonObject();
                            cur[part] = next;
                        }
                        cur = next;
                    }
                    if (cur[parts[^1]] is null)
                        cur[parts[^1]] = "";
                }
            }
        return mem;
    }

    // ── Шаги ───────────────────────────────────────────────────────────────
    private ModelReply ExecuteNode(Node node, SlotContext ctx, RunResult result)
    {
        Emit(result, "node_started", node: node.Id, detail: node.Type);
        JsonObject out_;
        ModelReply reply;
        var raw = node.Raw;
        switch (node.Type)
        {
            case "llm":
            {
                var prompt = ctx.Resolve(raw["prompt"]?.GetValue<string>() ?? "");
                var outputFormat = (raw["output"]?["format"]?.GetValue<string>()) ?? "text";
                reply = Registry.GatewayFor(node.Model ?? "").Complete(node.Id, prompt, outputFormat);
                out_ = outputFormat == "json" ? reply.AsJson()
                                              : new JsonObject { ["text"] = reply.Text };
                break;
            }
            case "agent":
            {
                var task = ctx.Resolve(raw["task"]?.GetValue<string>() ?? "");
                reply = Registry.GatewayFor(node.Model ?? "").Complete(node.Id, task);
                out_ = new JsonObject
                {
                    ["report"] = reply.Text,
                    ["changed_files"] = new JsonArray(),
                    ["verdict"] = "approve",
                };
                break;
            }
            case "tool":
            {
                out_ = new JsonObject
                {
                    ["tool"] = raw["tool"]?.GetValue<string>(),
                    ["payload"] = raw["payload"]?.DeepClone(),
                    ["result"] = "ok",
                };
                if (Registry.Mock is { } mock
                    && mock.Fixtures.TryGetValue(node.Id, out var fixture))
                {
                    // фикстура заменяет результат инструмента — контрактные тесты
                    try
                    {
                        if (JsonNode.Parse(fixture) is JsonObject fix)
                            foreach (var kv in fix)
                                out_[kv.Key] = kv.Value?.DeepClone();
                    }
                    catch (Exception)
                    {
                        out_["result"] = fixture;
                    }
                }
                reply = new ModelReply("ok");
                break;
            }
            case "reduce":
                out_ = new JsonObject
                {
                    ["strategy"] = raw["strategy"]?.DeepClone(),
                    ["value"] = "reduced",
                };
                reply = new ModelReply("reduced");
                break;
            case "router":
            {
                var value = ctx.Resolve(raw["expr"]?.GetValue<string>() ?? "");
                out_ = new JsonObject { ["value"] = value };
                reply = new ModelReply(value);
                break;
            }
            default:   // map и human — каркас, полный смысл на этапах 5 и 6
                out_ = new JsonObject { ["stub"] = node.Type };
                reply = new ModelReply(node.Type);
                break;
        }
        ctx.Nodes[node.Id] = out_;
        result.NodeOutputs[node.Id] = out_;
        Emit(result, "node_finished", node: node.Id,
             detail: $"keys={string.Join(", ", out_.Select(kv => kv.Key).OrderBy(k => k, StringComparer.Ordinal))}");
        return reply;
    }

    /// <summary>{{nodes.x.field}} == 'value' — семантика как в CONDITION_RE.</summary>
    private static bool ConditionHolds(string when, SlotContext ctx)
    {
        var m = ConditionRe().Match(when.Trim());
        if (!m.Success) return false;
        var actual = ctx.Nodes.TryGetValue(m.Groups[1].Value, out var node)
                     ? node[m.Groups[2].Value] : null;
        var actualStr = actual switch
        {
            null => "None",                    // str(None) в Python-ядре
            JsonValue v when v.TryGetValue<string>(out var s) => s,
            _ => actual.ToString() ?? "",
        };
        return actualStr == m.Groups[3].Value;
    }

    private static void Emit(RunResult result, string type, string? node = null,
                             string? detail = null) =>
        result.Events.Add(new TraceEvent { Type = type, Node = node, Detail = detail });

    // ── Точка входа dry-run (визуальный тест / контрактные тесты) ──────────
    public static RunResult DryRun(PipelineSpec spec, JsonObject? input,
                                   EchoMock? mock = null,
                                   ICheckpointer? checkpointer = null,
                                   string? runId = null, string? resumeRunId = null)
    {
        var runner = new GraphRunner(spec, checkpointer);
        if (mock is not null) runner.Registry.Mock = mock;
        return runner.Run(input, runId, resumeRunId);
    }
}
