// Разбор DSL v1.1 и семантический валидатор (план, §10.2) — порт Python-ядра.
// Структурная проверка по JSON-схеме выполняется Python-сторной (CI);
// здесь — семантика: уникальность узлов, достижимость END, лимиты петель,
// непересекающиеся условия, разрешимость подстановок, модели и MCP-белый список.
using System.Text.RegularExpressions;
using System.Text.Json.Nodes;

namespace LlmPipes.Core;

public partial class Dsl
{
    [GeneratedRegex(@"\{\{\s*([a-z_]+)\.([a-zA-Z0-9_.]+)\s*\}\}")]
    private static partial Regex TemplateRe();

    [GeneratedRegex(@"^\{\{\s*nodes\.([a-z0-9_]+)\.([a-z0-9_]+)\s*\}\}\s*==\s*'([^']*)'")]
    private static partial Regex ConditionRe();

    /// <summary>Разобрать документ DSL в PipelineSpec (структура уже проверена схемой).</summary>
    public static PipelineSpec CompileSpec(JsonObject doc)
    {
        var nodes = (doc["nodes"] as JsonArray ?? [])
            .Select(n => n!.AsObject())
            .Select(n => new Node
            {
                Id = n["id"]!.GetValue<string>(),
                Type = n["type"]!.GetValue<string>(),
                Model = n["model"]?.GetValue<string>(),
                Raw = n,
            }).ToList();
        var edges = (doc["edges"] as JsonArray ?? [])
            .Select(e => e!.AsObject())
            .Select(e => new Edge
            {
                From = e["from"]!.GetValue<string>(),
                To = e["to"]!.GetValue<string>(),
                When = e["when"]?.GetValue<string>(),
                Loop = e["loop"] as JsonObject,
            }).ToList();
        return new PipelineSpec
        {
            Id = doc["id"]!.GetValue<string>(),
            Name = doc["name"]!.GetValue<string>(),
            Nodes = nodes,
            Edges = edges,
            Models = doc["models"] as JsonObject ?? [],
            McpServers = doc["mcp_servers"] as JsonObject ?? [],
            Memory = doc["memory"] as JsonObject,
            ChangeJournal = doc["change_journal"] as JsonObject,
            BudgetTokens = JsonEx.AsLong(doc["budget_tokens"]),
            Raw = doc,
        };
    }

    /// <summary>Семантическая проверка документа: ошибки собираются все сразу.</summary>
    public static ValidationResult ValidateSemantics(PipelineSpec spec)
    {
        var result = new ValidationResult();
        CheckUnique(spec, result);
        CheckGraph(spec, result);
        CheckModels(spec, result);
        CheckTemplates(spec, result);
        CheckMcp(spec, result);
        CheckRouters(spec, result);
        return result;
    }

    private static void CheckUnique(PipelineSpec spec, ValidationResult result)
    {
        var seen = new HashSet<string>();
        foreach (var n in spec.Nodes)
        {
            if (!seen.Add(n.Id))
                result.Add(ErrorCode.DupNode, $"nodes/{n.Id}",
                    $"повторяющийся идентификатор узла: {n.Id}");
        }
    }

    private static void CheckGraph(PipelineSpec spec, ValidationResult result)
    {
        var ids = spec.Nodes.Select(n => n.Id).ToHashSet();
        foreach (var e in spec.Edges)
        {
            if (e.From != "START" && !ids.Contains(e.From))
                result.Add(ErrorCode.UnknownNode, $"edges/{e.From}->{e.To}",
                    $"источник ребра не существует: {e.From}");
            if (e.To != "END" && !ids.Contains(e.To))
                result.Add(ErrorCode.UnknownNode, $"edges/{e.From}->{e.To}",
                    $"цель ребра не существует: {e.To}");
        }
        if (spec.Edges.All(e => e.From != "START"))
        {
            result.Add(ErrorCode.NoStart, "edges", "нет рёбер из START");
            return;
        }
        var reach = Reachable(spec);
        if (!reach.Contains("END"))
            result.Add(ErrorCode.NoEnd, "edges", "END недостижим из START");
        foreach (var n in spec.Nodes)
            if (!reach.Contains(n.Id))
                result.Add(ErrorCode.Unreachable, $"nodes/{n.Id}",
                    $"узел недостижим из START: {n.Id}");
        foreach (var e in spec.Edges)
            if (e.IsLoop && (e.Loop is null || e.Loop["max_iterations"] is null))
                result.Add(ErrorCode.LoopNoLimit, $"edges/{e.From}->{e.To}",
                    "у петли нет max_iterations");
        var loopsBySrc = spec.Edges.Where(e => e.IsLoop).GroupBy(e => e.From);
        foreach (var group in loopsBySrc)
            if (group.Count() > 1)
                result.Add(ErrorCode.LoopOverlap, $"nodes/{group.Key}",
                    $"несколько активных петель из узла {group.Key}: "
                    + string.Join(", ", group.Select(l => $"{l.From}->{l.To}")));
    }

    private static HashSet<string> Reachable(PipelineSpec spec)
    {
        var reach = new HashSet<string>();
        var queue = new Queue<string>();
        queue.Enqueue("START");
        while (queue.Count > 0)
        {
            var cur = queue.Dequeue();
            foreach (var e in spec.Outgoing(cur))
                if (reach.Add(e.To) && e.To != "END")
                    queue.Enqueue(e.To);
        }
        return reach;
    }

    private static void CheckModels(PipelineSpec spec, ValidationResult result)
    {
        foreach (var n in spec.Nodes)
            if (n.Type is "llm" or "agent" && n.Model is not null
                && spec.Models[n.Model] is null)
                result.Add(ErrorCode.UnknownModel, $"nodes/{n.Id}/model",
                    $"неизвестный псевдоним модели: {n.Model}");
    }

    private static void CheckTemplates(PipelineSpec spec, ValidationResult result)
    {
        var ids = spec.Nodes.Select(n => n.Id).ToHashSet();
        var inputFields = InputFields(spec);
        foreach (var n in spec.Nodes)
            foreach (var (field, text) in TemplatesOf(n))
            {
                if (string.IsNullOrEmpty(text)) continue;
                foreach (Match m in TemplateRe().Matches(text))
                {
                    var (ok, detail) = ResolveTemplateRef(
                        m.Groups[1].Value, m.Groups[2].Value, ids, inputFields, spec);
                    if (!ok)
                        result.Add(ErrorCode.BadTemplate, $"nodes/{n.Id}/{field}",
                            $"неразрешённая подстановка {{{{{m.Groups[1].Value}.{m.Groups[2].Value}}}}}: {detail}");
                }
            }
    }

    private static IEnumerable<(string field, string? text)> TemplatesOf(Node n)
    {
        if (n.Raw["prompt"] is JsonValue p && p.TryGetValue<string>(out var prompt))
            yield return ("prompt", prompt);
        if (n.Raw["payload"] is JsonValue pl && pl.TryGetValue<string>(out var payload))
            yield return ("payload", payload);
        if (n.Type == "agent" && n.Raw["task"] is JsonValue t
            && t.TryGetValue<string>(out var task))
            yield return ("task", task);
        if (n.Type == "map" && n.Raw["items"] is JsonValue i
            && i.TryGetValue<string>(out var items))
            yield return ("items", items);
    }

    private static (bool, string) ResolveTemplateRef(string kind, string rest,
        HashSet<string> ids, HashSet<string> inputFields, PipelineSpec spec)
    {
        switch (kind)
        {
            case "input":
                return (inputFields.Contains(rest.Split('.')[0]) || inputFields.Contains(rest),
                        "поля нет в input_schema");
            case "nodes":
                var ref0 = rest.Split('.')[0];
                return (ids.Contains(ref0), $"узла {ref0} не существует");
            case "state":
                return (true, "");   // счётчики итераций создаёт исполнитель
            case "memory":
                if (spec.Memory is null)
                    return (false, "блок memory не задан в DSL");
                var scope = rest.Split('.')[0];
                if (scope is not ("run" or "pipeline" or "project" or "user"))
                    return (false, $"неизвестная область памяти: {scope}");
                return (true, "");
            default:
                return (false, $"неизвестный источник подстановки: {kind}");
        }
    }

    private static HashSet<string> InputFields(PipelineSpec spec)
    {
        var props = spec.Raw["input_schema"]?["properties"] as JsonObject;
        return props?.Select(kv => kv.Key).ToHashSet() ?? [];
    }

    private static void CheckMcp(PipelineSpec spec, ValidationResult result)
    {
        foreach (var n in spec.Nodes)
        {
            if (n.Type != "tool") continue;
            var connector = n.Raw["connector"]?.GetValue<string>();
            if (connector != "mcp") continue;
            var server = n.Raw["server"]?.GetValue<string>();
            if (server is null || spec.McpServers[server] is null)
            {
                result.Add(ErrorCode.McpNotAllowed, $"nodes/{n.Id}/server",
                    $"MCP-сервер не из белого списка: {server}");
                continue;
            }
            var allowed = (spec.McpServers[server] as JsonObject)?["tools"] as JsonArray;
            var tool = n.Raw["tool"]?.GetValue<string>();
            // tools не задан → разрешены все инструменты сервера (раздел 5.5)
            if (allowed is not null && tool is not null
                && allowed.All(t => t?.GetValue<string>() != tool))
                result.Add(ErrorCode.McpNotAllowed, $"nodes/{n.Id}/tool",
                    $"инструмент {tool} не входит в белый список сервера {server}");
        }
    }

    private static void CheckRouters(PipelineSpec spec, ValidationResult result)
    {
        var sources = spec.Nodes.Select(n => n.Id).Append("START");
        foreach (var src in sources)
        {
            var conds = new List<(string nodeRef, string field, string value, string to)>();
            foreach (var e in spec.Outgoing(src))
            {
                if (e.When is null) continue;
                var m = ConditionRe().Match(e.When.Trim());
                if (m.Success)
                    conds.Add((m.Groups[1].Value, m.Groups[2].Value,
                               m.Groups[3].Value, e.To));
            }
            var seen = new Dictionary<(string, string, string), string>();
            foreach (var (nodeRef, field, value, to) in conds)
            {
                var key = (nodeRef, field, value);
                if (seen.TryGetValue(key, out var prev) && prev != to)
                    result.Add(ErrorCode.RouteConflict, $"edges/{src}",
                        $"пересекающиеся условия: {nodeRef}.{field} == '{value}' " +
                        $"ведёт и в {prev}, и в {to}");
                seen[key] = to;
            }
        }
    }
}
