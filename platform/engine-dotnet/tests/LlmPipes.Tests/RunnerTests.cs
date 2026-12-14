// Контрактные тесты C#-движка (этап 4, DoD §7.2: те же DSL — те же структуры
// результатов). Сценарии зеркалируют tests/test_runner.py и test_checkpoints.py
// Python-движка: одобрение, петля, лимит, тупик, бюджет, сбой и resume.
using System.Text.Json.Nodes;
using LlmPipes.Core;
using Xunit;

namespace LlmPipes.Tests;

public sealed class RunnerTests
{
    private static JsonObject LoadJson(string name) =>
        JsonNode.Parse(File.ReadAllText(Path.Combine("examples", name)))!.AsObject();

    private static readonly JsonObject DocReview = LoadJson("doc-review.json");
    private static readonly JsonObject CodeReview = LoadJson("code-review.json");
    private static readonly JsonObject DocInput = LoadJson("doc-review.input.json");

    private const string NeedsFix =
        "{\"verdict\": \"needs_fix\", \"notes\": \"поправь\"}";
    private const string Approved =
        "{\"verdict\": \"approved\", \"notes\": \"ок\"}";

    private static JsonObject Clone(JsonObject o) => (JsonObject)o.DeepClone();

    // ── doc-review: те же сценарии, что у Python-ядра ─────────────────────

    [Fact]
    public void DocReview_Approved_RunsWithoutTokens()
    {
        var spec = Dsl.CompileSpec(DocReview);
        var result = GraphRunner.DryRun(spec, Clone(DocInput),
            mock: new EchoMock("fixture") { Fixtures = { ["critique"] = Approved } });
        Assert.Equal("success", result.Status);
        Assert.Equal(new[] { "draft", "critique" }, result.NodesExecuted);
        Assert.Equal(0, result.State["tokens_spent"].GetValue<long>());
        // трасса побайтово совпадает с Python-ядром (§7.2)
        Assert.Equal(
            "run_started,edge_taken,node_started,node_finished,edge_taken," +
            "node_started,node_finished,edge_skipped,edge_taken,run_finished",
            string.Join(",", result.EventTypes));
    }

    [Fact]
    public void DocReview_LoopTakesFixBranch()
    {
        var spec = Dsl.CompileSpec(DocReview);
        var result = GraphRunner.DryRun(spec, Clone(DocInput),
            mock: new EchoMock().WithVerdicts("critique", NeedsFix, Approved));
        Assert.Equal("success", result.Status);
        Assert.Equal(new[] { "draft", "critique", "fix", "draft", "critique" },
                     result.NodesExecuted);
        Assert.Equal(1L, result.State["iterations"].GetValue<long>());
        Assert.Contains(result.EventTypes, t => t == "loop_iteration");
    }

    [Fact]
    public void DocReview_LoopLimitStops()
    {
        var spec = Dsl.CompileSpec(DocReview);
        var result = GraphRunner.DryRun(spec, Clone(DocInput),
            mock: new EchoMock("fixture") { Fixtures = { ["critique"] = NeedsFix } });
        Assert.Equal("failed", result.Status);
        Assert.Equal("LoopLimitExceeded", result.Error);
        Assert.Equal(3L, result.State["iterations"].GetValue<long>());
        Assert.Equal(3, result.NodesExecuted.Count(n => n == "fix"));
        Assert.Equal("fix", result.NodesExecuted[^1]);
        Assert.Contains(result.EventTypes, t => t == "loop_guard");
    }

    [Fact]
    public void DocReview_DeadEndWithoutFixtures()
    {
        var spec = Dsl.CompileSpec(DocReview);
        var result = GraphRunner.DryRun(spec, Clone(DocInput));   // эхо, без вердикта
        Assert.Equal("failed", result.Status);
        Assert.Equal("DeadEnd", result.Error);
    }

    [Fact]
    public void DocReview_BudgetExceededFailsRun()
    {
        var doc = Clone(DocReview);
        doc["budget_tokens"] = 1L;
        var spec = Dsl.CompileSpec(doc);
        var result = GraphRunner.DryRun(spec, Clone(DocInput), mock: new CostlyMock());
        Assert.Equal("failed", result.Status);
        Assert.Equal("TokenBudgetExceeded", result.Error);
        Assert.Equal(new[] { "draft" }, result.NodesExecuted);
        // у исчерпавшего бюджет узла нет событий рёбер — как в ядре
        Assert.Equal(
            "run_started,edge_taken,node_started,node_finished,run_finished",
            string.Join(",", result.EventTypes));
    }

    private sealed class CostlyMock : EchoMock
    {
        public override ModelReply Complete(string nodeId, string prompt,
                                            string outputFormat = "text")
        {
            Calls.Add(nodeId);
            return new ModelReply(prompt, TotalTokens: 5000);
        }
    }

    // ── code-review: листинг 2 на моках ───────────────────────────────────

    [Fact]
    public void CodeReview_RunsOnMocks()
    {
        var spec = Dsl.CompileSpec(CodeReview);
        var input = new JsonObject { ["task"] = "добавь валидацию", ["repo"] = "platform" };
        var result = GraphRunner.DryRun(spec, input,
            mock: new EchoMock("fixture")
            {
                Fixtures = { ["collect_diff"] = "{\"diff\": \"+42 строки\"}" },
            });
        Assert.Equal("success", result.Status);
        Assert.Equal(new[] { "implement", "collect_diff", "review", "commit" },
                     result.NodesExecuted);
        // вердикт approve отклоняет условную петлю request_changes
        Assert.False(result.State.ContainsKey("fix_rounds"));
        Assert.Equal(0, result.State["tokens_spent"].GetValue<long>());
    }

    // ── Чекпоинты: сбой и возобновление (§8.4) ────────────────────────────

    [Fact]
    public void Crash_SavesCheckpoint_AndResumeCompletes()
    {
        var spec = Dsl.CompileSpec(DocReview);
        var checkpointer = new MemoryCheckpointer();
        var r1 = GraphRunner.DryRun(spec, Clone(DocInput),
            mock: new EchoMock("fixture")
            {
                Fixtures = { ["critique"] = NeedsFix },
                FailOn = { "fix" },
            },
            checkpointer: checkpointer, runId: "r1");
        Assert.Equal("failed", r1.Status);
        Assert.Equal("NodeCrash:fix", r1.Error);
        Assert.Equal(new[] { "draft", "critique" }, r1.NodesExecuted);

        var saved = checkpointer.Runs["r1"];
        Assert.Equal("failed", saved.Status);
        Assert.Equal(2, saved.Nodes.Count);
        var fixEdge = spec.Edges.Select((e, i) => (e, i))
            .First(p => p.e.From == "critique" && p.e.To == "fix").i;
        Assert.Equal(new[] { fixEdge }, saved.Queue);   // в очереди только оно

        var mock2 = new EchoMock("fixture") { Fixtures = { ["critique"] = Approved } };
        var r2 = GraphRunner.DryRun(spec, input: null, mock: mock2,
            checkpointer: checkpointer, resumeRunId: "r1");
        Assert.Equal("success", r2.Status);
        Assert.True(r2.Resumed);
        Assert.Equal(new[] { "draft", "critique", "fix", "draft", "critique" },
                     r2.NodesExecuted);
        Assert.Equal(1, r2.State["iterations"].GetValue<long>());
        // готовые узлы не повторяются — только fix и потомки
        Assert.Equal(new[] { "fix", "draft", "critique" }, mock2.Calls);
    }

    [Fact]
    public void Crash_MidLoop_PreservesCounters()
    {
        var spec = Dsl.CompileSpec(DocReview);
        var checkpointer = new MemoryCheckpointer();
        var r1 = GraphRunner.DryRun(spec, Clone(DocInput),
            mock: new EchoMock
            {
                FailOnCall = { ["fix"] = 2 },
            }.WithVerdicts("critique", NeedsFix, NeedsFix),
            checkpointer: checkpointer, runId: "mid");
        Assert.Equal("NodeCrash:fix", r1.Error);
        Assert.Equal(1L, r1.State["iterations"].GetValue<long>());

        var r2 = GraphRunner.DryRun(spec, input: null,
            mock: new EchoMock().WithVerdicts("critique", Approved),
            checkpointer: checkpointer, resumeRunId: "mid");
        Assert.Equal("success", r2.Status);
        Assert.Equal(2L, r2.State["iterations"].GetValue<long>());   // счётчик продолжился
        Assert.Equal(new[] { "draft", "critique", "fix", "draft",
                             "critique", "fix", "draft", "critique" },
                     r2.NodesExecuted);
    }

    [Fact]
    public void Resume_RejectsChangedSchema()
    {
        var spec = Dsl.CompileSpec(DocReview);
        var checkpointer = new MemoryCheckpointer();
        GraphRunner.DryRun(spec, Clone(DocInput),
            mock: new EchoMock("fixture") { Fixtures = { ["critique"] = Approved } },
            checkpointer: checkpointer, runId: "r1");

        var changed = Clone(DocReview);
        changed["nodes"]!.AsArray().Add(new JsonObject
        {
            ["id"] = "polish", ["type"] = "llm", ["model"] = "author-strong",
            ["prompt"] = "Финальная правка",
        });
        changed["edges"]!.AsArray().Add(new JsonObject
        {
            ["from"] = "critique", ["to"] = "polish",
        });
        var runner = new GraphRunner(Dsl.CompileSpec(changed), checkpointer);
        var ex = Assert.Throws<InvalidOperationException>(
            () => runner.Run(resumeRunId: "r1"));
        Assert.Contains("несовместим", ex.Message);
    }

    [Fact]
    public void Resume_RejectsOldCheckpointFormat()
    {
        var spec = Dsl.CompileSpec(DocReview);
        var checkpointer = new MemoryCheckpointer();
        GraphRunner.DryRun(spec, Clone(DocInput),
            mock: new EchoMock("fixture") { Fixtures = { ["critique"] = NeedsFix } },
            checkpointer: checkpointer, runId: "old");
        checkpointer.Runs["old"].Version = 1;    // симуляция формата v1

        var runner = new GraphRunner(spec, checkpointer);
        var ex = Assert.Throws<InvalidOperationException>(
            () => runner.Run(resumeRunId: "old"));
        Assert.Contains("формате", ex.Message);
    }

    [Fact]
    public void Resume_CompletedRun_ShortCircuits()
    {
        var spec = Dsl.CompileSpec(DocReview);
        var checkpointer = new MemoryCheckpointer();
        GraphRunner.DryRun(spec, Clone(DocInput),
            mock: new EchoMock("fixture") { Fixtures = { ["critique"] = Approved } },
            checkpointer: checkpointer, runId: "done");

        var mock2 = new EchoMock("fixture") { Fixtures = { ["critique"] = Approved } };
        var r2 = GraphRunner.DryRun(spec, input: null, mock: mock2,
            checkpointer: checkpointer, resumeRunId: "done");
        Assert.Equal("success", r2.Status);
        Assert.True(r2.Resumed);
        Assert.Empty(mock2.Calls);   // ни одного вызова модели
    }

    [Fact]
    public void BudgetCheckpoint_ResumesWithRaisedBudget()
    {
        var tight = Clone(DocReview);
        tight["budget_tokens"] = 1L;
        var checkpointer = new MemoryCheckpointer();
        var r1 = GraphRunner.DryRun(Dsl.CompileSpec(tight), Clone(DocInput),
            mock: new CostlyMock(), checkpointer: checkpointer, runId: "budget");
        Assert.Equal("TokenBudgetExceeded", r1.Error);

        var raised = Clone(DocReview);     // рёбра не менялись — снимок совместим
        raised["budget_tokens"] = 1_000_000_000L;
        var r2 = GraphRunner.DryRun(Dsl.CompileSpec(raised), input: null,
            mock: new EchoMock("fixture") { Fixtures = { ["critique"] = Approved } },
            checkpointer: checkpointer, resumeRunId: "budget");
        Assert.Equal("success", r2.Status);
        Assert.Equal(new[] { "draft", "critique" }, r2.NodesExecuted);
        Assert.Equal(5000L, r2.State["tokens_spent"].GetValue<long>());
    }

    // ── Хранилище чекпоинтов ──────────────────────────────────────────────

    [Fact]
    public void JsonFileCheckpointer_Roundtrip()
    {
        var dir = Path.Combine(Path.GetTempPath(), "llmpipes-cp-" + Guid.NewGuid().ToString("N"));
        var store = new JsonFileCheckpointer(dir);
        var cp = new Checkpoint
        {
            RunId = "demo", PipelineId = "p", EdgesFingerprint = "abc",
            Status = "running", Input = new JsonObject { ["x"] = 1 },
            Memory = [], Nodes = new Dictionary<string, JsonObject>
            {
                ["draft"] = new JsonObject { ["text"] = "ok" },
            },
            State = new Dictionary<string, JsonNode> { ["iterations"] = 2L },
            NodesExecuted = ["draft"], Executed = ["draft"], Queue = [1, 0],
            Events = [new TraceEventRecord { Type = "run_started", Detail = "p" }],
        };
        store.Save(cp);
        Assert.True(File.Exists(Path.Combine(dir, "demo.json")));
        Assert.Equal(new[] { "demo" }, store.Runs());

        var restored = store.Load("demo");
        Assert.NotNull(restored);
        Assert.Equal("demo", restored.RunId);
        Assert.Equal("abc", restored.EdgesFingerprint);
        Assert.Equal(2L, restored.State["iterations"].GetValue<long>());
        Assert.Equal(new[] { 1, 0 }, restored.Queue);
        Assert.Null(store.Load("missing"));
    }

    // ── Валидатор: семантика (структуру проверяет JSON-схема в Python CI) ─

    [Fact]
    public void Validator_LoopRequiresLimit()
    {
        var doc = Clone(DocReview);
        doc["edges"]!.AsArray()
            .OfType<JsonObject>()
            .Single(e => e["loop"] is not null)["loop"]!.AsObject().Remove("max_iterations");
        var result = Dsl.ValidateSemantics(Dsl.CompileSpec(doc));
        Assert.Contains(result.Errors, e => e.Code == ErrorCode.LoopNoLimit);
    }

    [Fact]
    public void Validator_UnknownModelRejected()
    {
        var doc = Clone(DocReview);
        doc["nodes"]!.AsArray().OfType<JsonObject>()
            .Single(n => n["id"]!.GetValue<string>() == "draft")["model"] = "nope";
        var result = Dsl.ValidateSemantics(Dsl.CompileSpec(doc));
        Assert.Contains(result.Errors, e => e.Code == ErrorCode.UnknownModel);
    }

    [Fact]
    public void Validator_RouteConflictRejected()
    {
        var doc = Clone(DocReview);
        doc["edges"]!.AsArray()
            .OfType<JsonObject>()
            .Single(e => e["to"]!.GetValue<string>() == "fix")["when"] =
                "{{nodes.critique.verdict}} == 'approved'";
        var result = Dsl.ValidateSemantics(Dsl.CompileSpec(doc));
        Assert.Contains(result.Errors, e => e.Code == ErrorCode.RouteConflict);
    }

    [Fact]
    public void Validator_ExamplesPass()
    {
        Assert.True(Dsl.ValidateSemantics(Dsl.CompileSpec(DocReview)).Ok);
        Assert.True(Dsl.ValidateSemantics(Dsl.CompileSpec(CodeReview)).Ok);
    }

    // ── Шаблоны (§5.3) ────────────────────────────────────────────────────

    [Fact]
    public void Templates_ResolveAllSlots()
    {
        var ctx = new SlotContext
        {
            Input = new JsonObject { ["document"] = "Текст" },
            Nodes = new Dictionary<string, JsonObject>
            {
                ["draft"] = new JsonObject { ["text"] = "Черновик" },
            },
            State = new Dictionary<string, JsonNode> { ["iterations"] = 1 },
            Memory = new JsonObject
            {
                ["project"] = new JsonObject { ["summary"] = "Соглашения" },
            },
        };
        Assert.Equal("Текст | Черновик | 1 | Соглашения",
            ctx.Resolve("{{input.document}} | {{nodes.draft.text}} | " +
                        "{{state.iterations}} | {{memory.project.summary}}"));
    }

    [Fact]
    public void Templates_UnknownSlotThrows()
    {
        var ctx = new SlotContext
        {
            Input = [], Nodes = [], State = [], Memory = [],
        };
        Assert.Throws<UnknownSlotException>(() => ctx.Resolve("{{input.missing}}"));
    }
}
