using Microsoft.Extensions.Logging;
using Temporalio.Client;
using Temporalio.Exceptions;
using Temporalio.Worker;
using TemporalAuthPoc;

// ---------------------------------------------------------------------------
// Temporal Cloud auth & RBAC PoC
//
// Auth is configured via environment variables:
//   TEMPORAL_ADDRESS    e.g. ns-alpha.a1b2c.tmprl.cloud:7233
//   TEMPORAL_NAMESPACE  e.g. ns-alpha.a1b2c
//   TEMPORAL_API_KEY    API key secret            (API key auth)
//   TEMPORAL_TLS_CERT   path to client cert PEM   (mTLS auth)
//   TEMPORAL_TLS_KEY    path to client key PEM    (mTLS auth)
//
// Commands:
//   smoke                       connect + describe namespace (proves auth)
//   worker                      run a worker (proves Write: task queue poll)
//   start [name]                start GreetingWorkflow (proves Write: start)
//   signal <workflow-id> <name> signal a workflow (Write)
//   query  <workflow-id>        query a workflow (Read is sufficient)
//   terminate <workflow-id>     terminate a workflow (Write)
//   full-suite                  start -> query -> signal -> await result
//
// Every command prints PASS/FAIL plus the gRPC status on failure, so the
// same binary is used for positive and negative (expect-denied) tests.
// ---------------------------------------------------------------------------

const string TaskQueue = "auth-poc-queue";

var cmd = args.Length > 0 ? args[0].ToLowerInvariant() : "smoke";

try
{
    var client = await ConnectAsync();

    switch (cmd)
    {
        case "smoke":
        {
            var desc = await client.Connection.WorkflowService.DescribeNamespaceAsync(
                new() { Namespace = client.Options.Namespace });
            Pass($"Authenticated. Namespace '{desc.NamespaceInfo.Name}' state: {desc.NamespaceInfo.State}");
            break;
        }

        case "worker":
        {
            using var worker = new TemporalWorker(
                client,
                new TemporalWorkerOptions(TaskQueue)
                    .AddAllActivities(typeof(GreetingActivities), null)
                    .AddWorkflow<GreetingWorkflow>());
            Console.WriteLine($"Worker polling '{TaskQueue}' (Ctrl+C to stop)...");
            using var cts = new CancellationTokenSource();
            Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };
            try
            {
                await worker.ExecuteAsync(cts.Token);
            }
            catch (OperationCanceledException)
            {
                Pass("Worker ran and polled task queue successfully (stopped by user).");
            }
            break;
        }

        case "start":
        {
            var name = args.Length > 1 ? args[1] : "world";
            var id = $"auth-poc-{Guid.NewGuid():N}";
            var handle = await client.StartWorkflowAsync(
                (GreetingWorkflow wf) => wf.RunAsync(name),
                new WorkflowOptions(id: id, taskQueue: TaskQueue));
            Pass($"Started workflow. WorkflowId={handle.Id} RunId={handle.ResultRunId}");
            break;
        }

        case "signal":
        {
            RequireArgs(args, 3, "signal <workflow-id> <new-name>");
            var handle = client.GetWorkflowHandle<GreetingWorkflow>(args[1]);
            await handle.SignalAsync(wf => wf.SetNameAsync(args[2]));
            Pass($"Signaled {args[1]} with name '{args[2]}'");
            break;
        }

        case "query":
        {
            RequireArgs(args, 2, "query <workflow-id>");
            var handle = client.GetWorkflowHandle<GreetingWorkflow>(args[1]);
            var current = await handle.QueryAsync(wf => wf.CurrentName());
            Pass($"Query result: CurrentName='{current}'");
            break;
        }

        case "terminate":
        {
            RequireArgs(args, 2, "terminate <workflow-id>");
            var handle = client.GetWorkflowHandle(args[1]);
            await handle.TerminateAsync("auth-poc RBAC test");
            Pass($"Terminated {args[1]}");
            break;
        }

        case "full-suite":
        {
            // Requires a worker running in another terminal with the same creds.
            var id = $"auth-poc-{Guid.NewGuid():N}";
            var handle = await client.StartWorkflowAsync(
                (GreetingWorkflow wf) => wf.RunAsync("initial"),
                new WorkflowOptions(id: id, taskQueue: TaskQueue));
            Console.WriteLine($"[1/4] start     OK  ({id})");

            var q = await handle.QueryAsync(wf => wf.CurrentName());
            Console.WriteLine($"[2/4] query     OK  (CurrentName='{q}')");

            await handle.SignalAsync(wf => wf.SetNameAsync("Temporal"));
            Console.WriteLine("[3/4] signal    OK");

            var result = await handle.GetResultAsync();
            Console.WriteLine($"[4/4] result    OK  ('{result}')");
            Pass("Full data-plane suite succeeded (start/query/signal/result).");
            break;
        }

        default:
            Console.Error.WriteLine(
                "Unknown command. Use: smoke | worker | start | signal | query | terminate | full-suite");
            Environment.Exit(2);
            break;
    }
}
catch (RpcException ex)
{
    Fail($"gRPC {ex.Code}: {ex.Message}");
}
catch (Exception ex)
{
    Fail($"{ex.GetType().Name}: {ex.Message}");
}

return;

// ---------------------------------------------------------------------------

static async Task<ITemporalClient> ConnectAsync()
{
    var address = Require("TEMPORAL_ADDRESS");
    var ns = Require("TEMPORAL_NAMESPACE");
    var apiKey = Environment.GetEnvironmentVariable("TEMPORAL_API_KEY");
    var certPath = Environment.GetEnvironmentVariable("TEMPORAL_TLS_CERT");
    var keyPath = Environment.GetEnvironmentVariable("TEMPORAL_TLS_KEY");

    var options = new TemporalClientConnectOptions(address)
    {
        Namespace = ns,
        LoggerFactory = LoggerFactory.Create(b => b.AddConsole().SetMinimumLevel(LogLevel.Warning)),
    };

    if (!string.IsNullOrEmpty(apiKey))
    {
        // API key auth: TLS enabled with system CAs, key sent as bearer token.
        Console.WriteLine($"Auth mode: API key | ns={ns} | {address}");
        options.ApiKey = apiKey;
        options.Tls = new();
    }
    else if (!string.IsNullOrEmpty(certPath) && !string.IsNullOrEmpty(keyPath))
    {
        // mTLS auth: present client cert + key.
        Console.WriteLine($"Auth mode: mTLS ({certPath}) | ns={ns} | {address}");
        options.Tls = new TlsOptions
        {
            ClientCert = await File.ReadAllBytesAsync(certPath),
            ClientPrivateKey = await File.ReadAllBytesAsync(keyPath),
        };
    }
    else
    {
        throw new InvalidOperationException(
            "Set TEMPORAL_API_KEY, or TEMPORAL_TLS_CERT + TEMPORAL_TLS_KEY.");
    }

    return await TemporalClient.ConnectAsync(options);
}

static string Require(string env) =>
    Environment.GetEnvironmentVariable(env)
    ?? throw new InvalidOperationException($"Missing required env var {env}");

static void RequireArgs(string[] args, int count, string usage)
{
    if (args.Length < count)
    {
        throw new InvalidOperationException($"Usage: {usage}");
    }
}

static void Pass(string msg)
{
    Console.WriteLine($"PASS: {msg}");
}

static void Fail(string msg)
{
    Console.Error.WriteLine($"FAIL: {msg}");
    Environment.Exit(1);
}
