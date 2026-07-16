using Temporalio.Activities;
using Temporalio.Workflows;

namespace TemporalAuthPoc;

public static class GreetingActivities
{
    [Activity]
    public static string ComposeGreeting(string name) => $"Hello, {name}!";
}

[Workflow]
public class GreetingWorkflow
{
    private string name = "nobody";
    private bool proceed;

    [WorkflowRun]
    public async Task<string> RunAsync(string initialName)
    {
        name = initialName;

        // Wait up to 5 minutes for an optional rename signal, then greet.
        await Workflow.WaitConditionAsync(() => proceed, TimeSpan.FromMinutes(5));

        return await Workflow.ExecuteActivityAsync(
            () => GreetingActivities.ComposeGreeting(name),
            new ActivityOptions { StartToCloseTimeout = TimeSpan.FromSeconds(30) });
    }

    [WorkflowSignal]
    public Task SetNameAsync(string newName)
    {
        name = newName;
        proceed = true;
        return Task.CompletedTask;
    }

    [WorkflowQuery]
    public string CurrentName() => name;
}
