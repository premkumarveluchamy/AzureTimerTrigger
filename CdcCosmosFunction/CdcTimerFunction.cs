using Microsoft.Azure.Functions.Worker;
using Microsoft.Extensions.Logging;

public sealed class CdcTimerFunction
{
    private readonly CdcPollingService _service;
    private readonly ILogger<CdcTimerFunction> _logger;

    public CdcTimerFunction(CdcPollingService service, ILogger<CdcTimerFunction> logger)
    {
        _service = service;
        _logger = logger;
    }

    [Function("CdcTimerFunction")]
    public async Task RunAsync(
        [TimerTrigger("%PollInterval%", RunOnStartup = false, UseMonitor = true)] TimerInfo timerInfo,
        CancellationToken cancellationToken)
    {
        _logger.LogInformation("CDC timer started at {UtcNow}. IsPastDue={IsPastDue}",
            DateTime.UtcNow, timerInfo.IsPastDue);

        await _service.ProcessAllDatabasesAsync(cancellationToken);

        _logger.LogInformation("CDC timer finished at {UtcNow}", DateTime.UtcNow);
    }
}
