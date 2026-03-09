using Azure.Identity;
using Azure.Messaging.ServiceBus;
using Microsoft.Azure.Cosmos;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

var host = new HostBuilder()
    .ConfigureAppConfiguration((context, config) =>
    {
        config.AddJsonFile("appsettings.json", optional: true, reloadOnChange: true)
              .AddJsonFile("local.settings.json", optional: true, reloadOnChange: true)
              .AddEnvironmentVariables();
    })
    .ConfigureFunctionsWorkerDefaults()
    .ConfigureServices((context, services) =>
    {
        services.Configure<CdcSettings>(context.Configuration.GetSection("CdcSettings"));

        services.AddSingleton(sp =>
        {
            var configuration = sp.GetRequiredService<IConfiguration>();
            var serviceBusNamespace = configuration["ServiceBusNamespace"]
                                      ?? throw new InvalidOperationException("ServiceBusNamespace is missing.");

            return new ServiceBusClient(serviceBusNamespace, new DefaultAzureCredential());
        });

        services.AddSingleton(sp =>
        {
            var configuration = sp.GetRequiredService<IConfiguration>();
            var endpoint = configuration["CosmosDbAccountEndpoint"]
                           ?? throw new InvalidOperationException("CosmosDbAccountEndpoint is missing.");

            return new CosmosClient(endpoint, new DefaultAzureCredential());
        });

        services.AddSingleton<ICosmosCheckpointStore, CosmosCheckpointStore>();
        services.AddSingleton<CdcPollingService>();
    })
    .Build();

await host.RunAsync();
