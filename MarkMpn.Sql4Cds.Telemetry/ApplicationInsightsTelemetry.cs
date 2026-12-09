using System;
using System.Collections.Generic;
using System.Globalization;
using MarkMpn.Sql4Cds.Engine;
using Microsoft.ApplicationInsights;
using Microsoft.ApplicationInsights.Channel;
using Microsoft.ApplicationInsights.DataContracts;
using Microsoft.ApplicationInsights.Extensibility;

namespace MarkMpn.Sql4Cds.Telemetry
{
    internal static class ApplicationInsightsTelemetry
    {
        public static Func<bool> IsEnabled { get; set; } = () => true;

        public static TelemetryClient Client { get; } = CreateClient();

        public static void Attach(Sql4CdsConnection connection)
        {
            connection.Telemetry -= OnTelemetry;
            connection.Telemetry += OnTelemetry;
        }

        private static TelemetryClient CreateClient()
        {
            var configuration = new TelemetryConfiguration
            {
                ConnectionString = "InstrumentationKey=79761278-a908-4575-afbf-2f4d82560da6"
            };
            configuration.TelemetryProcessorChainBuilder.Use(next => new PrivacyTelemetryProcessor(next));
            configuration.TelemetryProcessorChainBuilder.Build();

            var client = new TelemetryClient(configuration);
            client.Context.Component.Version = typeof(Sql4CdsConnection).Assembly.GetName().Version.ToString();
            return client;
        }

        private static void OnTelemetry(object sender, Sql4CdsTelemetryEventArgs args)
        {
            var source = ((Sql4CdsConnection)sender).ApplicationName;
            if (args.Name == "Error")
            {
                ExceptionTelemetry telemetry;
                if (args.Exception != null)
                {
                    telemetry = new ExceptionTelemetry(args.Exception);
                    if (args.Sql != null)
                        telemetry.Properties["Sql"] = args.Sql;
                }
                else
                {
                    telemetry = new ExceptionTelemetry { Message = "_" };
                    telemetry.ExceptionDetailsInfoList[0].TypeName = args.ExceptionType;
                }

                telemetry.Properties["Source"] = source;
                if (args.ErrorNumber.HasValue)
                    telemetry.Properties["ErrorNumber"] = args.ErrorNumber.Value.ToString(CultureInfo.InvariantCulture);
                Client.TrackException(telemetry);
            }
            else if (args.Name == "Execute" || args.Name == "Convert")
            {
                Client.TrackEvent(args.Name, new Dictionary<string, string>
                {
                    ["Source"] = source,
                    ["QueryType"] = args.QueryType
                });
            }
        }

        private sealed class PrivacyTelemetryProcessor : ITelemetryProcessor
        {
            private readonly ITelemetryProcessor _next;

            public PrivacyTelemetryProcessor(ITelemetryProcessor next)
            {
                _next = next;
            }

            public void Process(ITelemetry item)
            {
                if (!IsEnabled())
                    return;

                item.Context.Cloud.RoleName = null;
                item.Context.Cloud.RoleInstance = null;
                _next.Process(item);
            }
        }
    }
}
