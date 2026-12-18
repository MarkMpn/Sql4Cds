using System;
using System.Collections.Generic;
using System.Linq;
using MarkMpn.Sql4Cds.Engine;
using MarkMpn.Sql4Cds.LanguageServer.Configuration;
using MarkMpn.Sql4Cds.LanguageServer.Connection;
using MarkMpn.Sql4Cds.Telemetry;
using MarkMpn.Sql4Cds.TestsBase.NetCore;
using Microsoft.ApplicationInsights.Channel;
using Microsoft.ApplicationInsights.DataContracts;
using Microsoft.VisualStudio.LanguageServer.Protocol;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using Newtonsoft.Json;
using Newtonsoft.Json.Linq;

namespace MarkMpn.Sql4Cds.LanguageServer.Tests
{
    [TestClass]
    [DoNotParallelize]
    public class TelemetryTests : FakeXrmEasyTestsBase
    {
        private static readonly Uri _ownerUri = new Uri("sql4cdS://test");

        private Sql4CdsSettings _previousSettings;
        private ITelemetryChannel _previousChannel;
        private RecordingChannel _channel;
        private ConnectionManager _manager;
        private string _previousRoleName;
        private string _previousRoleInstance;

        [TestInitialize]
        public void SetUpTelemetry()
        {
            _manager = new ConnectionManager(null, null, null) { ApplicationName = "Test LSP" };
            _previousSettings = Sql4CdsSettings.Instance;
            Sql4CdsSettings.Instance = new Sql4CdsSettings();
            _previousChannel = ApplicationInsightsTelemetry.Client.TelemetryConfiguration.TelemetryChannel;
            _channel = new RecordingChannel();
            ApplicationInsightsTelemetry.Client.TelemetryConfiguration.TelemetryChannel = _channel;
            _previousRoleName = ApplicationInsightsTelemetry.Client.Context.Cloud.RoleName;
            _previousRoleInstance = ApplicationInsightsTelemetry.Client.Context.Cloud.RoleInstance;
            _manager._dataSources[_dataSource.Name] = new DataSourceWithInfo(_dataSource.Connection, "https://example.crm.dynamics.com", null, _dataSource.Name);
            _manager._connectedDataSource[_ownerUri] = _dataSource.Name;
        }

        [TestCleanup]
        public void RestoreTelemetry()
        {
            ApplicationInsightsTelemetry.Client.TelemetryConfiguration.TelemetryChannel = _previousChannel;
            ApplicationInsightsTelemetry.Client.Context.Cloud.RoleName = _previousRoleName;
            ApplicationInsightsTelemetry.Client.Context.Cloud.RoleInstance = _previousRoleInstance;
            Sql4CdsSettings.Instance = _previousSettings;
        }

        [TestMethod]
        public void UsageDefaultsOnAndRepeatedConnectionAccessDoesNotDuplicateEvents()
        {
            Assert.IsTrue(Sql4CdsSettings.Instance.EnableTelemetry);
            Assert.IsFalse(Sql4CdsSettings.Instance.IncludeDetailedErrorTelemetry);
            using var connection = _manager.GetConnection(_ownerUri).Connection;
            Assert.AreSame(connection, _manager.GetConnection(_ownerUri).Connection);
            using var command = connection.CreateCommand();
            command.CommandText = "SELECT 'private value'";
            var plans = command.GeneratePlan(false);
            var reports = _channel.Items.OfType<EventTelemetry>().ToArray();
            Assert.AreEqual(plans.Length, reports.Length);
            foreach (var report in reports)
            {
                Assert.AreEqual("Convert", report.Name);
                Assert.AreEqual("Test LSP", report.Properties["Source"]);
                Assert.IsFalse(String.IsNullOrEmpty(report.Properties["QueryType"]));
                Assert.AreEqual(typeof(Sql4CdsConnection).Assembly.GetName().Version.ToString(), report.Context.Component.Version);
                Assert.IsFalse(JsonConvert.SerializeObject(report).Contains("private value"));
            }
        }

        [TestMethod]
        public void ConfigurationDisablesAllReportingIncludingDetailedErrorsAndCanReenableIt()
        {
            using var connection = _manager.GetConnection(_ownerUri).Connection;
            using var command = connection.CreateCommand();
            Configure(new JObject { ["enableTelemetry"] = false, ["includeDetailedErrorTelemetry"] = true });
            command.CommandText = "SELECT 1";
            command.GeneratePlan(false);
            command.CommandText = "SELECT FROM 'private value'";
            Assert.ThrowsException<Sql4CdsException>(() => command.GeneratePlan(false));
            ApplicationInsightsTelemetry.Client.TrackEvent("UI action");
            Assert.AreEqual(0, _channel.Items.Count);

            Configure(new JObject());
            Assert.IsTrue(Sql4CdsSettings.Instance.EnableTelemetry);
            Assert.IsFalse(connection.IncludeDetailedErrorTelemetry);
            Assert.ThrowsException<Sql4CdsException>(() => command.GeneratePlan(false));
            var report = _channel.Items.OfType<ExceptionTelemetry>().Single();
            Assert.AreEqual("_", report.Message);
            Assert.AreEqual("Test LSP", report.Properties["Source"]);
            Assert.IsTrue(report.Properties.ContainsKey("ErrorNumber"));
            Assert.IsFalse(report.Properties.ContainsKey("Sql"));
            Assert.IsFalse(JsonConvert.SerializeObject(report).Contains("private value"));

            _channel.Items.Clear();
            Configure(new JObject { ["enableTelemetry"] = true, ["includeDetailedErrorTelemetry"] = true });
            Assert.ThrowsException<Sql4CdsException>(() => command.GeneratePlan(false));
            report = _channel.Items.OfType<ExceptionTelemetry>().Single();
            Assert.AreEqual(command.CommandText, report.Properties["Sql"]);
            Assert.AreNotEqual("_", report.Message);
        }

        [TestMethod]
        public void AllHostEventsAreFilteredAndDeviceNamesAreRemoved()
        {
            ApplicationInsightsTelemetry.Client.Context.Cloud.RoleName = "private application";
            ApplicationInsightsTelemetry.Client.Context.Cloud.RoleInstance = "private machine";
            ApplicationInsightsTelemetry.Client.TrackEvent("UI action");
            var report = _channel.Items.Single();
            Assert.IsTrue(String.IsNullOrEmpty(report.Context.Cloud.RoleName));
            Assert.IsTrue(String.IsNullOrEmpty(report.Context.Cloud.RoleInstance));
            _channel.Items.Clear();
            Configure(new JObject { ["enableTelemetry"] = false });
            ApplicationInsightsTelemetry.Client.TrackEvent("UI action");
            Assert.AreEqual(0, _channel.Items.Count);
        }

        private void Configure(JObject settings)
        {
            new ConfigurationHandler(_manager).HandleDidChangeConfiguration(new DidChangeConfigurationParams
            {
                Settings = new JObject { ["SQL4CDS"] = settings }
            });
        }

        private sealed class RecordingChannel : ITelemetryChannel
        {
            public List<ITelemetry> Items { get; } = new List<ITelemetry>();
            public bool? DeveloperMode { get; set; }
            public string EndpointAddress { get; set; }
            public void Send(ITelemetry item) => Items.Add(item);
            public void Flush() { }
            public void Dispose() { }
        }
    }
}
