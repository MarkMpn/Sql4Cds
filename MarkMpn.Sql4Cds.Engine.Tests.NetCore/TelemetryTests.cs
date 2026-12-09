using MarkMpn.Sql4Cds.Engine;
using MarkMpn.Sql4Cds.TestsBase.NetCore;

namespace MarkMpn.Sql4Cds.Engine.Tests.NetCore
{
    [TestClass]
    public class TelemetryTests : FakeXrmEasyTestsBase
    {
        [TestMethod]
        public void EngineDoesNotReferenceApplicationInsights()
        {
            Assert.IsFalse(typeof(Sql4CdsConnection).Assembly.GetReferencedAssemblies()
                .Any(assembly => assembly.Name == "Microsoft.ApplicationInsights"));
        }

        [TestMethod]
        public void ExecutionAndConversionRaiseLocalEventsWithoutQueryText()
        {
            using var connection = new Sql4CdsConnection(_localDataSources) { UseTDSEndpoint = false };
            using var command = connection.CreateCommand();
            command.CommandText = "SELECT 'private value'";
            var events = new List<Sql4CdsTelemetryEventArgs>();
            connection.Telemetry += (sender, args) =>
            {
                Assert.AreSame(connection, sender);
                events.Add(args);
            };

            var plans = command.GeneratePlan(false);
            Assert.HasCount(plans.Length, events);
            Assert.IsTrue(events.All(args => args.Name == "Convert"));
            CollectionAssert.AreEqual(plans.Select(plan => plan.GetType().Name).ToArray(), events.Select(args => args.QueryType).ToArray());

            events.Clear();
            using (var reader = command.ExecuteReader())
            {
                Assert.IsTrue(reader.Read());
                Assert.AreEqual("private value", reader.GetString(0));
                Assert.IsFalse(reader.Read());
            }
            Assert.IsTrue(events.Any(args => args.Name == "Execute"));
            foreach (var args in events)
            {
                Assert.IsNull(args.Sql);
                Assert.IsNull(args.Exception);
                Assert.IsNull(args.ExceptionType);
                Assert.IsNull(args.ErrorNumber);
            }
        }

        [TestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public void ErrorDetailsRequireExplicitOptIn(bool includeDetails)
        {
            using var connection = new Sql4CdsConnection(_localDataSources)
            {
                UseTDSEndpoint = false,
                IncludeDetailedErrorTelemetry = includeDetails
            };
            using var command = connection.CreateCommand();
            command.CommandText = "SELECT FROM 'private value'";
            var events = new List<Sql4CdsTelemetryEventArgs>();
            connection.Telemetry += (_, args) => events.Add(args);

            var error = Assert.ThrowsExactly<Sql4CdsException>(() => command.GeneratePlan(false));
            Assert.HasCount(1, events);
            var diagnostic = events[0];
            Assert.AreEqual("Error", diagnostic.Name);
            var original = error.InnerException ?? error;
            Assert.AreEqual(original.GetType().FullName, diagnostic.ExceptionType);
            Assert.AreEqual(error.Errors[0].Number, diagnostic.ErrorNumber);
            Assert.IsNull(diagnostic.QueryType);
            if (includeDetails)
            {
                Assert.AreSame(original, diagnostic.Exception);
                Assert.AreEqual(command.CommandText, diagnostic.Sql);
            }
            else
            {
                Assert.IsNull(diagnostic.Exception);
                Assert.IsNull(diagnostic.Sql);
            }
        }

        [TestMethod]
        public void CommandsWorkWithoutAnyTelemetrySubscriber()
        {
            using var connection = new Sql4CdsConnection(_localDataSources) { UseTDSEndpoint = false };
            Assert.IsFalse(connection.IncludeDetailedErrorTelemetry);
            using var command = connection.CreateCommand();
            command.CommandText = "SELECT 1";
            Assert.AreEqual(1, command.ExecuteScalar());
            command.CommandText = "SELECT FROM";
            Assert.ThrowsExactly<Sql4CdsException>(() => command.GeneratePlan(false));
        }
    }
}
