using System.Reflection;
using MarkMpn.Sql4Cds.TestsBase.NetCore;
using Microsoft.Xrm.Sdk;
using Microsoft.Xrm.Sdk.Query;
using Microsoft.Xrm.Sdk.WebServiceClient;

namespace MarkMpn.Sql4Cds.Engine.Tests.NetCore
{
    [TestClass]
    public class DataSourceTimeoutTests
    {
        [TestMethod]
        public void ProxyTimeoutIsExtendedForInfiniteCommandAndNeverShortened()
        {
            using var proxy = new OrganizationWebProxyClient(new Uri("https://example.com/XRMServices/2011/Organization.svc"), false);
            var setTimeout = typeof(DataSource).GetMethod("SetTimeout", BindingFlags.NonPublic | BindingFlags.Static)!;

            setTimeout.Invoke(null, new object[] { proxy, 600 });
            Assert.AreEqual(TimeSpan.FromMinutes(10), proxy.InnerChannel.OperationTimeout);

            setTimeout.Invoke(null, new object[] { proxy, 0 });
            var timeout = TimeSpan.FromDays(1);
            Assert.AreEqual(timeout, proxy.InnerChannel.OperationTimeout);
            Assert.AreEqual(timeout, proxy.Endpoint.Binding.SendTimeout);
            Assert.AreEqual(timeout, proxy.Endpoint.Binding.ReceiveTimeout);

            setTimeout.Invoke(null, new object[] { proxy, 30 });
            Assert.AreEqual(timeout, proxy.InnerChannel.OperationTimeout);
        }

        [TestMethod]
        public void ExecutePreservesSessionTokenAndResponse()
        {
            var service = new TestService(request =>
            {
                Assert.AreEqual("old", request["SessionToken"]);
                var response = new OrganizationResponse();
                response.Results["x-ms-session-token"] = "new";
                return response;
            });
            var source = new DataSource("test", service, null, null, null, new Version(9, 2)) { SessionToken = "old" };
            using var cancellation = new CancellationTokenSource();
            using var options = new CancellationTokenOptionsWrapper(new StubOptions(), cancellation, false, 0);

            var response = source.Execute(new OrganizationRequest(), options);

            Assert.AreEqual("new", source.SessionToken);
            Assert.AreEqual("new", response.Results["x-ms-session-token"]);
        }

        [TestMethod]
        public void CancelledExecutionDoesNotStartServiceCall()
        {
            var service = new TestService(request => throw new AssertFailedException("Service should not be called"));
            var source = new DataSource("test", service, null, null, null, new Version(9, 2));
            using var cancellation = new CancellationTokenSource();
            cancellation.Cancel();
            using var options = new CancellationTokenOptionsWrapper(new StubOptions(), cancellation, false, 0);

            Assert.ThrowsExactly<OperationCanceledException>(() => source.Execute(new OrganizationRequest(), options));
        }

        [TestMethod]
        public void ExecuteUsesDataSourceConnectionWithoutOptions()
        {
            var expected = new OrganizationResponse();
            var service = new TestService(request => expected);
            var source = new DataSource("test", service, null, null, null, new Version(9, 2));

            Assert.AreSame(expected, source.Execute(new OrganizationRequest()));
        }

        [TestMethod]
        public async Task ExecuteCanBeCancelledWhileServiceIsBlocked()
        {
            using var started = new ManualResetEventSlim();
            using var release = new ManualResetEventSlim();
            var service = new TestService(request =>
            {
                started.Set();
                release.Wait();
                return new OrganizationResponse();
            });
            var source = new DataSource("test", service, null, null, null, new Version(9, 2));
            using var cancellation = new CancellationTokenSource();
            using var options = new CancellationTokenOptionsWrapper(new StubOptions(), cancellation, false, 0);

            var execution = Task.Run(() => source.Execute(service, new OrganizationRequest(), options));
            try
            {
                Assert.IsTrue(started.Wait(TimeSpan.FromSeconds(10)));
                cancellation.Cancel();
                var completed = await Task.WhenAny(execution, Task.Delay(TimeSpan.FromSeconds(10)));
                Assert.AreSame(execution, completed);
                await Assert.ThrowsExactlyAsync<OperationCanceledException>(async () => await execution);
            }
            finally
            {
                release.Set();
            }
        }

        private sealed class TestService : IOrganizationService
        {
            private readonly Func<OrganizationRequest, OrganizationResponse> _execute;

            public TestService(Func<OrganizationRequest, OrganizationResponse> execute) => _execute = execute;
            public OrganizationResponse Execute(OrganizationRequest request) => _execute(request);
            public Guid Create(Entity entity) => throw new NotImplementedException();
            public void Update(Entity entity) => throw new NotImplementedException();
            public void Delete(string entityName, Guid id) => throw new NotImplementedException();
            public Entity Retrieve(string entityName, Guid id, ColumnSet columnSet) => throw new NotImplementedException();
            public EntityCollection RetrieveMultiple(QueryBase query) => throw new NotImplementedException();
            public void Associate(string entityName, Guid entityId, Relationship relationship, EntityReferenceCollection relatedEntities) => throw new NotImplementedException();
            public void Disassociate(string entityName, Guid entityId, Relationship relationship, EntityReferenceCollection relatedEntities) => throw new NotImplementedException();
        }
    }
}