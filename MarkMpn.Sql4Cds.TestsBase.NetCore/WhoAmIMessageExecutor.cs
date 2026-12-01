using FakeXrmEasy.Abstractions;
using FakeXrmEasy.Abstractions.FakeMessageExecutors;
using Microsoft.Crm.Sdk.Messages;
using Microsoft.Xrm.Sdk;

namespace MarkMpn.Sql4Cds.TestsBase.NetCore
{
    class WhoAmIMessageExecutor : IFakeMessageExecutor
    {
        public static string MessageName => "WhoAmI";

        public bool CanExecute(OrganizationRequest request)
        {
            return request.RequestName == MessageName;
        }

        public OrganizationResponse Execute(OrganizationRequest request, IXrmFakedContext ctx)
        {
            var org = ctx.CreateQuery("organization")
                .First();

            return new WhoAmIResponse
            {
                Results = new ParameterCollection
                {
                    ["UserId"] = ctx.CallerProperties.CallerId.Id,
                    ["BusinessUnitId"] = ctx.CallerProperties.BusinessUnitId.Id,
                    ["OrganizationId"] = org.Id
                }
            };
        }

        public Type GetResponsibleRequestType()
        {
            return typeof(WhoAmIRequest);
        }
    }
}
