using Microsoft.Xrm.Sdk;
using Microsoft.Xrm.Sdk.Client;

namespace MarkMpn.Sql4Cds.TestsBase.NetCore.Metadata
{
    [EntityLogicalName("team")]
    class Team
    {
        [AttributeLogicalName("teamid")]
        public Guid Id { get; set; }

        [AttributeLogicalName("teamid")]
        public Guid TeamId { get; set; }

        [AttributeLogicalName("name")]
        public string Name { get; set; }
    }
}
