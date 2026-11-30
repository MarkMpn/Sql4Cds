using Microsoft.Xrm.Sdk;
using Microsoft.Xrm.Sdk.Client;

namespace MarkMpn.Sql4Cds.TestsBase.NetCore.Metadata
{
    [EntityLogicalName("organization")]
    class Organization
    {
        [AttributeLogicalName("organizationid")]
        public Guid Id { get; set; }

        [AttributeLogicalName("organizationid")]
        public Guid OrganizationId { get; set; }

        [AttributeLogicalName("name")]
        public string Name { get; set; }

        [AttributeLogicalName("localeid")]
        public int? LocaleId { get; set; }
    }
}
