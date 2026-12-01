using Microsoft.Xrm.Sdk;
using Microsoft.Xrm.Sdk.Client;

namespace MarkMpn.Sql4Cds.TestsBase.NetCore.Metadata
{
    [EntityLogicalName("audit")]
    class Audit
    {
        [AttributeLogicalName("auditid")]
        public Guid Id { get; set; }

        [AttributeLogicalName("auditid")]
        public Guid AuditId { get; set; }

        [AttributeLogicalName("callinguserid")]
        public EntityReference CallingUserId { get; set; }

        [AttributeLogicalName("callinguserid")]
        [RelationshipSchemaName("audit_callinguser")]
        public SystemUser CallingUser { get; set; }

        [AttributeLogicalName("userid")]
        public EntityReference UserId { get; set; }

        [AttributeLogicalName("userid")]
        [RelationshipSchemaName("audit_user")]
        public SystemUser User { get; set; }

        [AttributeLogicalName("objectid")]
        public EntityReference ObjectId { get; set; }

        [AttributeLogicalName("objecttypecode")]
        public string ObjectTypeCode { get; set; }
    }
}
