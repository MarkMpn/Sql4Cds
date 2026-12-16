using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using Microsoft.Xrm.Sdk;
using Microsoft.Xrm.Sdk.Metadata;

namespace MarkMpn.Sql4Cds.Engine
{
    /// <summary>
    /// A limited view of entity metadata used by autocomplete and query conversion.
    /// </summary>
    public class EntityMetadataInfo : EntityTypeMetadataInfo
    {
        public Label DisplayCollectionName { get; set; }

        public Label DisplayName { get; set; }

        public Label Description { get; set; }

        public bool? EnforceStateTransitions { get; set; }

        public string EntitySetName { get; set; }

        public string PrimaryNameAttribute { get; set; }

        public bool? IsIntersect { get; set; }

        public bool? IsRetentionEnabled { get; set; }

        public bool? IsArchivalEnabled { get; set; }

        public string LogicalCollectionName { get; set; }

        public IReadOnlyList<AttributeMetadata> Attributes { get; set; }

        public static EntityMetadataInfo FromEntityMetadata(EntityMetadata metadata)
        {
            if (metadata == null)
                return null;

            return new EntityMetadataInfo
            {
                LogicalName = metadata.LogicalName,
                LogicalCollectionName = metadata.LogicalCollectionName,
                DisplayCollectionName = metadata.DisplayCollectionName,
                DisplayName = metadata.DisplayName,
                Description = metadata.Description,
                DataProviderId = metadata.DataProviderId,
                EnforceStateTransitions = metadata.EnforceStateTransitions,
                ObjectTypeCode = metadata.ObjectTypeCode,
                EntitySetName = metadata.EntitySetName,
                PrimaryNameAttribute = metadata.PrimaryNameAttribute,
                PrimaryIdAttribute = metadata.PrimaryIdAttribute,
                IsIntersect = metadata.IsIntersect,
                IsRetentionEnabled = metadata.IsRetentionEnabled,
                IsArchivalEnabled = metadata.IsArchivalEnabled,
                Attributes = metadata.Attributes,
            };
        }
    }

    /// <summary>
    /// A limited view of metadata used when resolving an entity by object type code.
    /// </summary>
    public class EntityTypeMetadataInfo
    {
        public string LogicalName { get; set; }

        public Guid? DataProviderId { get; set; }

        public string PrimaryIdAttribute { get; set; }

        public int? ObjectTypeCode { get; set; }

        public static EntityTypeMetadataInfo FromEntityMetadata(EntityMetadata metadata)
        {
            if (metadata == null)
                return null;

            return new EntityTypeMetadataInfo
            {
                LogicalName = metadata.LogicalName,
                DataProviderId = metadata.DataProviderId,
                PrimaryIdAttribute = metadata.PrimaryIdAttribute,
                ObjectTypeCode = metadata.ObjectTypeCode
            };
        }
    }

    /// <summary>
    /// A limited view of relationship metadata used by autocomplete and query conversion.
    /// </summary>
    public class EntityRelationshipMetadataInfo
    {
        public string LogicalName { get; set; }

        public IReadOnlyList<OneToManyRelationshipMetadata> OneToManyRelationships { get; set; }

        public IReadOnlyList<OneToManyRelationshipMetadata> ManyToOneRelationships { get; set; }

        public IReadOnlyList<ManyToManyRelationshipMetadata> ManyToManyRelationships { get; set; }

        public static EntityRelationshipMetadataInfo FromEntityMetadata(EntityMetadata metadata)
        {
            if (metadata == null)
                return null;

            return new EntityRelationshipMetadataInfo
            {
                LogicalName = metadata.LogicalName,
                OneToManyRelationships = metadata.OneToManyRelationships,
                ManyToOneRelationships = metadata.ManyToOneRelationships,
                ManyToManyRelationships = metadata.ManyToManyRelationships
            };
        }
    }
}
