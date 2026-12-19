using System;
using System.Collections.Generic;
using System.Data.SqlTypes;
using System.Linq;
using System.Reflection;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using MarkMpn.Sql4Cds.Engine.ExecutionPlan;
using Microsoft.Xrm.Sdk;
using Microsoft.Xrm.Sdk.Metadata;
using Microsoft.Xrm.Sdk.Query;

namespace MarkMpn.Sql4Cds.Engine
{
    /// <summary>
    /// Custom <see cref="IAttributeMetadataCache"/> wrapper to inject details of metadata classes that can be queried
    /// </summary>
    public class MetaMetadataCache : IAttributeMetadataCache
    {
        class StubOptions : IQueryExecutionOptions
        {
            public CancellationToken CancellationToken => throw new NotImplementedException();

            public int CommandTimeout => 0;

            public bool BlockUpdateWithoutWhere => throw new NotImplementedException();

            public bool BlockDeleteWithoutWhere => throw new NotImplementedException();

            public bool UseBulkDelete => throw new NotImplementedException();

            public int BatchSize => throw new NotImplementedException();

            public bool UseTDSEndpoint => throw new NotImplementedException();

            public int MaxDegreeOfParallelism => throw new NotImplementedException();

            public bool ColumnComparisonAvailable => throw new NotImplementedException();

            public bool OrderByEntityNameAvailable => throw new NotImplementedException();

            public bool UseLocalTimeZone => throw new NotImplementedException();

            public List<JoinOperator> JoinOperatorsAvailable => throw new NotImplementedException();

            public bool BypassCustomPlugins => throw new NotImplementedException();

            public string PrimaryDataSource => throw new NotImplementedException();

            public event EventHandler PrimaryDataSourceChanged;

            public Guid UserId => throw new NotImplementedException();

            public bool QuotedIdentifiers => throw new NotImplementedException();

            public ColumnOrdering ColumnOrdering => ColumnOrdering.Alphabetical;

            public void ConfirmDelete(ConfirmDmlStatementEventArgs e)
            {
                throw new NotImplementedException();
            }

            public void ConfirmInsert(ConfirmDmlStatementEventArgs e)
            {
                throw new NotImplementedException();
            }

            public void ConfirmUpdate(ConfirmDmlStatementEventArgs e)
            {
                throw new NotImplementedException();
            }

            public bool ContinueRetrieve(int count)
            {
                throw new NotImplementedException();
            }

            public void Progress(double? progress, string message)
            {
                throw new NotImplementedException();
            }
        }

        private readonly IAttributeMetadataCache _inner;
        private readonly IRelationshipMetadataCache _relationships;
        private static readonly IDictionary<string, EntityMetadata> _customMetadata;

        static MetaMetadataCache()
        {
            _customMetadata = new Dictionary<string, EntityMetadata>(StringComparer.OrdinalIgnoreCase);

            // Reuse the schema exposed by the nodes that actually execute the metadata queries
            var metadataNode = new MetadataQueryNode();
            metadataNode.MetadataSource = MetadataSource.Entity | MetadataSource.Attribute | MetadataSource.OneToManyRelationship | MetadataSource.ManyToOneRelationship | MetadataSource.ManyToManyRelationship | MetadataSource.Key | MetadataSource.Value;
            metadataNode.EntityAlias = "entity";
            metadataNode.AttributeAlias = "attribute";
            metadataNode.OneToManyRelationshipAlias = "relationship_1_n";
            metadataNode.ManyToOneRelationshipAlias = "relationship_n_1";
            metadataNode.ManyToManyRelationshipAlias = "relationship_n_n";
            metadataNode.KeyAlias = "alternate_key";
            metadataNode.ValueAlias = "optionsetvalue";

            var metadataSchema = metadataNode.GetSchema(new NodeCompilationContext(null, new StubOptions(), null, null));

            _customMetadata["metadata." + metadataNode.EntityAlias] = SchemaToMetadata(metadataSchema, metadataNode.EntityAlias);
            _customMetadata["metadata." + metadataNode.AttributeAlias] = SchemaToMetadata(metadataSchema, metadataNode.AttributeAlias);
            _customMetadata["metadata." + metadataNode.OneToManyRelationshipAlias] = SchemaToMetadata(metadataSchema, metadataNode.OneToManyRelationshipAlias);
            _customMetadata["metadata." + metadataNode.ManyToOneRelationshipAlias] = SchemaToMetadata(metadataSchema, metadataNode.ManyToOneRelationshipAlias);
            _customMetadata["metadata." + metadataNode.ManyToManyRelationshipAlias] = SchemaToMetadata(metadataSchema, metadataNode.ManyToManyRelationshipAlias);
            _customMetadata["metadata." + metadataNode.KeyAlias] = SchemaToMetadata(metadataSchema, metadataNode.KeyAlias);
            _customMetadata["metadata." + metadataNode.ValueAlias] = SchemaToMetadata(metadataSchema, metadataNode.ValueAlias);

            var optionsetNode = new GlobalOptionSetQueryNode();
            optionsetNode.MetadataSource = OptionSetSource.OptionSet | OptionSetSource.Value;
            optionsetNode.OptionSetAlias = "globaloptionset";
            optionsetNode.ValueAlias = "globaloptionsetvalue";

            var optionsetSchema = optionsetNode.GetSchema(new NodeCompilationContext(null, new StubOptions(), null, null));

            _customMetadata["metadata." + optionsetNode.OptionSetAlias] = SchemaToMetadata(optionsetSchema, optionsetNode.OptionSetAlias);
            _customMetadata["metadata." + optionsetNode.ValueAlias] = SchemaToMetadata(optionsetSchema, optionsetNode.ValueAlias);
        }

        private static EntityMetadata SchemaToMetadata(INodeSchema schema, string alias)
        {
            var metadata = new EntityMetadata
            {
                LogicalName = alias,
                DataProviderId = ProviderId
            };

            var attributes = schema.Schema
                .Where(kvp => kvp.Key.StartsWith(alias + "."))
                .Select(kvp =>
                {
                    var attr = CreateAttribute(kvp.Value.Type.ToNetType(out _));
                    attr.LogicalName = kvp.Key.Substring(alias.Length + 1);
                    return attr;
                })
                .ToArray();

            SetSealedProperty(metadata, nameof(metadata.Attributes), attributes);

            SetSealedProperty(metadata, nameof(metadata.OneToManyRelationships), CreateOneToManyRelationships("metadata." + alias));
            SetSealedProperty(metadata, nameof(metadata.ManyToOneRelationships), CreateManyToOneRelationships("metadata." + alias));
            SetSealedProperty(metadata, nameof(metadata.ManyToManyRelationships), Array.Empty<ManyToManyRelationshipMetadata>());

            return metadata;
        }

        private static OneToManyRelationshipMetadata[] CreateOneToManyRelationships(string alias)
        {
            return GetAllRelationships()
                .Where(r => r.ReferencedEntity == alias)
                .ToArray();
        }

        private static OneToManyRelationshipMetadata[] CreateManyToOneRelationships(string alias)
        {
            return GetAllRelationships()
                .Where(r => r.ReferencingEntity == alias)
                .ToArray();
        }

        private static OneToManyRelationshipMetadata[] GetAllRelationships()
        {
            var attrRelationship = new OneToManyRelationshipMetadata
            {
                SchemaName = "entity_attributes",
                ReferencedEntity = "metadata.entity",
                ReferencedAttribute = "logicalname",
                ReferencingEntity = "metadata.attribute",
                ReferencingAttribute = "entitylogicalname"
            };

            var rel1nRelationship = new OneToManyRelationshipMetadata
            {
                SchemaName = "entity_one_to_many_relationships",
                ReferencedEntity = "metadata.entity",
                ReferencedAttribute = "logicalname",
                ReferencingEntity = "metadata.relationship_1_n",
                ReferencingAttribute = "referencedentity"
            };

            var reln1Relationship = new OneToManyRelationshipMetadata
            {
                SchemaName = "entity_many_to_one_relationships",
                ReferencedEntity = "metadata.entity",
                ReferencedAttribute = "logicalname",
                ReferencingEntity = "metadata.relationship_n_1",
                ReferencingAttribute = "referencingentity"
            };

            var relnnRelationship1 = new OneToManyRelationshipMetadata
            {
                SchemaName = "entity_many_to_many_relationships_entity1",
                ReferencedEntity = "metadata.entity",
                ReferencedAttribute = "logicalname",
                ReferencingEntity = "metadata.relationship_n_n",
                ReferencingAttribute = "entity1logicalname"
            };

            var relnnRelationship2 = new OneToManyRelationshipMetadata
            {
                SchemaName = "entity_many_to_many_relationships_entity2",
                ReferencedEntity = "metadata.entity",
                ReferencedAttribute = "logicalname",
                ReferencingEntity = "metadata.relationship_n_n",
                ReferencingAttribute = "entity2logicalname"
            };

            var relnnRelationshipIntersect = new OneToManyRelationshipMetadata
            {
                SchemaName = "entity_many_to_many_relationships_intersect",
                ReferencedEntity = "metadata.entity",
                ReferencedAttribute = "logicalname",
                ReferencingEntity = "metadata.relationship_n_n",
                ReferencingAttribute = "intersectentityname"
            };

            var attributeValuesRelationship = new OneToManyRelationshipMetadata
            {
                SchemaName = "attribute_optionsetvalues",
                ReferencedEntity = "metadata.attribute",
                ReferencedAttribute = "metadataid",
                ReferencingEntity = "metadata.optionsetvalue",
                ReferencingAttribute = "attributeid"
            };

            var globalOptionsetValuesRelationship = new OneToManyRelationshipMetadata
            {
                SchemaName = "globaloptionset_optionsetvalues",
                ReferencedEntity = "metadata.globaloptionset",
                ReferencedAttribute = "metadataid",
                ReferencingEntity = "metadata.globaloptionsetvalue",
                ReferencingAttribute = "optionsetid"
            };

            return new[]
            {
                attrRelationship,
                rel1nRelationship,
                reln1Relationship,
                relnnRelationship1,
                relnnRelationship2,
                relnnRelationshipIntersect,
                attributeValuesRelationship,
                globalOptionsetValuesRelationship
            };
        }

        private static void SetSealedProperty(object target, string prop, object value)
        {
            target.GetType().GetProperty(prop).SetValue(target, value, null);
        }

        private static AttributeMetadata CreateAttribute(Type type)
        {
            if (type == typeof(SqlBoolean))
                return new BooleanAttributeMetadata();
            if (type == typeof(SqlDateTime))
                return new DateTimeAttributeMetadata();
            if (type == typeof(SqlDecimal))
                return new DecimalAttributeMetadata();
            if (type == typeof(SqlDouble))
                return new DoubleAttributeMetadata();
            if (type == typeof(SqlBinary))
                return new ImageAttributeMetadata();
            if (type == typeof(SqlInt16))
                return new IntegerAttributeMetadata();
            if (type == typeof(SqlInt32))
                return new IntegerAttributeMetadata();
            if (type == typeof(SqlInt64))
                return new BigIntAttributeMetadata();
            if (type == typeof(SqlGuid))
                return new UniqueIdentifierAttributeMetadata();
            if (type == typeof(SqlString))
                return new StringAttributeMetadata();
            if (type == typeof(SqlEntityReference))
                return new LookupAttributeMetadata();

            throw new ArgumentOutOfRangeException(nameof(type), $"Unexpected attribute type {type}");
        }

        public static Guid ProviderId { get; } = new Guid("{F126FEBD-2DBC-46BD-9DE6-8BB91E06B2D1}");

        public static IEnumerable<EntityMetadata> GetMetadata()
        {
            return _customMetadata.Values;
        }

        /// <summary>
        /// Creates a new <see cref="MetaMetadataCache"/>
        /// </summary>
        /// <param name="inner">The <see cref="IAttributeMetadataCache"/> that provides the metadata for the standard data entities</param>
        public MetaMetadataCache(IAttributeMetadataCache inner)
        {
            _inner = inner;
            _relationships = new RelationshipMetadataCache(this);
        }

        private sealed class RelationshipMetadataCache : IRelationshipMetadataCache
        {
            private readonly MetaMetadataCache _owner;

            public RelationshipMetadataCache(MetaMetadataCache owner)
            {
                _owner = owner;
            }

            public EntityRelationshipMetadataInfo this[string logicalName]
            {
                get
                {
                    if (_customMetadata.TryGetValue(logicalName, out var customMetadata))
                        return EntityRelationshipMetadataInfo.FromEntityMetadata(customMetadata);

                    return _owner._inner.Relationships[logicalName];
                }
            }

            public bool TryGetRelationships(string logicalName, out EntityRelationshipMetadataInfo metadata)
            {
                if (_customMetadata.TryGetValue(logicalName, out var customMetadata))
                {
                    metadata = EntityRelationshipMetadataInfo.FromEntityMetadata(customMetadata);
                    return true;
                }

                return _owner._inner.Relationships.TryGetRelationships(logicalName, out metadata);
            }
        }

        /// <inheritdoc/>
        public IRelationshipMetadataCache Relationships => _relationships;

        /// <inheritdoc/>
        public EntityMetadataInfo this[string name]
        {
            get
            {
                if (_customMetadata.TryGetValue(name, out var metadata))
                    return EntityMetadataInfo.FromEntityMetadata(metadata);

                return _inner[name];
            }
        }

        /// <inheritdoc/>
        public EntityTypeMetadataInfo this[int otc]
        {
            get
            {
                return _inner[otc];
            }
        }

        /// <inheritdoc/>
        public bool TryGetEntity(string logicalName, out EntityMetadataInfo metadata)
        {
            if (_customMetadata.TryGetValue(logicalName, out var customMetadata))
            {
                metadata = EntityMetadataInfo.FromEntityMetadata(customMetadata);
                return true;
            }

            return _inner.TryGetEntity(logicalName, out metadata);
        }

        public IReadOnlyDictionary<string, AttributeTextMetadataInfo> GetAttributeTextMetadata(string logicalName)
        {
            if (_customMetadata.TryGetValue(logicalName, out var customMetadata))
            {
                return customMetadata.Attributes
                    .Where(a => a.LogicalName != null)
                    .ToDictionary(
                        a => a.LogicalName,
                        a => new AttributeTextMetadataInfo
                        {
                            DisplayName = a.DisplayName,
                            Description = a.Description
                        },
                        StringComparer.OrdinalIgnoreCase);
            }

            return _inner.GetAttributeTextMetadata(logicalName);
        }

        public bool TryGetAttributeTextMetadata(string logicalName, out IReadOnlyDictionary<string, AttributeTextMetadataInfo> metadata)
        {
            if (_customMetadata.TryGetValue(logicalName, out var customMetadata))
            {
                metadata = customMetadata.Attributes
                    .Where(a => a.LogicalName != null)
                    .ToDictionary(
                        a => a.LogicalName,
                        a => new AttributeTextMetadataInfo
                        {
                            DisplayName = a.DisplayName,
                            Description = a.Description
                        },
                        StringComparer.OrdinalIgnoreCase);
                return true;
            }

            return _inner.TryGetAttributeTextMetadata(logicalName, out metadata);
        }

        /// <inheritdoc/>
        public string[] RecycleBinEntities => _inner.RecycleBinEntities;

        /// <inheritdoc/>
        public IEnumerable<EntityMetadataInfo> GetAllEntities()
        {
            return _inner.GetAllEntities().Concat(_customMetadata.Values.Select(EntityMetadataInfo.FromEntityMetadata));
        }

        /// <inheritdoc/>
        public string[] TryGetRecycleBinEntities() => _inner.TryGetRecycleBinEntities();
    }
}
