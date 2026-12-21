using System;
using System.Collections.Generic;
using System.Linq;
using MarkMpn.Sql4Cds.Engine;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using Microsoft.Xrm.Sdk.Metadata;
using AutocompleteEngine = MarkMpn.Sql4Cds.Engine.Autocomplete;

namespace MarkMpn.Sql4Cds.LanguageServer.Tests
{
    [TestClass]
    public class AutocompleteSchemaQualifiedTableTests
    {
        [TestMethod]
        public void SchemaQualifiedTablesPreloadMetadataUsingLogicalName()
        {
            var entity = new EntityMetadata { LogicalName = "account" };
            var name = new StringAttributeMetadata { LogicalName = "name" };
            typeof(AttributeMetadata).GetProperty(nameof(AttributeMetadata.EntityLogicalName)).SetValue(name, "account");
            typeof(EntityMetadata).GetProperty(nameof(EntityMetadata.Attributes)).SetValue(entity, new AttributeMetadata[] { name });
            var cache = new RecordingMetadataCache(entity);
            var dataSources = new Dictionary<string, DataSource>(StringComparer.OrdinalIgnoreCase)
            {
                ["local"] = new DataSource("local", null, new MetaMetadataCache(cache), null, null, new Version("9.2"))
            };
            var autocomplete = new AutocompleteEngine(dataSources, "local", ColumnOrdering.Strict);
            var sql = "SELECT name FROM dbo.account";

            autocomplete.GetSuggestions(sql, "SELECT name".Length).ToList();

            CollectionAssert.DoesNotContain(cache.Lookups, "dbo.account");
            CollectionAssert.Contains(cache.Lookups, "account");
        }

        private sealed class RecordingMetadataCache : IAttributeMetadataCache, IRelationshipMetadataCache
        {
            private readonly EntityMetadata[] _entities;

            public RecordingMetadataCache(params EntityMetadata[] entities) => _entities = entities;

            public List<string> Lookups { get; } = new List<string>();
            public IRelationshipMetadataCache Relationships => this;

            public EntityMetadataInfo this[string name]
            {
                get
                {
                    var metadata = _entities.SingleOrDefault(entity => entity.LogicalName.Equals(name, StringComparison.OrdinalIgnoreCase));
                    if (metadata != null)
                        return EntityMetadataInfo.FromEntityMetadata(metadata);

                    throw new KeyNotFoundException(name);
                }
            }

            public EntityTypeMetadataInfo this[int otc] => throw new NotSupportedException();
            EntityRelationshipMetadataInfo IRelationshipMetadataCache.this[string logicalName]
            {
                get
                {
                    var entityMetadata = _entities.SingleOrDefault(entity => entity.LogicalName.Equals(logicalName, StringComparison.OrdinalIgnoreCase));

                    if (entityMetadata != null)
                        return EntityRelationshipMetadataInfo.FromEntityMetadata(entityMetadata);

                    throw new KeyNotFoundException(logicalName);
                }
            }
            public string[] RecycleBinEntities => Array.Empty<string>();
            public IEnumerable<EntityMetadataInfo> GetAllEntities() => _entities.Select(e => EntityMetadataInfo.FromEntityMetadata(e));
            public string[] TryGetRecycleBinEntities() => Array.Empty<string>();

            public bool TryGetEntity(string logicalName, out EntityMetadataInfo metadata)
            {
                Lookups.Add(logicalName);
                var entityMetadata = _entities.SingleOrDefault(entity => entity.LogicalName.Equals(logicalName, StringComparison.OrdinalIgnoreCase));

                if (entityMetadata != null)
                {
                    metadata = EntityMetadataInfo.FromEntityMetadata(entityMetadata);
                    return true;
                }

                metadata = null;
                return false;
            }

            public IReadOnlyDictionary<string, AttributeTextMetadataInfo> GetAttributeTextMetadata(string logicalName)
            {
                var entityMetadata = _entities.SingleOrDefault(entity => entity.LogicalName.Equals(logicalName, StringComparison.OrdinalIgnoreCase));

                if (entityMetadata == null)
                    throw new KeyNotFoundException(logicalName);

                return (entityMetadata.Attributes ?? Array.Empty<AttributeMetadata>())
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

            public bool TryGetAttributeTextMetadata(string logicalName, out IReadOnlyDictionary<string, AttributeTextMetadataInfo> metadata)
            {
                var entityMetadata = _entities.SingleOrDefault(entity => entity.LogicalName.Equals(logicalName, StringComparison.OrdinalIgnoreCase));

                if (entityMetadata == null)
                {
                    metadata = null;
                    return false;
                }

                metadata = (entityMetadata.Attributes ?? Array.Empty<AttributeMetadata>())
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

            public bool TryGetRelationships(string logicalName, out EntityRelationshipMetadataInfo metadata)
            {
                var entityMetadata = _entities.SingleOrDefault(entity => entity.LogicalName.Equals(logicalName, StringComparison.OrdinalIgnoreCase));

                if (entityMetadata != null)
                {
                    metadata = EntityRelationshipMetadataInfo.FromEntityMetadata(entityMetadata);
                    return true;
                }

                metadata = null;
                return false;
            }
        }
    }
}
