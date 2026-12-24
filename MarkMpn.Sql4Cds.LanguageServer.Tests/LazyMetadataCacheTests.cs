using System;
using System.IO;
using System.IO.Compression;
using System.Linq;
using System.Reflection;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using MarkMpn.Sql4Cds.Engine;
using Microsoft.Crm.Sdk.Messages;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using Microsoft.Xrm.Sdk;
using Microsoft.Xrm.Sdk.Messages;
using Microsoft.Xrm.Sdk.Metadata;
using Microsoft.Xrm.Sdk.Metadata.Query;
using Microsoft.Xrm.Sdk.Query;
using Newtonsoft.Json.Linq;
using StreamJsonRpc;

namespace MarkMpn.Sql4Cds.LanguageServer.Tests
{
    [TestClass]
    public class LazyMetadataCacheTests
    {
        [DataTestMethod]
        [DataRow("9.2")]
        [DataRow("8.2")]
        public void NativeDataSourcesShareLazyMetadataAcrossConsumersAndConnections(string version)
        {
            var path = Path.Combine(Path.GetTempPath(), nameof(LazyMetadataCacheTests), Guid.NewGuid().ToString("N"));
            var orgId = Guid.NewGuid();
            using var rpc = new JsonRpc(new HeaderDelimitedMessageHandler(Stream.Null, Stream.Null));
            try
            {
                var service = new MetadataService { OrgId = orgId, OrgVersion = version };
                var source = MetadataTestHelper.DataSource(path, rpc, service);
                Assert.AreEqual(0, service.StampRequests, "Connecting must not preload metadata");
                Assert.AreEqual(0, service.EntityLoads);
                Assert.IsFalse(Directory.Exists(path));
                foreach (var consumer in new object[] { source.TableSizeCache, source.MessageCache })
                {
                    var metadata = consumer.GetType().GetField("_metadata", BindingFlags.Instance | BindingFlags.NonPublic).GetValue(consumer);
                    Assert.AreSame(source.Metadata, metadata);
                }

                var entity = source.Metadata["account"];
                var entityType = source.Metadata[1];
                Assert.AreEqual(entity.LogicalName, entityType.LogicalName);
                Assert.AreEqual(entity.PrimaryIdAttribute, entityType.PrimaryIdAttribute);
                Assert.AreEqual(1, service.StampRequests);
                Assert.AreEqual(1, service.EntityLoads);
                Assert.IsFalse(File.Exists(Path.Combine(path, orgId + ".json.gz")), "The legacy full cache must not be written");

                var nextService = new MetadataService { OrgId = orgId, OrgVersion = version, AllowEntityLoads = false };
                var nextSource = MetadataTestHelper.DataSource(path, rpc, nextService);
                Assert.AreEqual(0, nextService.StampRequests);
                Assert.AreEqual("name", nextSource.Metadata["account"].Attributes.Single().LogicalName);
                Assert.AreEqual(1, nextService.StampRequests);
                Assert.AreEqual(0, nextService.EntityLoads, "A new native connection must reuse the persisted entity");
            }
            finally
            {
                if (Directory.Exists(path))
                    Directory.Delete(path, true);
            }
        }

        [DataTestMethod]
        [DataRow("9.2.26094.142:2506169!10/16/2026 18:09:38", "9.2.26094.142:2506169!10/16/2026 19:09:38", false)]
        [DataRow("9.2.26094.142:2506169", "9.2.26094.142:2506169!10/16/2026 19:09:38", false)]
        [DataRow("9.2.26094.142:2506169!10/16/2026 18:09:38", "9.2.26094.142:2506169", false)]
        [DataRow("9.2.26094.142:2506169!10/16/2026 18:09:38", "9.2.26094.142:2506170!10/16/2026 19:09:38", true)]
        [DataRow("9.2.26094.142:2506169!10/16/2026 18:09:38", "9.2.26095.100:2506169!10/16/2026 19:09:38", true)]
        [DataRow("stamp", "stamp", false)]
        [DataRow("stamp", "changed", true)]
        public void CacheValidationIgnoresOnlyStampTimestamp(string savedStamp, string currentStamp, bool reload)
        {
            var path = Path.Combine(Path.GetTempPath(), nameof(LazyMetadataCacheTests), Guid.NewGuid().ToString("N"));
            var orgId = Guid.NewGuid();
            using var rpc = new JsonRpc(new HeaderDelimitedMessageHandler(Stream.Null, Stream.Null));
            try
            {
                var directory = Path.Combine(path, orgId + ".lazy");
                Directory.CreateDirectory(directory);
                var filename = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes("name:account:entity"))) + ".json.gz";
                using (var stream = File.Create(Path.Combine(directory, filename)))
                using (var gzip = new GZipStream(stream, CompressionLevel.Optimal))
                using (var writer = new StreamWriter(gzip))
                {
                    writer.Write(new JObject
                    {
                        ["Version"] = "9.2:" + savedStamp,
                        ["QueryVersion"] = 4,
                        ["Entity"] = new JObject { ["LogicalName"] = "account", ["ObjectTypeCode"] = 1 }
                    }.ToString());
                }

                var service = new MetadataService { VersionStamp = currentStamp, AllowEntityLoads = reload };
                var cache = MetadataTestHelper.PersistentCache(path, rpc, service, orgId);
                Assert.AreEqual("account", cache["account"].LogicalName);
                Assert.AreEqual(reload ? 1 : 0, service.EntityLoads);
                var nextService = new MetadataService { VersionStamp = currentStamp, AllowEntityLoads = false };
                var nextCache = MetadataTestHelper.PersistentCache(path, rpc, nextService, orgId);
                Assert.AreEqual("account", nextCache["account"].LogicalName);
                Assert.AreEqual(0, nextService.EntityLoads);
            }
            finally
            {
                if (Directory.Exists(path))
                    Directory.Delete(path, true);
            }
        }

        [TestMethod]
        public void PreviousObjectTypeCodeEntryIsReloadedWithFullMetadata()
        {
            var path = Path.Combine(Path.GetTempPath(), nameof(LazyMetadataCacheTests), Guid.NewGuid().ToString("N"));
            var orgId = Guid.NewGuid();
            using var rpc = new JsonRpc(new HeaderDelimitedMessageHandler(Stream.Null, Stream.Null));
            try
            {
                var directory = Path.Combine(path, orgId + ".lazy");
                Directory.CreateDirectory(directory);
                var filename = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes("otc:1"))) + ".json.gz";
                using (var stream = File.Create(Path.Combine(directory, filename)))
                using (var gzip = new GZipStream(stream, CompressionLevel.Optimal))
                using (var writer = new StreamWriter(gzip))
                {
                    writer.Write(new JObject
                    {
                        ["Version"] = "9.2:stamp",
                        ["QueryVersion"] = 1,
                        ["Entity"] = new JObject { ["LogicalName"] = "account", ["ObjectTypeCode"] = 1 }
                    }.ToString());
                }

                var service = new MetadataService();
                var cache = MetadataTestHelper.PersistentCache(path, rpc, service, orgId);
                var metadata = cache[1];
                Assert.AreEqual(1, service.EntityLoads);
                Assert.AreEqual("account", metadata.LogicalName);
                Assert.AreEqual("accountid", metadata.PrimaryIdAttribute);

                var fullMetadata = cache[metadata.LogicalName];
                Assert.AreEqual("name", fullMetadata.Attributes.Single().LogicalName);
                EntityRelationshipMetadataInfo fullRelationships = null;
                Assert.IsTrue(SpinWait.SpinUntil(() => cache.TryGetRelationships(metadata.LogicalName, out fullRelationships), TimeSpan.FromSeconds(10)));
                Assert.AreEqual("contact", fullRelationships.OneToManyRelationships.Single().ReferencingEntity);

                var nextService = new MetadataService { AllowEntityLoads = false };
                var nextCache = MetadataTestHelper.PersistentCache(path, rpc, nextService, orgId);
                Assert.AreEqual("account", nextCache[1].LogicalName);
                Assert.AreEqual("name", nextCache["account"].Attributes.Single().LogicalName);
                Assert.AreEqual(0, nextService.EntityLoads);
            }
            finally
            {
                if (Directory.Exists(path))
                    Directory.Delete(path, true);
            }
        }

        [DataTestMethod]
        [DataRow("name")]
        [DataRow("otc")]
        [DataRow("background")]
        [DataRow("minimal")]
        public void LoadedEntityIsPersistedAndReusedByNewCache(string lookup)
        {
            var path = Path.Combine(Path.GetTempPath(), nameof(LazyMetadataCacheTests), Guid.NewGuid().ToString("N"));
            var orgId = Guid.NewGuid();
            using var rpc = new JsonRpc(new HeaderDelimitedMessageHandler(Stream.Null, Stream.Null));
            try
            {
                var service = new MetadataService();
                var cache = MetadataTestHelper.PersistentCache(path, rpc, service, orgId);

                if (lookup == "minimal")
                {
                    EntityMetadataInfo minimalEntity = null;
                    Assert.IsTrue(SpinWait.SpinUntil(() => cache.TryGetEntity("account", out minimalEntity), TimeSpan.FromSeconds(10)));
                    Assert.AreEqual(1, service.EntityLoads);
                    Assert.AreEqual("account", minimalEntity.LogicalName);

                    var minimalFilename = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes("name:account:entity"))) + ".json.gz";
                    Assert.IsTrue(File.Exists(Path.Combine(path, orgId + ".lazy", minimalFilename)));
                    Assert.AreEqual(0, Directory.GetFiles(path, "*.tmp", SearchOption.AllDirectories).Length);

                    var minimalNextService = new MetadataService { AllowEntityLoads = false };
                    var minimalNextCache = MetadataTestHelper.PersistentCache(path, rpc, minimalNextService, orgId);
                    Assert.IsTrue(minimalNextCache.TryGetEntity("account", out var cachedEntity));
                    Assert.AreEqual(0, minimalNextService.EntityLoads);
                    Assert.AreEqual("account", cachedEntity.LogicalName);
                    Assert.AreEqual(1, cachedEntity.ObjectTypeCode);
                    Assert.IsInstanceOfType<StringAttributeMetadata>(cachedEntity.Attributes.Single());
                    Assert.AreEqual("name", cachedEntity.Attributes.Single().LogicalName);
                    return;
                }

                if (lookup == "otc")
                {
                    var typeMetadata = cache[1];
                    Assert.AreEqual(1, service.EntityLoads);
                    Assert.AreEqual("account", typeMetadata.LogicalName);
                    Assert.AreEqual("accountid", typeMetadata.PrimaryIdAttribute);

                    var otcFilename = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes("otc:1"))) + ".json.gz";
                    Assert.IsTrue(File.Exists(Path.Combine(path, orgId + ".lazy", otcFilename)));
                    Assert.AreEqual(0, Directory.GetFiles(path, "*.tmp", SearchOption.AllDirectories).Length);

                    var nextServiceByOtc = new MetadataService { AllowEntityLoads = false };
                    var nextCacheByOtc = MetadataTestHelper.PersistentCache(path, rpc, nextServiceByOtc, orgId);
                    Assert.AreEqual("account", nextCacheByOtc[1].LogicalName);
                    Assert.AreEqual(0, nextServiceByOtc.EntityLoads);
                    return;
                }

                var entity = Load(cache, lookup);
                Assert.AreEqual(1, service.EntityLoads);
                Assert.AreEqual("account", entity.LogicalName);

                var key = lookup == "otc" ? "otc:1" : "name:account:entity";
                var filename = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(key))) + ".json.gz";
                Assert.IsTrue(File.Exists(Path.Combine(path, orgId + ".lazy", filename)));
                Assert.AreEqual(0, Directory.GetFiles(path, "*.tmp", SearchOption.AllDirectories).Length);

                var nextService = new MetadataService { AllowEntityLoads = false };
                var nextCache = MetadataTestHelper.PersistentCache(path, rpc, nextService, orgId);
                var cached = Load(nextCache, lookup);
                Assert.AreEqual(0, nextService.EntityLoads);
                Assert.AreEqual("account", cached.LogicalName);
                Assert.AreEqual(1, cached.ObjectTypeCode);
                Assert.IsInstanceOfType<StringAttributeMetadata>(cached.Attributes.Single());
                Assert.AreEqual("name", cached.Attributes.Single().LogicalName);
                Assert.IsFalse(nextCache.TryGetRelationships(cached.LogicalName, out _));
            }
            finally
            {
                if (Directory.Exists(path))
                    Directory.Delete(path, true);
            }
        }

        private static EntityMetadataInfo Load(IAttributeMetadataCache cache, string lookup)
        {
            if (lookup == "name")
                return cache["ACCOUNT"];
            if (lookup == "otc")
                return cache[cache[1].LogicalName];

            return cache["account"];
        }

        private sealed class MetadataService : IOrganizationService
        {
            public int EntityLoads { get; private set; }
            public int StampRequests { get; private set; }
            public Guid OrgId { get; set; }
            public string OrgVersion { get; set; } = "9.2";
            public bool AllowEntityLoads { get; set; } = true;
            public string VersionStamp { get; set; } = "stamp";

            public OrganizationResponse Execute(OrganizationRequest request)
            {
                if (request is RetrieveVersionRequest)
                {
                    var response = new RetrieveVersionResponse();
                    response.Results["Version"] = OrgVersion;
                    return response;
                }
                if (request is WhoAmIRequest)
                {
                    var response = new WhoAmIResponse();
                    response.Results["OrganizationId"] = OrgId;
                    return response;
                }
                if (request is RetrieveMultipleRequest retrieveMultiple)
                {
                    var response = new RetrieveMultipleResponse();
                    EntityCollection result;

                    if (retrieveMultiple.Query is QueryExpression query && query.EntityName == "organization")
                    {
                        result = new EntityCollection(new[]
                        {
                            new Entity("organization") { ["name"] = "test" }
                        });
                    }
                    else
                    {
                        Assert.IsInstanceOfType<FetchExpression>(retrieveMultiple.Query);
                        result = new EntityCollection(new[]
                        {
                            new Entity("systemuser")
                            {
                                ["domainname"] = "test",
                                ["organization.localeid"] = new AliasedValue("organization", "localeid", 1033)
                            }
                        });
                    }

                    response.Results["EntityCollection"] = result;
                    return response;
                }
                if (request is RetrieveMetadataChangesRequest changes &&
                    changes.Query.Properties.PropertyNames.SequenceEqual(new[] { nameof(EntityMetadata.MetadataId) }))
                {
                    StampRequests++;
                    var stamp = new RetrieveMetadataChangesResponse();
                    stamp.Results["ServerVersionStamp"] = VersionStamp;
                    return stamp;
                }

                if (!AllowEntityLoads)
                    throw new InvalidOperationException("The entity must be loaded from the persistent cache");
                EntityLoads++;

                var entity = new EntityMetadata { LogicalName = "account" };
                typeof(EntityMetadata).GetProperty(nameof(EntityMetadata.ObjectTypeCode)).SetValue(entity, 1);
                typeof(EntityMetadata).GetProperty(nameof(EntityMetadata.PrimaryIdAttribute)).SetValue(entity, "accountid");
                typeof(EntityMetadata).GetProperty(nameof(EntityMetadata.Attributes)).SetValue(entity,
                    new AttributeMetadata[] { new StringAttributeMetadata { LogicalName = "name" } });
                typeof(EntityMetadata).GetProperty(nameof(EntityMetadata.OneToManyRelationships)).SetValue(entity,
                    new[] { new OneToManyRelationshipMetadata { ReferencedEntity = "account", ReferencingEntity = "contact" } });

                if (request is RetrieveEntityRequest retrieve)
                {
                    Assert.AreEqual("account", retrieve.LogicalName);
                    var response = new RetrieveEntityResponse();
                    response.Results["EntityMetadata"] = entity;
                    return response;
                }

                if (request is RetrieveMetadataChangesRequest byCode)
                {
                    var propertyName = byCode.Query.Criteria.Conditions.Single().PropertyName;

                    if (propertyName == nameof(EntityMetadata.ObjectTypeCode))
                    {
                        CollectionAssert.AreEquivalent(new[]
                        {
                            nameof(EntityMetadata.LogicalName),
                            nameof(EntityMetadata.DataProviderId),
                            nameof(EntityMetadata.PrimaryIdAttribute),
                            nameof(EntityMetadata.ObjectTypeCode)
                        }, byCode.Query.Properties.PropertyNames.ToArray());
                        Assert.IsNull(byCode.Query.AttributeQuery);
                        Assert.IsNull(byCode.Query.RelationshipQuery);
                    }
                    else if (propertyName == nameof(EntityMetadata.LogicalName))
                    {
                        Assert.AreEqual("account", (byCode.Query.Criteria.Conditions.Single().Value as string)?.ToLowerInvariant());
                    }
                    else
                    {
                        Assert.Fail("Unexpected metadata query property: " + propertyName);
                    }

                    var response = new RetrieveMetadataChangesResponse();
                    response.Results["EntityMetadata"] = new EntityMetadataCollection { entity };
                    return response;
                }

                throw new NotSupportedException(request.RequestName);
            }

            public Guid Create(Entity entity) => throw new NotSupportedException();
            public void Update(Entity entity) => throw new NotSupportedException();
            public void Delete(string entityName, Guid id) => throw new NotSupportedException();
            public Entity Retrieve(string entityName, Guid id, ColumnSet columnSet) => throw new NotSupportedException();
            public EntityCollection RetrieveMultiple(QueryBase query)
            {
                if (query is FetchExpression fetch && fetch.Query.Contains("<entity name='recordcountsnapshot' top='1'>"))
                    return new EntityCollection(new[] { new Entity("recordcountsnapshot") { ["lastupdated"] = DateTime.UtcNow } });

                Assert.IsInstanceOfType<QueryExpression>(query);
                Assert.AreEqual("organization", ((QueryExpression)query).EntityName);
                return new EntityCollection(new[] { new Entity("organization") { ["name"] = "test" } });
            }
            public void Associate(string entityName, Guid entityId, Relationship relationship, EntityReferenceCollection relatedEntities) => throw new NotSupportedException();
            public void Disassociate(string entityName, Guid entityId, Relationship relationship, EntityReferenceCollection relatedEntities) => throw new NotSupportedException();
        }
    }
}
