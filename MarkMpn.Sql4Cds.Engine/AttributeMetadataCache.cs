using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.ServiceModel;
using System.Threading.Tasks;
using System.Xml.Linq;
using Microsoft.Xrm.Sdk;
using Microsoft.Xrm.Sdk.Messages;
using Microsoft.Xrm.Sdk.Metadata;
using Microsoft.Xrm.Sdk.Metadata.Query;
using Microsoft.Xrm.Sdk.Query;

namespace MarkMpn.Sql4Cds.Engine
{
    /// <summary>
    /// A default implementation of <see cref="IAttributeMetadataCache"/>
    /// </summary>
    public class AttributeMetadataCache : IAttributeMetadataCache, IRelationshipMetadataCache
    {
        private readonly IOrganizationService _org;
        private readonly ConcurrentDictionary<string, byte> _loading;
        private readonly IDictionary<string, EntityMetadataInfo> _entityMetadata;
        private readonly ConcurrentDictionary<string, byte> _entityLoading;
        private readonly IDictionary<string, EntityRelationshipMetadataInfo> _relationshipMetadata;
        private readonly ConcurrentDictionary<string, byte> _relationshipLoading;
        private readonly IDictionary<string, IReadOnlyDictionary<string, AttributeTextMetadataInfo>> _attributeTextMetadata;
        private readonly ConcurrentDictionary<string, byte> _attributeTextLoading;
        private readonly IDictionary<int, EntityTypeMetadataInfo> _otcMetadata;
        private readonly IDictionary<string, Exception> _invalidEntities;
        private volatile bool _allEntitiesUnavailable = true;
        private volatile EntityMetadataInfo[] _allEntitiesCache;
        private readonly object _allEntitiesLock = new object();
        private Task _allEntitiesLoad;
        private readonly Lazy<string[]> _recycleBinEntities;
        private readonly Lazy<Task<string[]>> _recycleBinLoad;
        private readonly Lazy<int> _labelLanguageCode;

        /// <summary>
        /// Creates a new <see cref="AttributeMetadataCache"/>
        /// </summary>
        /// <param name="org">The <see cref="IOrganizationService"/> to retrieve the metadata from</param>
        public AttributeMetadataCache(IOrganizationService org)
        {
            _org = org;
            _loading = new ConcurrentDictionary<string, byte>(StringComparer.OrdinalIgnoreCase);
            _entityMetadata = new ConcurrentDictionary<string, EntityMetadataInfo>(StringComparer.OrdinalIgnoreCase);
            _entityLoading = new ConcurrentDictionary<string, byte>(StringComparer.OrdinalIgnoreCase);
            _relationshipMetadata = new ConcurrentDictionary<string, EntityRelationshipMetadataInfo>(StringComparer.OrdinalIgnoreCase);
            _relationshipLoading = new ConcurrentDictionary<string, byte>(StringComparer.OrdinalIgnoreCase);
            _attributeTextMetadata = new ConcurrentDictionary<string, IReadOnlyDictionary<string, AttributeTextMetadataInfo>>(StringComparer.OrdinalIgnoreCase);
            _attributeTextLoading = new ConcurrentDictionary<string, byte>(StringComparer.OrdinalIgnoreCase);
            _otcMetadata = new ConcurrentDictionary<int, EntityTypeMetadataInfo>();
            _invalidEntities = new ConcurrentDictionary<string, Exception>(StringComparer.OrdinalIgnoreCase);
            _labelLanguageCode = new Lazy<int>(GetLabelLanguageCode);
            _recycleBinEntities = new Lazy<string[]>(() =>
            {
                // Check the recyclebinconfig entity exists
                try
                {
                    _org.Execute(new RetrieveEntityRequest
                    {
                        LogicalName = "recyclebinconfig",
                        EntityFilters = EntityFilters.Entity,
                        RetrieveAsIfPublished = true
                    });
                }
                catch (FaultException<OrganizationServiceFault> ex) when (
                    ex.Detail.ErrorCode == unchecked((int)0x80040217) ||
                    ex.Detail.ErrorCode == unchecked((int)0x80041102))
                {
                    return null;
                }

                // https://learn.microsoft.com/en-us/power-apps/developer/data-platform/restore-deleted-records?tabs=sdk#detect-which-tables-are-enabled-for-recycle-bin
                var qry = new FetchExpression(@"
                    <fetch>
                      <entity name='recyclebinconfig'>
                        <filter type='and'>
                          <condition attribute='statecode'
                            operator='eq'
                            value='0' />
                          <condition attribute='isreadyforrecyclebin'
                            operator='eq'
                            value='1' />
                        </filter>
                        <link-entity name='entity'
                          from='entityid'
                          to='extensionofrecordid'
                          link-type='inner'
                          alias='entity'>
                          <attribute name='logicalname' />
                          <order attribute='logicalname' />
                        </link-entity>
                      </entity>
                    </fetch>");

                var resp = _org.RetrieveMultiple(qry);
                return resp.Entities
                    .Select(e => e.GetAttributeValue<AliasedValue>("entity.logicalname").Value as string)
                    .ToArray();
            });
            _recycleBinLoad = new Lazy<Task<string[]>>(() => Task.Run(() => _recycleBinEntities.Value));
        }

        /// <inheritdoc/>
        public IRelationshipMetadataCache Relationships => this;

        /// <inheritdoc cref="IAttributeMetadataCache.this{string}"/>
        public EntityMetadataInfo this[string name]
        {
            get
            {
                if (_entityMetadata.TryGetValue(name, out var value))
                    return value;

                if (_invalidEntities.TryGetValue(name, out var cachedEx))
                    throw cachedEx;

                try
                {
                    var metadata = (RetrieveMetadataChangesResponse)_org.Execute(new RetrieveMetadataChangesRequest
                    {
                        Query = new EntityQueryExpression
                        {
                            Criteria = new MetadataFilterExpression
                            {
                                Conditions =
                                {
                                    new MetadataConditionExpression(nameof(EntityMetadata.LogicalName), MetadataConditionOperator.Equals, name.ToLowerInvariant())
                                }
                            },
                            Properties = new MetadataPropertiesExpression
                            {
                                PropertyNames =
                                {
                                    nameof(EntityMetadata.LogicalName),
                                    nameof(EntityMetadata.LogicalCollectionName),
                                    nameof(EntityMetadata.DisplayCollectionName),
                                    nameof(EntityMetadata.DisplayName),
                                    nameof(EntityMetadata.Description),
                                    nameof(EntityMetadata.EnforceStateTransitions),
                                    nameof(EntityMetadata.IsArchivalEnabled),
                                    nameof(EntityMetadata.IsIntersect),
                                    nameof(EntityMetadata.IsRetentionEnabled),
                                    nameof(EntityMetadata.ObjectTypeCode),
                                    nameof(EntityMetadata.EntitySetName),
                                    nameof(EntityMetadata.PrimaryNameAttribute),
                                    nameof(EntityMetadata.PrimaryIdAttribute),
                                    nameof(EntityMetadata.DataProviderId),
                                    nameof(EntityMetadata.Attributes)
                                }
                            },
                            AttributeQuery = new AttributeQueryExpression
                            {
                                Properties = new MetadataPropertiesExpression
                                {
                                    PropertyNames =
                                    {
                                        nameof(AttributeMetadata.LogicalName),
                                        nameof(AttributeMetadata.AttributeOf),
                                        nameof(AttributeMetadata.AttributeType),
                                        nameof(AttributeMetadata.IsValidForUpdate),
                                        nameof(AttributeMetadata.IsValidForCreate),
                                        nameof(AttributeMetadata.IsValidForRead),
                                        nameof(LookupAttributeMetadata.Targets),
                                        nameof(EnumAttributeMetadata.OptionSet)
                                    }
                                }
                            }
                        }
                    });

                    if (metadata.EntityMetadata.Count == 0)
                        throw new FaultException<OrganizationServiceFault>(new OrganizationServiceFault { Message = "Unknown entity " + name, ErrorCode = unchecked((int)0x80041102) });

                    _entityMetadata[name] = EntityMetadataInfo.FromEntityMetadata(metadata.EntityMetadata[0]);

                    var entityLogicalNameProp = typeof(AttributeMetadata).GetProperty(nameof(AttributeMetadata.EntityLogicalName));
                    if (metadata.EntityMetadata[0].Attributes != null)
                    {
                        foreach (var attr in metadata.EntityMetadata[0].Attributes)
                            entityLogicalNameProp.SetValue(attr, name, null);
                    }

                    if (metadata.EntityMetadata[0].ObjectTypeCode != null)
                        _otcMetadata[metadata.EntityMetadata[0].ObjectTypeCode.Value] = EntityTypeMetadataInfo.FromEntityMetadata(metadata.EntityMetadata[0]);

                    return _entityMetadata[name];
                }
                catch (FaultException ex)
                {
                    _invalidEntities[name] = ex;
                    throw;
                }
                catch (Exception ex)
                {
                    _invalidEntities[name] = ex;
                    throw new FaultException<OrganizationServiceFault>(new OrganizationServiceFault { Message = ex.Message });
                }
            }
        }

        EntityRelationshipMetadataInfo IRelationshipMetadataCache.this[string logicalName]
        {
            get
            {
                if (_relationshipMetadata.TryGetValue(logicalName, out var relationshipMetadata))
                    return relationshipMetadata;

                var loaded = LoadRelationships(logicalName);
                _relationshipMetadata[logicalName] = loaded;
                return loaded;
            }
        }

        /// <inheritdoc cref="IAttributeMetadataCache.this{int}"/>
        public EntityTypeMetadataInfo this[int otc]
        {
            get
            {
                var metadata = _entityMetadata.Values.SingleOrDefault(e => e.ObjectTypeCode == otc);

                if (metadata != null)
                    return metadata;

                if (_otcMetadata.TryGetValue(otc, out var otcMetadata))
                    return otcMetadata;

                var qry = new RetrieveMetadataChangesRequest
                {
                    Query = new EntityQueryExpression
                    {
                        Criteria = new MetadataFilterExpression
                        {
                            Conditions =
                            {
                                new MetadataConditionExpression(nameof(EntityMetadata.ObjectTypeCode), MetadataConditionOperator.Equals, otc)
                            }
                        },
                        Properties = new MetadataPropertiesExpression
                        {
                            PropertyNames =
                            {
                                nameof(EntityMetadata.LogicalName),
                                nameof(EntityMetadata.DataProviderId),
                                nameof(EntityMetadata.PrimaryIdAttribute),
                                nameof(EntityMetadata.ObjectTypeCode)
                            }
                        }
                    }
                };

                var resp = (RetrieveMetadataChangesResponse) _org.Execute(qry);

                if (resp.EntityMetadata.Count == 0)
                    throw new FaultException<OrganizationServiceFault>(new OrganizationServiceFault { Message = "Unknown entity " + otc, ErrorCode = unchecked((int)0x80041102) });

                var result = EntityTypeMetadataInfo.FromEntityMetadata(resp.EntityMetadata[0]);
                _otcMetadata[otc] = result;
                return result;
            }
        }

        /// <inheritdoc/>
        public bool TryGetEntity(string logicalName, out EntityMetadataInfo metadata)
        {
            if (_entityMetadata.TryGetValue(logicalName, out metadata))
                return true;

            if (!_loading.ContainsKey(logicalName) && _entityLoading.TryAdd(logicalName, 0))
            {
                var task = Task.Run(() => this[logicalName]);
                OnMetadataLoading(new MetadataLoadingEventArgs(logicalName, task));
            }

            return false;
        }

        /// <inheritdoc/>
        public bool TryGetRelationships(string logicalName, out EntityRelationshipMetadataInfo metadata)
        {
            if (_relationshipMetadata.TryGetValue(logicalName, out metadata))
                return true;

            if (!_loading.ContainsKey(logicalName) && _relationshipLoading.TryAdd(logicalName, 0))
            {
                var task = Task.Run(() => ((IRelationshipMetadataCache)this)[logicalName]);
                OnMetadataLoading(new MetadataLoadingEventArgs(logicalName, task));
            }

            return false;
        }

        public IReadOnlyDictionary<string, AttributeTextMetadataInfo> GetAttributeTextMetadata(string logicalName)
        {
            if (_attributeTextMetadata.TryGetValue(logicalName, out var cached))
                return cached;

            var metadataChanges = (RetrieveMetadataChangesResponse)_org.Execute(new RetrieveMetadataChangesRequest
            {
                Query = new EntityQueryExpression
                {
                    Criteria = new MetadataFilterExpression
                    {
                        Conditions =
                        {
                            new MetadataConditionExpression(nameof(EntityMetadata.LogicalName), MetadataConditionOperator.Equals, logicalName.ToLowerInvariant())
                        }
                    },
                    Properties = new MetadataPropertiesExpression
                    {
                        PropertyNames =
                        {
                            nameof(EntityMetadata.LogicalName),
                            nameof(EntityMetadata.Attributes)
                        }
                    },
                    LabelQuery = new LabelQueryExpression
                    {
                        FilterLanguages = { _labelLanguageCode.Value }
                    },
                    AttributeQuery = new AttributeQueryExpression
                    {
                        Properties = new MetadataPropertiesExpression
                        {
                            PropertyNames =
                            {
                                nameof(AttributeMetadata.LogicalName),
                                nameof(AttributeMetadata.DisplayName),
                                nameof(AttributeMetadata.Description)
                            }
                        }
                    }
                }
            });

            if (metadataChanges.EntityMetadata.Count == 0)
                throw new FaultException<OrganizationServiceFault>(new OrganizationServiceFault { Message = "Unknown entity " + logicalName, ErrorCode = unchecked((int)0x80041102) });

            var result = metadataChanges.EntityMetadata[0].Attributes
                .Where(a => a.LogicalName != null)
                .ToDictionary(
                    a => a.LogicalName,
                    a => new AttributeTextMetadataInfo
                    {
                        DisplayName = a.DisplayName,
                        Description = a.Description
                    },
                    StringComparer.OrdinalIgnoreCase);

            _attributeTextMetadata[logicalName] = result;
            return result;
        }

        private int GetLabelLanguageCode()
        {
            try
            {
                var userLanguage = _org.RetrieveMultiple(new FetchExpression(@"
                    <fetch top='1'>
                      <entity name='usersettings'>
                        <attribute name='uilanguageid' />
                        <filter>
                          <condition attribute='systemuserid' operator='eq-userid' />
                        </filter>
                      </entity>
                    </fetch>"));

                var uiLanguageId = userLanguage.Entities
                    .Select(entity => entity.GetAttributeValue<int?>("uilanguageid"))
                    .FirstOrDefault(language => language != null);

                if (uiLanguageId != null)
                    return uiLanguageId.Value;
            }
            catch
            {
            }

            try
            {
                var orgLanguage = _org.RetrieveMultiple(new FetchExpression(@"
                    <fetch top='1'>
                      <entity name='organization'>
                        <attribute name='languagecode' />
                      </entity>
                    </fetch>"));

                var languageCode = orgLanguage.Entities
                    .Select(entity => entity.GetAttributeValue<int?>("languagecode"))
                    .FirstOrDefault(language => language != null);

                if (languageCode != null)
                    return languageCode.Value;
            }
            catch
            {
            }

            return 1033;
        }

        public bool TryGetAttributeTextMetadata(string logicalName, out IReadOnlyDictionary<string, AttributeTextMetadataInfo> metadata)
        {
            if (_attributeTextMetadata.TryGetValue(logicalName, out metadata))
                return true;

            if (!_loading.ContainsKey(logicalName) && _attributeTextLoading.TryAdd(logicalName, 0))
            {
                var task = Task.Run(() => GetAttributeTextMetadata(logicalName));
                OnMetadataLoading(new MetadataLoadingEventArgs(logicalName, task));
            }

            metadata = null;
            return false;
        }

        private EntityRelationshipMetadataInfo LoadRelationships(string logicalName)
        {
            var metadataChanges = (RetrieveMetadataChangesResponse)_org.Execute(new RetrieveMetadataChangesRequest
            {
                Query = new EntityQueryExpression
                {
                    Criteria = new MetadataFilterExpression
                    {
                        Conditions =
                        {
                            new MetadataConditionExpression(nameof(EntityMetadata.LogicalName), MetadataConditionOperator.Equals, logicalName.ToLowerInvariant())
                        }
                    },
                    Properties = new MetadataPropertiesExpression
                    {
                        PropertyNames =
                        {
                            nameof(EntityMetadata.LogicalName),
                            nameof(EntityMetadata.ManyToOneRelationships),
                            nameof(EntityMetadata.OneToManyRelationships),
                            nameof(EntityMetadata.ManyToManyRelationships),
                        }
                    },
                    RelationshipQuery = new RelationshipQueryExpression
                    {
                        Properties = new MetadataPropertiesExpression
                        {
                            PropertyNames =
                            {
                                nameof(OneToManyRelationshipMetadata.ReferencedEntity),
                                nameof(OneToManyRelationshipMetadata.ReferencedAttribute),
                                nameof(OneToManyRelationshipMetadata.ReferencingEntity),
                                nameof(OneToManyRelationshipMetadata.ReferencingAttribute),
                                nameof(OneToManyRelationshipMetadata.IsHierarchical),
                                nameof(ManyToManyRelationshipMetadata.Entity1IntersectAttribute),
                                nameof(ManyToManyRelationshipMetadata.Entity2IntersectAttribute)
                            }
                        }
                    }
                }
            });

            if (metadataChanges.EntityMetadata.Count == 0)
                throw new FaultException("Unknown entity " + logicalName);

            return EntityRelationshipMetadataInfo.FromEntityMetadata(metadataChanges.EntityMetadata[0]);
        }

        /// <inheritdoc/>
        public string[] RecycleBinEntities => _recycleBinEntities.Value;

        public event EventHandler<MetadataLoadingEventArgs> MetadataLoading;

        protected void OnMetadataLoading(MetadataLoadingEventArgs args)
        {
            MetadataLoading?.Invoke(this, args);
        }

        /// <inheritdoc/>
        public IEnumerable<EntityMetadataInfo> GetAllEntities()
        {
            lock (_allEntitiesLock)
            {
                if (_allEntitiesUnavailable && _allEntitiesCache == null)
                {
                    _allEntitiesCache = Array.Empty<EntityMetadataInfo>();
                    _allEntitiesUnavailable = false;

                    _allEntitiesLoad = Task.Run(() =>
                    {
                        var properties = new MetadataPropertiesExpression(
                            nameof(EntityMetadata.LogicalName),
                            nameof(EntityMetadata.DisplayName),
                            nameof(EntityMetadata.Description),
                            nameof(EntityMetadata.IsArchivalEnabled),
                            nameof(EntityMetadata.IsRetentionEnabled),
                            nameof(EntityMetadata.ObjectTypeCode),
                            nameof(EntityMetadata.DataProviderId));

                        _allEntitiesCache = ((RetrieveMetadataChangesResponse)_org.Execute(new RetrieveMetadataChangesRequest
                        {
                            Query = new EntityQueryExpression
                            {
                                Properties = properties
                            }
                        })).EntityMetadata
                        .Select(e => EntityMetadataInfo.FromEntityMetadata(e))
                        .ToArray();
                    });

                    _ = _allEntitiesLoad.ContinueWith(task =>
                    {
                        if (task.IsFaulted)
                        {
                            lock (_allEntitiesLock)
                            {
                                _allEntitiesCache = null;
                                _allEntitiesUnavailable = true;
                            }
                        }
                    }, TaskScheduler.Default);
                }

                return _allEntitiesCache ?? Array.Empty<EntityMetadataInfo>();
            }
        }

        public async Task EnsureAllEntitiesLoadedAsync()
        {
            Task load;
            lock (_allEntitiesLock)
            {
                GetAllEntities();
                load = _allEntitiesLoad;
            }

            if (load != null)
                await load.ConfigureAwait(false);
        }

        /// <inheritdoc/>
        public string[] TryGetRecycleBinEntities()
        {
            if (_recycleBinEntities.IsValueCreated)
                return _recycleBinEntities.Value;

            var load = _recycleBinLoad.Value;
            if (load.IsCompleted)
                return load.GetAwaiter().GetResult();
            return Array.Empty<string>();
        }
    }

    /// <summary>
    /// Holds the details of a metadata background loading event
    /// </summary>
    public class MetadataLoadingEventArgs : EventArgs
    {
        /// <summary>
        /// Creates a new <see cref="MetadataLoadingEventArgs"/>
        /// </summary>
        /// <param name="logicalName">The name of the entity the metadata is being loaded for</param>
        /// <param name="task">A task that indicates when the metadata has been loaded</param>
        public MetadataLoadingEventArgs(string logicalName, Task task)
        {
            LogicalName = logicalName;
            Task = task;
        }

        /// <summary>
        /// The name of the entity the metadata is being loaded for
        /// </summary>
        public string LogicalName { get; }

        /// <summary>
        /// A task that indicates when the metadata has been loaded
        /// </summary>
        public Task Task { get; }
    }
}
