using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using System.Threading;
using MarkMpn.Sql4Cds.Engine;
using Microsoft.Xrm.Sdk;
using Microsoft.Xrm.Sdk.Messages;
using Microsoft.Xrm.Sdk.Metadata;
using Microsoft.Xrm.Sdk.Metadata.Query;

namespace MarkMpn.Sql4Cds.LanguageServer.Connection
{
    internal class CachedMetadata : IAttributeMetadataCache, IRelationshipMetadataCache
    {
        private const string PrefixName = "name:";
        private const string PrefixOtc = "otc:";
        private const string SuffixEntity = ":entity";
        private const string SuffixAttributeText = ":attributetext";
        private const string SuffixRelationships = ":relationships";

        private readonly AttributeMetadataCache _defaultCache;
        private volatile bool _cacheUnavailable = true;
        private volatile EntityMetadataInfo[] _autocompleteCache;
        private readonly PersistentMetadataCache _persistentMetadataCache;
        private readonly Guid _orgId;
        private readonly Lazy<string> _version;
        private readonly ConcurrentDictionary<string, Lazy<EntityMetadataInfo>> _lazyEntities = new ConcurrentDictionary<string, Lazy<EntityMetadataInfo>>(StringComparer.OrdinalIgnoreCase);
        private readonly ConcurrentDictionary<string, Lazy<EntityRelationshipMetadataInfo>> _lazyRelationships = new ConcurrentDictionary<string, Lazy<EntityRelationshipMetadataInfo>>(StringComparer.OrdinalIgnoreCase);
        private readonly ConcurrentDictionary<string, Lazy<IReadOnlyDictionary<string, AttributeTextMetadataInfo>>> _lazyAttributeTextMetadata = new ConcurrentDictionary<string, Lazy<IReadOnlyDictionary<string, AttributeTextMetadataInfo>>>(StringComparer.OrdinalIgnoreCase);
        private readonly ConcurrentDictionary<int, Lazy<EntityTypeMetadataInfo>> _lazyEntityTypes = new ConcurrentDictionary<int, Lazy<EntityTypeMetadataInfo>>();
        private readonly Dictionary<string, Task> _entityLoading = new Dictionary<string, Task>(StringComparer.OrdinalIgnoreCase);
        private readonly Dictionary<string, Task> _relationshipLoading = new Dictionary<string, Task>(StringComparer.OrdinalIgnoreCase);
        private readonly Dictionary<string, Task> _attributeTextLoading = new Dictionary<string, Task>(StringComparer.OrdinalIgnoreCase);
        private readonly object _backgroundLoadLock = new object();
        private readonly SemaphoreSlim _backgroundLoader = new SemaphoreSlim(1);
        private readonly object _autocompleteLock = new object();
        private Task _autocompleteLoad;
        private Lazy<string[]> _recycleBinEntities;
        private Task<string[]> _recycleBinLoad;

        public CachedMetadata(IOrganizationService org, PersistentMetadataCache persistentMetadataCache, Guid orgId, string version)
        {
            _defaultCache = new AttributeMetadataCache(org);
            _persistentMetadataCache = persistentMetadataCache;
            _orgId = orgId;
            _version = new Lazy<string>(() =>
            {
                // An impossible entity ID returns the metadata stamp without loading any entities.
                var response = (RetrieveMetadataChangesResponse)org.Execute(new RetrieveMetadataChangesRequest
                {
                    Query = new EntityQueryExpression
                    {
                        Criteria = new MetadataFilterExpression
                        {
                            Conditions =
                            {
                                new MetadataConditionExpression(nameof(EntityMetadata.MetadataId), MetadataConditionOperator.Equals, Guid.Empty)
                            }
                        },
                        Properties = new MetadataPropertiesExpression(nameof(EntityMetadata.MetadataId))
                    }
                });
                if (String.IsNullOrEmpty(response.ServerVersionStamp))
                    throw new InvalidOperationException("Dataverse did not return a metadata version stamp");
                return version + ":" + response.ServerVersionStamp;
            }, LazyThreadSafetyMode.ExecutionAndPublication);
            _recycleBinEntities = new Lazy<string[]>(() => _persistentMetadataCache.GetLazyMetadata(
                _orgId, _version.Value, "autocomplete:recyclebin", 1, () => _defaultCache.RecycleBinEntities, allowNull: true),
                LazyThreadSafetyMode.ExecutionAndPublication);
        }

        public IRelationshipMetadataCache Relationships => this;

        public EntityMetadataInfo this[string name]
        {
            get
            {
                return GetLazyEntity(PrefixName + name.ToLowerInvariant() + SuffixEntity, () => _defaultCache[name]);
            }
        }

        public EntityTypeMetadataInfo this[int otc]
        {
            get
            {
                var loaded = _lazyEntities.Values
                    .Where(e => e.IsValueCreated)
                    .Select(e => e.Value)
                    .FirstOrDefault(e => e.ObjectTypeCode == otc);

                if (loaded != null)
                    return loaded;

                var entry = _lazyEntityTypes.GetOrAdd(otc, otcInner => new Lazy<EntityTypeMetadataInfo>(
                    () => _persistentMetadataCache.GetLazyMetadata(_orgId, _version.Value, PrefixOtc + otcInner, 3, () => _defaultCache[otcInner]),
                    LazyThreadSafetyMode.ExecutionAndPublication));

                try
                {
                    return entry.Value;
                }
                catch
                {
                    _lazyEntityTypes.TryRemove(otc, out _);
                    throw;
                }
            }
        }

        public bool TryGetEntity(string logicalName, out EntityMetadataInfo metadata)
        {
            if (TryGetEntityInternal(logicalName, out metadata))
            {
                return true;
            }

            metadata = null;
            return false;
        }

        public IReadOnlyDictionary<string, AttributeTextMetadataInfo> GetAttributeTextMetadata(string logicalName)
        {
            return GetLazyAttributeTextMetadata(PrefixName + logicalName.ToLowerInvariant() + SuffixAttributeText, () => LoadAttributeTextMetadata(logicalName));
        }

        public bool TryGetAttributeTextMetadata(string logicalName, out IReadOnlyDictionary<string, AttributeTextMetadataInfo> metadata)
        {
            var key = PrefixName + logicalName.ToLowerInvariant() + SuffixAttributeText;
            var entry = GetLazyAttributeTextMetadataEntry(key, () => LoadAttributeTextMetadata(logicalName));

            if (entry.IsValueCreated)
            {
                lock (_backgroundLoadLock)
                    _attributeTextLoading.Remove(logicalName);

                metadata = entry.Value;
                return true;
            }

            lock (_backgroundLoadLock)
            {
                if (!_attributeTextLoading.TryGetValue(logicalName, out var load) || load.IsCompleted)
                {
                    if (_persistentMetadataCache.TryGetLazyMetadata(_orgId, () => _version.Value, key, 1, out metadata))
                    {
                        var cached = metadata;
                        var diskEntry = new Lazy<IReadOnlyDictionary<string, AttributeTextMetadataInfo>>(() => cached, LazyThreadSafetyMode.ExecutionAndPublication);
                        _ = diskEntry.Value;
                        _lazyAttributeTextMetadata[key] = diskEntry;
                        return true;
                    }

                    _attributeTextLoading[logicalName] = LoadLazyAttributeTextMetadataAsync(logicalName);
                }
            }

            metadata = null;
            return false;
        }

        public bool TryGetRelationships(string logicalName, out EntityRelationshipMetadataInfo metadata)
        {
            if (TryGetRelationshipInternal(logicalName, out metadata))
                return true;

            metadata = null;
            return false;
        }

        EntityRelationshipMetadataInfo IRelationshipMetadataCache.this[string logicalName]
        {
            get
            {
                return GetLazyRelationship(PrefixName + logicalName.ToLowerInvariant() + SuffixRelationships, () => _defaultCache.Relationships[logicalName]);
            }
        }

        private async Task LoadLazyAttributeTextMetadataAsync(string logicalName)
        {
            await _backgroundLoader.WaitAsync().ConfigureAwait(false);
            try
            {
                _ = GetLazyAttributeTextMetadata(PrefixName + logicalName.ToLowerInvariant() + SuffixAttributeText, () => LoadAttributeTextMetadata(logicalName));
            }
            catch (Exception ex)
            {
                _persistentMetadataCache.ReportLazyLoadFailure(logicalName + SuffixAttributeText, ex);
            }
            finally
            {
                _backgroundLoader.Release();
            }
        }

        private bool TryGetEntityInternal(string logicalName, out EntityMetadataInfo metadata)
        {
            var key = PrefixName + logicalName.ToLowerInvariant() + SuffixEntity;
            var entry = GetLazyEntry(key, () => _defaultCache[logicalName]);

            if (entry.IsValueCreated)
            {
                lock (_backgroundLoadLock)
                    _entityLoading.Remove(logicalName);

                metadata = entry.Value;
                return true;
            }

            lock (_backgroundLoadLock)
            {
                if (!_entityLoading.TryGetValue(logicalName, out var load) || load.IsCompleted)
                {
                    if (_persistentMetadataCache.TryGetLazyMetadata(_orgId, () => _version.Value, key, 4, out metadata))
                    {
                        var cached = metadata;
                        var diskEntry = new Lazy<EntityMetadataInfo>(() => cached, LazyThreadSafetyMode.ExecutionAndPublication);
                        _ = diskEntry.Value;
                        _lazyEntities[key] = diskEntry;
                        if (cached.ObjectTypeCode != null)
                            _lazyEntityTypes.TryAdd(cached.ObjectTypeCode.Value, new Lazy<EntityTypeMetadataInfo>(() => cached, LazyThreadSafetyMode.ExecutionAndPublication));
                        return true;
                    }

                    _entityLoading[logicalName] = LoadLazyEntityAsync(logicalName);
                }
            }

            metadata = null;
            return false;
        }

        private bool TryGetRelationshipInternal(string logicalName, out EntityRelationshipMetadataInfo metadata)
        {
            var key = PrefixName + logicalName.ToLowerInvariant() + SuffixRelationships;
            var entry = GetLazyRelationshipEntry(key, () => _defaultCache.Relationships[logicalName]);

            if (entry.IsValueCreated)
            {
                lock (_backgroundLoadLock)
                    _relationshipLoading.Remove(logicalName);

                metadata = entry.Value;
                return true;
            }

            lock (_backgroundLoadLock)
            {
                if (!_relationshipLoading.TryGetValue(logicalName, out var load) || load.IsCompleted)
                {
                    if (_persistentMetadataCache.TryGetLazyMetadata(_orgId, () => _version.Value, key, 1, out metadata))
                    {
                        var cached = metadata;
                        var diskEntry = new Lazy<EntityRelationshipMetadataInfo>(() => cached, LazyThreadSafetyMode.ExecutionAndPublication);
                        _ = diskEntry.Value;
                        _lazyRelationships[key] = diskEntry;
                        return true;
                    }

                    _relationshipLoading[logicalName] = LoadLazyRelationshipAsync(logicalName);
                }
            }

            metadata = null;
            return false;
        }

        private IReadOnlyDictionary<string, AttributeTextMetadataInfo> LoadAttributeTextMetadata(string logicalName)
        {
            return _defaultCache.GetAttributeTextMetadata(logicalName);
        }

        public string[] RecycleBinEntities
        {
            get
            {
                Lazy<string[]> entities;
                lock (_backgroundLoadLock)
                    entities = _recycleBinEntities;
                return entities.Value;
            }
        }

        private Lazy<IReadOnlyDictionary<string, AttributeTextMetadataInfo>> GetLazyAttributeTextMetadataEntry(string key, Func<IReadOnlyDictionary<string, AttributeTextMetadataInfo>> load)
        {
            return _lazyAttributeTextMetadata.GetOrAdd(key, keyInner => new Lazy<IReadOnlyDictionary<string, AttributeTextMetadataInfo>>(
                () => _persistentMetadataCache.GetLazyMetadata(_orgId, _version.Value, keyInner, 1, load),
                LazyThreadSafetyMode.ExecutionAndPublication));
        }

        private IReadOnlyDictionary<string, AttributeTextMetadataInfo> GetLazyAttributeTextMetadata(string key, Func<IReadOnlyDictionary<string, AttributeTextMetadataInfo>> load)
        {
            var entry = GetLazyAttributeTextMetadataEntry(key, load);
            try
            {
                return entry.Value;
            }
            catch
            {
                _lazyAttributeTextMetadata.TryRemove(key, out _);
                throw;
            }
        }

        private async Task LoadLazyEntityAsync(string logicalName)
        {
            await _backgroundLoader.WaitAsync().ConfigureAwait(false);
            try
            {
                await Task.Run(() => this[logicalName]).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                _persistentMetadataCache.ReportLazyLoadFailure(logicalName, ex);
            }
            finally
            {
                _backgroundLoader.Release();
            }
        }

        private async Task LoadLazyRelationshipAsync(string logicalName)
        {
            await _backgroundLoader.WaitAsync().ConfigureAwait(false);
            try
            {
                _ = GetLazyRelationship(PrefixName + logicalName.ToLowerInvariant() + SuffixRelationships, () => _defaultCache.Relationships[logicalName]);
            }
            catch (Exception ex)
            {
                _persistentMetadataCache.ReportLazyLoadFailure(logicalName + SuffixRelationships, ex);
            }
            finally
            {
                _backgroundLoader.Release();
            }
        }

        private Lazy<EntityMetadataInfo> GetLazyEntry(string key, Func<EntityMetadataInfo> load)
        {
            return _lazyEntities.GetOrAdd(key, keyInner => new Lazy<EntityMetadataInfo>(
                () => _persistentMetadataCache.GetLazyMetadata(_orgId, _version.Value, keyInner, 4, load),
                LazyThreadSafetyMode.ExecutionAndPublication));
        }

        private EntityMetadataInfo GetLazyEntity(string key, Func<EntityMetadataInfo> load)
        {
            var entry = GetLazyEntry(key, load);
            try
            {
                var entity = entry.Value;
                _lazyEntities.TryAdd(PrefixName + entity.LogicalName.ToLowerInvariant() + SuffixEntity, entry);
                if (entity.ObjectTypeCode != null)
                    _lazyEntityTypes.TryAdd(entity.ObjectTypeCode.Value, new Lazy<EntityTypeMetadataInfo>(() => entity, LazyThreadSafetyMode.ExecutionAndPublication));
                return entity;
            }
            catch
            {
                _lazyEntities.TryRemove(key, out _);
                throw;
            }
        }

        private Lazy<EntityRelationshipMetadataInfo> GetLazyRelationshipEntry(string key, Func<EntityRelationshipMetadataInfo> load)
        {
            return _lazyRelationships.GetOrAdd(key, keyInner => new Lazy<EntityRelationshipMetadataInfo>(
                () => _persistentMetadataCache.GetLazyMetadata(_orgId, _version.Value, keyInner, 1, load),
                LazyThreadSafetyMode.ExecutionAndPublication));
        }

        private EntityRelationshipMetadataInfo GetLazyRelationship(string key, Func<EntityRelationshipMetadataInfo> load)
        {
            var entry = GetLazyRelationshipEntry(key, load);
            try
            {
                return entry.Value;
            }
            catch
            {
                _lazyRelationships.TryRemove(key, out _);
                throw;
            }
        }

        public IEnumerable<EntityMetadataInfo> GetAllEntities()
        {
            lock (_autocompleteLock)
            {
                if (_cacheUnavailable && _autocompleteCache == null)
                {
                    if (_persistentMetadataCache.TryGetLazyMetadata(
                        _orgId, () => _version.Value, "autocomplete:entities", 2, out EntityMetadataInfo[] cached))
                    {
                        _autocompleteCache = cached;
                        _cacheUnavailable = false;
                        return cached;
                    }

                    // Start loading a basic cache in the background to use for autocomplete
                    _autocompleteCache = Array.Empty<EntityMetadataInfo>();
                    _cacheUnavailable = false;

                    var load = _autocompleteLoad = Task.Run(() =>
                    {
                        EntityMetadataInfo[] LoadEntities()
                        {
                            _defaultCache.EnsureAllEntitiesLoadedAsync().GetAwaiter().GetResult();
                            return _defaultCache.GetAllEntities().ToArray();
                        }

                        _autocompleteCache = _persistentMetadataCache.GetLazyMetadata(_orgId, _version.Value, "autocomplete:entities", 2, LoadEntities);
                    });
                    _ = load.ContinueWith(task =>
                    {
                        if (task.IsFaulted)
                        {
                            _persistentMetadataCache.ReportLazyLoadFailure("autocomplete", task.Exception.GetBaseException());
                            lock (_autocompleteLock)
                            {
                                _autocompleteCache = null;
                                _cacheUnavailable = true;
                            }
                        }
                    }, TaskScheduler.Default);
                }

                return _autocompleteCache ?? Array.Empty<EntityMetadataInfo>();
            }
        }

        internal async Task EnsureAllEntitiesLoadedAsync()
        {
            Task load;
            lock (_autocompleteLock)
            {
                GetAllEntities();
                load = _autocompleteLoad;
            }
            if (load != null)
                await load.ConfigureAwait(false);
        }

        public string[] TryGetRecycleBinEntities()
        {
            Task<string[]> load;
            lock (_backgroundLoadLock)
            {
                if (_recycleBinEntities.IsValueCreated)
                    return _recycleBinEntities.Value;

                if (_recycleBinLoad == null && _persistentMetadataCache.TryGetLazyMetadata(
                    _orgId, () => _version.Value, "autocomplete:recyclebin", 1, out string[] cached, allowNull: true))
                {
                    _recycleBinEntities = new Lazy<string[]>(() => cached, LazyThreadSafetyMode.ExecutionAndPublication);
                    return _recycleBinEntities.Value;
                }
                load = _recycleBinLoad ??= Task.Run(() => _recycleBinEntities.Value);
            }
            if (load.IsCompleted)
                return load.GetAwaiter().GetResult();
            return Array.Empty<string>();
        }
    }
}