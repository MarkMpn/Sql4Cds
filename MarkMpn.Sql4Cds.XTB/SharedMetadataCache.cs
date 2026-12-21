using System;
using System.Collections.Generic;
using System.Linq;
using System.ServiceModel;
using System.Text;
using System.Threading.Tasks;
using MarkMpn.Sql4Cds.Engine;
using McTools.Xrm.Connection;
using Microsoft.Xrm.Sdk;
using Microsoft.Xrm.Sdk.Metadata;

namespace MarkMpn.Sql4Cds.XTB
{
    /// <summary>
    /// An <see cref="IAttributeMetadataCache"/> implementation that uses the metadata cache provided by XrmToolBox where possible
    /// </summary>
    class SharedMetadataCache : IAttributeMetadataCache
    {
        private readonly ConnectionDetail _connection;
        private readonly AttributeMetadataCache _innerCache;
        private readonly IRelationshipMetadataCache _relationships;
        private MetadataCache _lastCache;
        private IDictionary<string, EntityMetadata> _entitiesByName;
        private IDictionary<int, EntityMetadata> _entitiesByOtc;

        // Metadata cache updating was broken in first release, make sure we're only using it on later versions
        private static readonly bool _metadataCacheSupported = typeof(ConnectionDetail).Assembly.GetName().Version >= new Version("1.2021.6.44");

        public SharedMetadataCache(ConnectionDetail connection, IOrganizationService org)
        {
            _connection = connection;
            _innerCache = new AttributeMetadataCache(org);
            _relationships = new RelationshipMetadataCache(this);
        }

        private sealed class RelationshipMetadataCache : IRelationshipMetadataCache
        {
            private readonly SharedMetadataCache _owner;

            public RelationshipMetadataCache(SharedMetadataCache owner)
            {
                _owner = owner;
            }

            public EntityRelationshipMetadataInfo this[string logicalName]
            {
                get
                {
                    if (!_owner.CacheReady)
                        return _owner._innerCache.Relationships[logicalName];

                    _owner.LoadCache();

                    if (!_owner._entitiesByName.TryGetValue(logicalName, out var entityMetadata))
                        throw new FaultException($"Unknown table {logicalName}");

                    return EntityRelationshipMetadataInfo.FromEntityMetadata(entityMetadata);
                }
            }

            public bool TryGetRelationships(string logicalName, out EntityRelationshipMetadataInfo metadata)
            {
                return _owner.TryGetRelationships(logicalName, out metadata);
            }
        }

        /// <inheritdoc />
        public IRelationshipMetadataCache Relationships => _relationships;

        /// <inheritdoc />
        public EntityMetadataInfo this[string name]
        {
            get
            {
                if (!CacheReady)
                    return _innerCache[name];

                LoadCache();

                if (!_entitiesByName.TryGetValue(name, out var meta))
                    throw new FaultException($"Unknown table {name}");

                return EntityMetadataInfo.FromEntityMetadata(meta);
            }
        }

        /// <inheritdoc />
        public EntityTypeMetadataInfo this[int otc]
        {
            get
            {
                if (!CacheReady)
                    return _innerCache[otc];

                LoadCache();

                if (!_entitiesByOtc.TryGetValue(otc, out var meta))
                    throw new FaultException($"Unknown table {otc}");

                return EntityTypeMetadataInfo.FromEntityMetadata(meta);
            }
        }

        /// <inheritdoc />
        public bool TryGetEntity(string logicalName, out EntityMetadataInfo metadata)
        {
            if (!CacheReady)
                return _innerCache.TryGetEntity(logicalName, out metadata);

            LoadCache();

            if (_entitiesByName.TryGetValue(logicalName, out var entityMetadata))
            {
                metadata = EntityMetadataInfo.FromEntityMetadata(entityMetadata);
                return true;
            }

            metadata = null;
            return false;
        }

        public IReadOnlyDictionary<string, AttributeTextMetadataInfo> GetAttributeTextMetadata(string logicalName)
        {
            if (!CacheReady)
                return _innerCache.GetAttributeTextMetadata(logicalName);

            LoadCache();

            if (!_entitiesByName.TryGetValue(logicalName, out var entityMetadata))
                throw new FaultException($"Unknown table {logicalName}");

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
            if (!CacheReady)
                return _innerCache.TryGetAttributeTextMetadata(logicalName, out metadata);

            LoadCache();

            if (_entitiesByName.TryGetValue(logicalName, out var entityMetadata))
            {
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

            metadata = null;
            return false;
        }

        /// <inheritdoc />
        public bool TryGetRelationships(string logicalName, out EntityRelationshipMetadataInfo metadata)
        {
            if (!CacheReady)
                return _innerCache.TryGetRelationships(logicalName, out metadata);

            LoadCache();

            if (_entitiesByName.TryGetValue(logicalName, out var entityMetadata))
            {
                metadata = EntityRelationshipMetadataInfo.FromEntityMetadata(entityMetadata);
                return true;
            }

            metadata = null;
            return false;
        }

        /// <inheritdoc />
        public string[] RecycleBinEntities => _innerCache.RecycleBinEntities;

        private bool CacheReady
        {
            get
            {
                if (!_metadataCacheSupported)
                    return false;

                if (_connection.MetadataCacheLoader == null)
                    return false;

                if (_connection.MetadataCacheLoader.Status != TaskStatus.RanToCompletion)
                    return false;

                if (_connection.MetadataCacheLoader.Result == null)
                    return false;

                return true;
            }
        }

        private void LoadCache()
        {
            var cache = _connection.MetadataCacheLoader.Result;

            if (_lastCache == cache)
                return;

            _entitiesByName = cache.EntityMetadata.ToDictionary(e => e.LogicalName, StringComparer.OrdinalIgnoreCase);
            _entitiesByOtc = cache.EntityMetadata.ToDictionary(e => e.ObjectTypeCode.Value);
            _lastCache = cache;
        }

        public event EventHandler<MetadataLoadingEventArgs> MetadataLoading
        {
            add { _innerCache.MetadataLoading += value; }
            remove { _innerCache.MetadataLoading -= value; }
        }

        public IEnumerable<EntityMetadataInfo> GetAllEntities()
        {
            if (!CacheReady)
                return _innerCache.GetAllEntities();

            LoadCache();

            return _entitiesByName.Values.Select(e => EntityMetadataInfo.FromEntityMetadata(e));
        }

        public string[] TryGetRecycleBinEntities() => _innerCache.TryGetRecycleBinEntities();
    }
}
