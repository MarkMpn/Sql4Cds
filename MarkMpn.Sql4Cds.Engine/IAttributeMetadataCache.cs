using System.Collections.Generic;
using Microsoft.Xrm.Sdk;
using Microsoft.Xrm.Sdk.Metadata;

namespace MarkMpn.Sql4Cds.Engine
{
    /// <summary>
    /// Provides metadata for SQL &lt;-&gt; FetchXML conversion
    /// </summary>
    /// <remarks>
    /// Use the <see cref="AttributeMetadataCache"/> for a standard implementation, or provide your own if you already
    /// have a source of metadata available to improve the performance of query conversion
    /// </remarks>
    public interface IAttributeMetadataCache
    {
        /// <summary>
        /// Retrieves the metadata for an entity
        /// </summary>
        /// <param name="name">The logical name of the entity to get the metadata for</param>
        /// <returns>The metadata for the requested entity</returns>
        EntityMetadataInfo this[string name] { get; }

        /// <summary>
        /// Retrieves the metadata for an entity
        /// </summary>
        /// <param name="otc">The object type code of the entity to get the metadata for</param>
        /// <returns>The metadata for the requested entity</returns>
        EntityTypeMetadataInfo this[int otc] { get; }

        /// <summary>
        /// Gets a limited amount of entity metadata if it's already available in the cache
        /// </summary>
        /// <param name="logicalName">The logical name of the entity to get the metadata for</param>
        /// <param name="metadata">The cached view of the metadata for the requested entity</param>
        /// <returns><c>true</c> if the metadata was available in the cache, or <c>false</c> otherwise</returns>
        /// <remarks>
        /// If the data is not available in the cache, this method will return <c>false</c> and the <paramref name="metadata"/>
        /// parameter will be set to <c>null</c>. It will also start a background task to load the metadata so it may be available
        /// on later attempts
        /// </remarks>
        bool TryGetEntity(string logicalName, out EntityMetadataInfo metadata);


        /// <summary>
        /// Returns a list of entity logical names that are enabled for recycle bin access
        /// </summary>
        string[] RecycleBinEntities { get; }

        /// <summary>
        /// Gets a list of all available entities for autocomplete
        /// </summary>
        /// <returns>A list of all available entities for autocomplete</returns>
        /// <remarks>
        /// This should be fast to return but may be incomplete.
        /// </remarks>
        IEnumerable<EntityMetadataInfo> GetAllEntities();

        /// <summary>
        /// Gets a list of recycle bin enabled entities for autocomplete
        /// </summary>
        /// <returns>A list of entity logical names that are enabled for recycle bin access for autocomplete</returns>
        /// <remarks>
        /// This should be fast to return but may be incomplete.
        /// </remarks>
        string[] TryGetRecycleBinEntities();

        /// <summary>
        /// Gets the display name and description text for each attribute on the specified entity.
        /// </summary>
        /// <param name="logicalName">The logical name of the entity to get attribute text metadata for</param>
        /// <returns>A dictionary keyed by attribute logical name</returns>
        IReadOnlyDictionary<string, AttributeTextMetadataInfo> GetAttributeTextMetadata(string logicalName);

        /// <summary>
        /// Gets the display name and description text for each attribute on the specified entity if it's already available in the cache.
        /// </summary>
        /// <param name="logicalName">The logical name of the entity to get attribute text metadata for</param>
        /// <param name="metadata">The cached attribute text metadata dictionary</param>
        /// <returns><c>true</c> if the metadata was available in the cache, or <c>false</c> otherwise</returns>
        /// <remarks>
        /// If the data is not available in the cache, this method will return <c>false</c> and the <paramref name="metadata"/>
        /// parameter will be set to <c>null</c>. It will also start a background task to load the metadata so it may be available
        /// on later attempts.
        /// </remarks>
        bool TryGetAttributeTextMetadata(string logicalName, out IReadOnlyDictionary<string, AttributeTextMetadataInfo> metadata);


        /// <summary>
        /// Gets the relationship metadata cache.
        /// </summary>
        IRelationshipMetadataCache Relationships { get; }
    }

    /// <summary>
    /// Provides relationship metadata access patterns for blocking and background loading scenarios.
    /// </summary>
    public interface IRelationshipMetadataCache
    {
        /// <summary>
        /// Retrieves relationship metadata for an entity, blocking until available.
        /// </summary>
        /// <param name="logicalName">The logical name of the entity to get relationship metadata for</param>
        /// <returns>The relationship metadata for the requested entity</returns>
        EntityRelationshipMetadataInfo this[string logicalName] { get; }

        /// <summary>
        /// Gets relationship metadata for an entity if it's already available in the cache.
        /// </summary>
        /// <param name="logicalName">The logical name of the entity to get relationship metadata for</param>
        /// <param name="metadata">The cached relationship metadata</param>
        /// <returns><c>true</c> if the metadata was available in the cache, or <c>false</c> otherwise</returns>
        /// <remarks>
        /// If the data is not available in the cache, this method will return <c>false</c> and the <paramref name="metadata"/>
        /// parameter will be set to <c>null</c>. It may also start a background task to load the metadata.
        /// </remarks>
        bool TryGetRelationships(string logicalName, out EntityRelationshipMetadataInfo metadata);
    }

    /// <summary>
    /// A lightweight view of text metadata for an attribute.
    /// </summary>
    public class AttributeTextMetadataInfo
    {
        public Label DisplayName { get; set; }

        public Label Description { get; set; }
    }
}
