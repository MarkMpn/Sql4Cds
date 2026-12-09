using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Data.Common;
using System.IdentityModel.Tokens.Jwt;
using System.IO;
using System.Linq;
using System.Security.Cryptography;
using System.Text;
using Data8.PowerPlatform.Dataverse.Client;
using MarkMpn.Sql4Cds.Engine;
using MarkMpn.Sql4Cds.Engine.ExecutionPlan;
using MarkMpn.Sql4Cds.LanguageServer.Connection.Contracts;
using MarkMpn.Sql4Cds.LanguageServer.Pptb;
using MarkMpn.Sql4Cds.LanguageServer.Configuration;
using MarkMpn.Sql4Cds.Telemetry;
using StreamJsonRpc;
using Microsoft.Crm.Sdk.Messages;
using Microsoft.PowerPlatform.Dataverse.Client;
using Microsoft.Xrm.Sdk;
using Microsoft.Xrm.Sdk.Messages;
using Microsoft.Xrm.Sdk.Query;

namespace MarkMpn.Sql4Cds.LanguageServer.Connection
{
    class ConnectionManager
    {
        private readonly PersistentMetadataCache _persistentMetadataCache;
        private readonly PptbRpcChunking _pptbRpcChunking;
        private readonly JsonRpc _rpc;
        internal readonly ConcurrentDictionary<string, DataSource> _dataSources;
        internal readonly ConcurrentDictionary<string, string> _connectedDataSource;
        private readonly ConcurrentDictionary<string, Sql4CdsConnection> _connections;
        private readonly object _settingsLock = new object();
        private bool _includeDetailedErrorTelemetry;

        public string ApplicationName { get; set; } = "SQL 4 CDS";

        static ConnectionManager()
        {
            ApplicationInsightsTelemetry.IsEnabled = () => Sql4CdsSettings.Instance?.EnableTelemetry ?? true;
        }

        public ConnectionManager(PersistentMetadataCache persistentMetadataCache, PptbRpcChunking pptbRpcChunking, JsonRpc rpc)
        {
            _persistentMetadataCache = persistentMetadataCache;
            _pptbRpcChunking = pptbRpcChunking;
            _rpc = rpc;
            _dataSources = new ConcurrentDictionary<string, DataSource>();
            _connectedDataSource = new ConcurrentDictionary<string, string>();
            _connections = new ConcurrentDictionary<string, Sql4CdsConnection>();
        }

        public virtual Session Connect(ConnectionDetails connection, string ownerUri)
        {
            var dataSourceName = GetDataSourceName(connection);

            if (ownerUri == null)
                ownerUri = Guid.NewGuid().ToString("N");

            var ds = _dataSources.GetOrAdd(dataSourceName, (_) => CreateDataSource(connection));
            // Names are SQL database aliases, not credential identities. Never silently
            // reuse a name for another profile or for changed authentication settings.
            if (((DataSourceWithInfo)ds).ConnectionIdentity != GetConnectionIdentity(connection))
                throw new InvalidOperationException("A connection with this name is still using different settings. Disconnect its query editors and refresh Object Explorer, then reconnect.");
            _connectedDataSource[ownerUri] = dataSourceName;

            return GetConnection(ownerUri);
        }

        public virtual void Disconnect(string ownerUri)
        {
            if (_connectedDataSource.TryRemove(ownerUri, out var dataSourceName) &&
                !_connectedDataSource.Any(kvp => kvp.Value == dataSourceName))
                _dataSources.TryRemove(dataSourceName, out _);

            _connections.TryRemove(ownerUri, out _);
        }

        public virtual Session AssociateConnection(string pendingOwnerUri, string ownerUri)
        {
            var dataSourceName = _connectedDataSource[pendingOwnerUri];
            Disconnect(ownerUri);
            _connectedDataSource[ownerUri] = dataSourceName;
            if (_connections.TryRemove(pendingOwnerUri, out var connection))
                _connections[ownerUri] = connection;
            _connectedDataSource.TryRemove(pendingOwnerUri, out _);
            return GetConnection(ownerUri);
        }

        public Session AttachConnection(string sourceOwnerUri, string ownerUri)
        {
            if (String.IsNullOrEmpty(sourceOwnerUri) ||
                !_connectedDataSource.TryGetValue(sourceOwnerUri, out var dataSourceName) ||
                !_dataSources.ContainsKey(dataSourceName))
                throw new InvalidOperationException("The selected connection has not been registered");

            if (sourceOwnerUri == ownerUri)
                throw new InvalidOperationException("A document cannot be associated with itself");

            Disconnect(ownerUri);
            _connectedDataSource[ownerUri] = dataSourceName;
            return GetConnection(ownerUri);
        }

        public Session GetConnection(string ownerUri)
        {
            if (!_connectedDataSource.TryGetValue(ownerUri, out var dsName))
                return null;

            if (!_dataSources.TryGetValue(dsName, out var ds))
                return null;

            Sql4CdsConnection con;
            lock (_settingsLock)
            {
                con = _connections.GetOrAdd(ownerUri, _ => new Sql4CdsConnection(_dataSources) { ApplicationName = ApplicationName });
                con.IncludeDetailedErrorTelemetry = _includeDetailedErrorTelemetry;
                ApplicationInsightsTelemetry.Attach(con);
            }
            con.ChangeDatabase(ds.Name);

            return new Session
            {
                SessionId = ownerUri,
                DataSource = (DataSourceWithInfo)ds,
                Connection = con
            };
        }

        public IDictionary<string, DataSource> GetAllConnections()
        {
            return _dataSources
                .Values
                .Cast<DataSource>()
                .ToDictionary(ds => ds.Name);
        }

        public void SetIncludeDetailedErrorTelemetry(bool includeDetailedErrorTelemetry)
        {
            lock (_settingsLock)
            {
                _includeDetailedErrorTelemetry = includeDetailedErrorTelemetry;
                foreach (var connection in _connections.Values)
                    connection.IncludeDetailedErrorTelemetry = includeDetailedErrorTelemetry;
            }
        }

        private Uri GetUri(ConnectionDetails connection)
        {
            string url = null;

            if (connection.Options.TryGetValue("connectionString", out var x) && x is string conStr)
            {
                var builder = new DbConnectionStringBuilder();
                builder.ConnectionString = conStr;

                foreach (var keyword in new[] { "ServiceUri", "Service Uri", "Url", "Server"})
                {
                    if (builder.TryGetValue(keyword, out x) && x is string s)
                    {
                        url = s;
                        break;
                    }
                }

                if (url == null)
                    throw new ArgumentOutOfRangeException("Missing url");
            }
            else if (!connection.Options.TryGetValue("authenticationType", out x) || !(x is string authType))
            {
                throw new ArgumentOutOfRangeException("Missing authenticationType");
            }
            else if (!connection.Options.TryGetValue("url", out x) || (url = x as string) == null)
            {
                throw new ArgumentOutOfRangeException("Missing url");
            }
            else
            {
                if (!url.Contains("://"))
                    url = "https://" + url;
                else if (!url.StartsWith("https://"))
                    throw new ArgumentOutOfRangeException("Only HTTPS URLs are allowed");
            }

            return new Uri(url);
        }

        private string GetDataSourceName(ConnectionDetails connection)
        {
            if (connection.Options.TryGetValue("connectionName", out var x) && x is string name && !String.IsNullOrEmpty(name))
            {
                return name;
            }
            else
            {
                var uri = GetUri(connection);

                if (uri.Host.EndsWith(".dynamics.com") ||
                    String.IsNullOrEmpty(uri.AbsolutePath) ||
                    uri.AbsolutePath == "/" ||
                    uri.AbsolutePath.Equals("/XRMServices/2011/Organization.svc", StringComparison.OrdinalIgnoreCase))
                {
                    // Online and IFD instances are identified by the host name
                    return uri.Host;
                }
                else
                {
                    // On-prem instances are identified by the org name in the URL
                    return uri.AbsolutePath.Split('/')[1];
                }
            }
        }

        private DataSourceWithInfo CreateDataSource(ConnectionDetails connection)
        {
            IOrganizationService org;
            string url;

            if (connection.Options.TryGetValue("connectionString", out var x) && x is string conStr)
            {
                org = new ServiceClient(conStr);
                url = ((ServiceClient)org).ConnectedOrgUriActual.ToString();
            }
            else if (!connection.Options.TryGetValue("authenticationType", out x) || !(x is string authType))
            {
                throw new ArgumentOutOfRangeException("Missing authenticationType");
            }
            else if (!connection.Options.TryGetValue("url", out x) || (url = x as string) == null)
            {
                throw new ArgumentOutOfRangeException("Missing url");
            }
            else
            {
                if (!url.Contains("://"))
                    url = "https://" + url;
                else if (!url.StartsWith("https://"))
                    throw new ArgumentOutOfRangeException("Only HTTPS URLs are allowed");

                switch (authType)
                {
                    case "AzureMFA":
                        string oauthUsername = null;

                        // Azure Data Studio supplies an account token. Other hosts can supply a user
                        // name directly or omit it and allow ServiceClient to show an account picker.
                        if (connection.Options.TryGetValue("azureAccountToken", out x) && x is string accountToken && !String.IsNullOrWhiteSpace(accountToken))
                        {
                            var token = new JwtSecurityToken(accountToken);
                            oauthUsername = token.Claims.FirstOrDefault(c => c.Type == "upn" || c.Type == "preferred_username")?.Value;
                        }
                        else if (connection.Options.TryGetValue("user", out x) && x is string user && !String.IsNullOrWhiteSpace(user))
                        {
                            oauthUsername = user;
                        }

                        var oauth = new DbConnectionStringBuilder
                        {
                            ["AuthType"] = "OAuth", ["Url"] = url,
                            ["AppId"] = "51f81489-12ee-4a9e-aaae-a2591f45987d",
                            ["RedirectUri"] = "http://localhost", ["LoginPrompt"] = "Auto",
                            ["TokenCacheStorePath"] = GetTokenCachePath()
                        };
                        if (oauthUsername != null) oauth["Username"] = oauthUsername;
                        org = new ServiceClient(oauth.ConnectionString);
                        break;

                    case "None":
                        if (!connection.Options.TryGetValue("clientid", out x) || !(x is string clientId))
                            throw new ArgumentOutOfRangeException("Missing Client ID");
                        if (!connection.Options.TryGetValue("clientsecret", out x) || !(x is string clientSecret))
                            throw new ArgumentOutOfRangeException("Missing Client Secret");
                        if (!connection.Options.TryGetValue("redirectUrl", out x) || !(x is string redirectUrl))
                            throw new ArgumentOutOfRangeException("Missing Redirect URL");

                        org = new ServiceClient(new DbConnectionStringBuilder
                        {
                            ["AuthType"] = "ClientSecret", ["Url"] = url,
                            ["ClientId"] = clientId, ["ClientSecret"] = clientSecret,
                            ["RedirectUri"] = redirectUrl, ["LoginPrompt"] = "Never",
                            ["TokenCacheStorePath"] = GetTokenCachePath()
                        }.ConnectionString);
                        break;

                    case "SqlLogin":
                        if (!connection.Options.TryGetValue("user", out x) || !(x is string ifdUsername))
                            throw new ArgumentOutOfRangeException("Missing user");
                        if (!connection.Options.TryGetValue("password", out x) || !(x is string ifdPassword))
                            throw new ArgumentOutOfRangeException("Missing password");

                        org = new OnPremiseClient(url, ifdUsername, ifdPassword);
                        break;

                    case "Integrated":
                        org = new OnPremiseClient(url);
                        break;

                    case "PPTB":
                        // Power Platform ToolBox never exposes the access token, so all requests are proxied
                        // back to the tool which executes them using its own Dataverse API
                        if (!connection.Options.TryGetValue("connectionTarget", out var connectionTarget) || connectionTarget == null)
                            connectionTarget = "primary";

                        org = new PptbOrganizationService(new JsonRpcWebApiTransport(_rpc, _pptbRpcChunking, connectionTarget), url, GetDataSourceName(connection));
                        break;

                    default:
                        throw new ArgumentOutOfRangeException("Unknown authenticationType " + authType);
                }
            }

            ValidateConnection(org);

            var dataSource = new DataSourceWithInfo(org, url, _persistentMetadataCache, GetDataSourceName(connection));
            dataSource.ConnectionIdentity = GetConnectionIdentity(connection);

            return dataSource;
        }

        private string GetTokenCachePath()
        {
            var dataDir = Environment.GetEnvironmentVariable("SQL4CDS_DATA_DIR");

            if (String.IsNullOrWhiteSpace(dataDir))
                dataDir = Path.GetDirectoryName(GetType().Assembly.Location);

            Directory.CreateDirectory(dataDir);
            return Path.Combine(dataDir, "TokenCache");
        }

        internal static string GetConnectionIdentity(ConnectionDetails connection)
        {
            // ADS refreshes its account token independently of the underlying connection.
            // Profile identity is supplied by VS Code; keep legacy ADS reuse unchanged.
            if (!connection.Options.ContainsKey("connectionId")) return null;
            var options = new SortedDictionary<string, object>(connection.Options, StringComparer.Ordinal);
            var json = Newtonsoft.Json.JsonConvert.SerializeObject(options);
            return Convert.ToBase64String(SHA256.HashData(Encoding.UTF8.GetBytes(json)));
        }

        private void ValidateConnection(IOrganizationService org)
        {
            if (org is ServiceClient svc && !svc.IsReady)
                throw new InvalidOperationException(svc.LastError);
        }

        public bool ChangeConnection(string ownerUri, string newDatabase)
        {
            if (!_dataSources.ContainsKey(newDatabase))
                return false;

            _connectedDataSource[ownerUri] = newDatabase;
            return true;
        }
    }

    class DataSourceWithInfo : DataSource
    {
        private sealed class DataSourceInfo
        {
            public string UniqueName { get; set; }
            public Guid OrgId { get; set; }
            public Version Version { get; set; }
            public IAttributeMetadataCache Metadata { get; set; }
            public ITableSizeCache TableSizeCache { get; set; }
            public IMessageCache MessageCache { get; set; }
        }

        public string ConnectionIdentity { get; set; }
        private readonly string _url;

        public DataSourceWithInfo(IOrganizationService org, string url, PersistentMetadataCache persistentMetadataCache, string name = null)
            : this(org, url, CreateDataSourceInfo(org, persistentMetadataCache), name)
        {
        }

        private DataSourceWithInfo(IOrganizationService org, string url, DataSourceInfo info, string name)
            : base(name ?? info.UniqueName, org, info.Metadata, info.TableSizeCache, info.MessageCache, info.Version)
        {
            UniqueName = info.UniqueName ?? Name;
            ServerName = new Uri(url).Host;
            _url = url;
            OrgId = info.OrgId;
            if (org is PptbOrganizationService pptb)
            {
                pptb.SetMetadataCache(Metadata);
                pptb.MessageCache = MessageCache;
            }

            // Get the LocaleId and Username in one query. We need to get the OrgId separately earlier so the
            // PersistentMetadataCache can store the metadata appropriately when translating this query (for PPTB)
            var query = """
                <fetch>
                    <entity name="systemuser">
                        <attribute name="domainname" />
                        <link-entity name="organization" from="organizationid" to="organizationid" link-type="inner" alias="organization">
                            <attribute name="localeid" />
                        </link-entity>
                        <filter>
                            <condition attribute="systemuserid" operator="eq-userid" />
                        </filter>
                    </entity>
                </fetch>
                """;

            var response = org.Execute(new RetrieveMultipleRequest { Query = new FetchExpression(query) }) as RetrieveMultipleResponse;
            var user = response.EntityCollection.Entities.Single();
            Username = user.GetAttributeValue<string>("domainname");
            DefaultCollation = CollationFromLocaleId((int)user.GetAttributeValue<AliasedValue>("organization.localeid")?.Value);
        }

        private static DataSourceInfo CreateDataSourceInfo(IOrganizationService org, PersistentMetadataCache persistentMetadataCache)
        {
            string uniqueName = null;

            if (org is ServiceClient svc)
                uniqueName = svc.ConnectedOrgUniqueName;

            if (uniqueName == null && org is IServiceClient sc)
                uniqueName = sc.Name;

            Guid orgId;

            if (org is ServiceClient connected)
            {
                orgId = connected.ConnectedOrgId;
            }
            else
            {
                var whoAmI = (WhoAmIResponse)org.Execute(new WhoAmIRequest());
                orgId = whoAmI.OrganizationId;
            }

            var version = org.GetConnectedOrgVersion();
            var metadata = new CachedMetadata(org, persistentMetadataCache, orgId, version.ToString());

            return new DataSourceInfo
            {
                UniqueName = uniqueName,
                OrgId = orgId,
                Version = version,
                Metadata = metadata,
                TableSizeCache = new TableSizeCache(org, metadata, version),
                MessageCache = new MessageCache(org, metadata)
            };
        }

        public string UniqueName { get; set; }

        public Guid OrgId { get; set; }

        public string ServerName { get; set; }

        public string Username { get; set; }

        internal string GetEntityReferenceUrl(SqlEntityReference reference)
        {
            if (reference.IsNull)
            {
                return string.Empty;
            }
            var url = _url;
            url = string.Concat(url,
                url.EndsWith("/") ? "" : "/",
                "main.aspx?etn=",
                reference.LogicalName,
                "&pagetype=entityrecord&id=",
                reference.Id.ToString());
            return url;
        }
    }

    class Session
    {
        public string SessionId { get; set; }

        public DataSourceWithInfo DataSource { get; set; }

        public Sql4CdsConnection Connection { get; set; }
    }
}
