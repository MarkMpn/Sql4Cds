using MarkMpn.Sql4Cds.Engine.ExecutionPlan;
using Microsoft.Xrm.Sdk;
using Microsoft.Xrm.Sdk.Messages;
using Microsoft.Xrm.Sdk.Query;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.ServiceModel;
using System.Threading;
using System.Threading.Tasks;

#if NETCOREAPP
using Microsoft.PowerPlatform.Dataverse.Client;
#else
using Microsoft.Xrm.Tooling.Connector;
#endif

namespace MarkMpn.Sql4Cds.Engine
{
    /// <summary>
    /// Holds all the required information about the connection to an instance
    /// </summary>
    public class DataSource
    {
        private Collation _defaultCollation;
        private static readonly object TimeoutLock = new object();

        /// <summary>
        /// Creates a new <see cref="DataSource"/> using default values based on an existing connection.
        /// </summary>
        /// <param name="org">The <see cref="IOrganizationService"/> that provides the connection to the instance</param>
        public DataSource(IOrganizationService org) : this(org, null, null, null)
        {
            Metadata = new AttributeMetadataCache(org);
            TableSizeCache = new TableSizeCache(org, Metadata, Version);
            MessageCache = new MessageCache(org, Metadata);
        }

        /// <summary>
        /// Initializes a new <see cref="DataSource"/> for the connected organization using the specified
        /// service and caches.
        /// </summary>
        /// <param name="org">Organization service used to access Dataverse.</param>
        /// <param name="metadata">Cache for attribute metadata.</param>
        /// <param name="tableSize">Cache for table size information.</param>
        /// <param name="messages">Cache for Dataverse message metadata.</param>
        public DataSource(IOrganizationService org, IAttributeMetadataCache metadata, ITableSizeCache tableSize, IMessageCache messages)
            : this(null, org, metadata, tableSize, messages, null)
        {
        }

        /// <summary>
        /// Creates a new <see cref="DataSource"/> for the connected organization using the specified service, caches, name and version.
        /// </summary>
        public DataSource(string name, IOrganizationService org, IAttributeMetadataCache metadata, ITableSizeCache tableSize, IMessageCache messages, Version version)
        {
            if (name == null)
                name = GetName(org);

            if (version == null)
                version = org.GetConnectedOrgVersion();

            Name = name;
            Connection = org;
            Metadata = metadata;
            Name = name;
            TableSizeCache = tableSize;
            MessageCache = messages;
            Version = version;

            var joinOperators = new List<JoinOperator>
            {
                JoinOperator.Inner,
                JoinOperator.LeftOuter
            };

            if (Version >= new Version("9.1.0.17461"))
            {
                // First documented in SDK Version 9.0.2.25: Updated for 9.1.0.17461 CDS release
                joinOperators.Add(JoinOperator.In);
                joinOperators.Add(JoinOperator.Exists);
                joinOperators.Add(JoinOperator.Any);
                joinOperators.Add(JoinOperator.NotAny);
                joinOperators.Add(JoinOperator.All);
                joinOperators.Add(JoinOperator.NotAll);
            }

            JoinOperatorsAvailable = joinOperators;
            ColumnComparisonAvailable = Version >= new Version("9.1.0.19251");
            CrossTableColumnComparisonAvailable = Version >= new Version("9.2");
            OrderByEntityNameAvailable = Version >= new Version("9.1.0.25249");
        }

        private string GetName(IOrganizationService org)
        {
            string name = null;

#if NETCOREAPP
            if (org is ServiceClient svc)
            {
                name = svc.ConnectedOrgUniqueName;
            }
#else
            if (org is CrmServiceClient svc)
            {
                name = svc.ConnectedOrgUniqueName;
            }
#endif

            if (name == null && org is IServiceClient sc)
            {
                name = sc.Name;
            }

            if (name == null)
            {
                var response = (RetrieveMultipleResponse)Execute(org, new RetrieveMultipleRequest { Query = new QueryExpression("organization") { ColumnSet = new ColumnSet("name") } });
                var orgDetails = response.EntityCollection.Entities[0];
                name = orgDetails.GetAttributeValue<string>("name");
            }

            return name;
        }

        /// <summary>
        /// The identifier for this instance
        /// </summary>
        public string Name { get; }

        /// <summary>
        /// The server version of the instance
        /// </summary>
        public Version Version { get; }

        /// <summary>
        /// The connection to the instance to use to retrieve or modify data
        /// </summary>
        public IOrganizationService Connection { get; }

        /// <summary>
        /// A cache of the metadata of the instance
        /// </summary>
        public IAttributeMetadataCache Metadata { get; }

        /// <summary>
        /// A cache of the number of records in each table in the instance
        /// </summary>
        public ITableSizeCache TableSizeCache { get; }

        /// <summary>
        /// A cache of the messages that the instance supports
        /// </summary>
        public IMessageCache MessageCache { get; }

        /// <summary>
        /// The session token to use for Elastic table consistency
        /// </summary>
        public string SessionToken { get; set; }

        /// <summary>
        /// A function that returns an access token for authentication with the TDS endpoint.
        /// This is used as a fallback when the CurrentAccessToken property is not available
        /// (e.g., when using ExternalTokenManagement authentication type).
        /// </summary>
        public Func<string> AccessTokenProvider { get; }

        /// <summary>
        /// Indicates if the server supports column comparison conditions in FetchXML
        /// </summary>
        public virtual bool ColumnComparisonAvailable { get; }

        /// <summary>
        /// Indicates if the server supports column comparison conditions across tables in FetchXML
        /// </summary>
        public virtual bool CrossTableColumnComparisonAvailable { get; }

        /// <summary>
        /// Indicates if the server supports ordering by link-entities in FetchXML
        /// </summary>
        public virtual bool OrderByEntityNameAvailable { get; }

        /// <summary>
        /// Indicates if the server can reliably page results when using <see cref="FetchXml.FetchType.UseRawOrderBy"/>
        /// </summary>
        public virtual bool UseRawOrderByReliable { get; }

        /// <summary>
        /// Returns a list of join operators that are supported by the server
        /// </summary>
        public virtual List<JoinOperator> JoinOperatorsAvailable { get; }

        /// <summary>
        /// Returns the default collation used by this instance
        /// </summary>
        internal Collation DefaultCollation
        {
            get
            {
                if (_defaultCollation == null)
                    _defaultCollation = LoadDefaultCollation();

                return _defaultCollation;
            }
            set
            {
                _defaultCollation = value;
            }
        }

        /// <summary>
        /// Executes a request against the data source, with additional feedback when the response is delayed due to service protection limits
        /// </summary>
        /// <param name="request">The request to execute</param>
        /// <param name="options">The <see cref="IQueryExecutionOptions"/> which provides logging capabilities</param>
        /// <param name="logMessage">The templated log message to display when the request is being throttled</param>
        /// <returns>The response to the request</returns>
        internal OrganizationResponse ExecuteWithServiceProtectionLimitLogging(OrganizationRequest request, IQueryExecutionOptions options, string logMessage)
        {
            var oldRetryCount = 0;

#if NETCOREAPP
            var crmService = Connection as ServiceClient;
#else
            var crmService = Connection as CrmServiceClient;
#endif

            if (crmService != null)
            {
                oldRetryCount = crmService.MaxRetryCount;
                crmService.MaxRetryCount = 0;
            }

            try
            {
                for (var retry = 0; ; retry++)
                {
                    try
                    {
                        return Execute(request, options);
                    }
                    catch (FaultException<OrganizationServiceFault> ex)
                    {
                        if (!ex.IsThrottlingException(out var retryDelay))
                            throw;

                        options.Progress(0, logMessage + $" (paused until {DateTime.Now.Add(retryDelay).ToShortTimeString()} due to service protection limits)");
                        Task.Delay(retryDelay, options.CancellationToken).GetAwaiter().GetResult();
                    }
                }
            }
            finally
            {
                if (crmService != null)
                    crmService.MaxRetryCount = oldRetryCount;
            }
        }

        internal OrganizationResponse Execute(OrganizationRequest request, IQueryExecutionOptions options = null)
        {
            return Execute(Connection, request, options);
        }

        /// <summary>
        /// Executes a request against the data source
        /// </summary>
        /// <param name="org">The connection to use to execute the request</param>
        /// <param name="request">The request to execute</param>
        /// <returns>The response to the request</returns>
        /// <remarks>
        /// This method automatically preserves the session token for Elastic table consistency
        /// </remarks>
        internal OrganizationResponse Execute(IOrganizationService org, OrganizationRequest request, IQueryExecutionOptions options = null)
        {
            var cancellationToken = options?.CancellationToken ?? CancellationToken.None;
            cancellationToken.ThrowIfCancellationRequested();

            if (options != null)
                SetTimeout(org, options.CommandTimeout);

            if (!String.IsNullOrEmpty(SessionToken))
                request["SessionToken"] = SessionToken;

            OrganizationResponse resp;
            if (cancellationToken.CanBeCanceled)
            {
                var task = Task.Run(() => org.Execute(request), cancellationToken);
                try
                {
                    task.Wait(cancellationToken);
                }
                catch (AggregateException ex)
                {
                    throw ex.InnerException;
                }
                resp = task.Result;
            }
            else
            {
                resp = org.Execute(request);
            }

            if (resp.Results.TryGetValue("x-ms-session-token", out var newToken) && newToken != null)
                SessionToken = newToken.ToString();

            return resp;
        }

        private static void SetTimeout(IOrganizationService org, int commandTimeout)
        {
            var timeout = TimeSpan.FromSeconds(commandTimeout == 0 ? 60 * 60 * 24 : Math.Min(commandTimeout, 60 * 60 * 24));
#if NETCOREAPP
            if (org is ServiceClient serviceClient)
            {
                lock (TimeoutLock)
                {
                    if (ServiceClient.MaxConnectionTimeout < timeout)
                        ServiceClient.MaxConnectionTimeout = timeout;
                }

                org = typeof(ServiceClient).GetProperty("DataverseService", BindingFlags.Instance | BindingFlags.NonPublic)?.GetValue(serviceClient) as IOrganizationService;
            }
#else
            if (org is CrmServiceClient serviceClient)
            {
                lock (TimeoutLock)
                {
                    if (CrmServiceClient.MaxConnectionTimeout < timeout)
                        CrmServiceClient.MaxConnectionTimeout = timeout;
                }

                org = (IOrganizationService)serviceClient.OrganizationWebProxyClient ?? serviceClient.OrganizationServiceProxy;
            }
#endif
            lock (TimeoutLock)
            {
                if (org is Microsoft.Xrm.Sdk.Client.OrganizationServiceProxy proxy && proxy.Timeout < timeout)
                {
                    proxy.Timeout = timeout;
                }
                else if (org is ClientBase<IOrganizationService> webProxy)
                {
                    if (webProxy.InnerChannel.OperationTimeout < timeout)
                        webProxy.InnerChannel.OperationTimeout = timeout;

                    if (webProxy.Endpoint.Binding.SendTimeout < timeout)
                        webProxy.Endpoint.Binding.SendTimeout = timeout;

                    if (webProxy.Endpoint.Binding.ReceiveTimeout < timeout)
                        webProxy.Endpoint.Binding.ReceiveTimeout = timeout;
                }
            }
        }

        private Collation LoadDefaultCollation()
        {
            var qry = new QueryExpression("organization")
            {
                ColumnSet = new ColumnSet("localeid")
            };
            var org = ((RetrieveMultipleResponse)Execute(new RetrieveMultipleRequest { Query = qry })).EntityCollection.Entities.FirstOrDefault();

            if (org == null)
                return Collation.USEnglish;

            var lcid = org.GetAttributeValue<int>("localeid");

            return CollationFromLocaleId(lcid);
        }

        protected Collation CollationFromLocaleId(int lcid)
        {
            // Collation options are set based on the default language. Most are CI/AI but a few are not
            // https://learn.microsoft.com/en-us/power-platform/admin/language-collations#language-and-associated-collation-used-with-dataverse
            // On-prem databases may be configured with any default collation, but this is not exposed through any API.
            var ci = true;
            var ai = true;

            switch (lcid)
            {
                case 1035:
                case 1048:
                case 1050:
                case 1051:
                case 1053:
                case 1054:
                case 1057:
                case 1058:
                case 1061:
                case 1062:
                case 1063:
                case 1066:
                case 1069:
                case 1081:
                case 1086:
                case 1087:
                case 1110:
                case 2074:
                    ai = false;
                    break;
            }

            return new Collation(lcid, !ci, !ai);
        }

        public DataSource Clone()
        {
            return (DataSource)MemberwiseClone();
        }
    }
}
