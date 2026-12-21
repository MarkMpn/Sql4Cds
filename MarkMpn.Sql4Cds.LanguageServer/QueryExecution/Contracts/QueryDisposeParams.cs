using System;

namespace MarkMpn.Sql4Cds.LanguageServer.QueryExecution.Contracts
{
    /// <summary>
    /// Parameters for the query dispose request
    /// </summary>
    public class QueryDisposeParams
    {
        public Uri OwnerUri { get; set; }
    }
}
