using Microsoft.VisualStudio.LanguageServer.Protocol;

namespace MarkMpn.Sql4Cds.LanguageServer.QueryExecution.Contracts
{
    static class QueryCompleteNotification
    {
        public const string MessageName = "query/complete";

        public static readonly LspNotification<QueryCompleteParams> Type = new LspNotification<QueryCompleteParams>(MessageName);
    }
}
