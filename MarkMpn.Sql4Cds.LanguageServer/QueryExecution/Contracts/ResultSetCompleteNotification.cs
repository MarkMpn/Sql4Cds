using Microsoft.VisualStudio.LanguageServer.Protocol;

namespace MarkMpn.Sql4Cds.LanguageServer.QueryExecution.Contracts
{
    static class ResultSetCompleteNotification
    {
        public const string MessageName = "query/resultSetComplete";

        public static readonly LspNotification<ResultSetCompleteEventParams> Type = new LspNotification<ResultSetCompleteEventParams>(MessageName);
    }
}
