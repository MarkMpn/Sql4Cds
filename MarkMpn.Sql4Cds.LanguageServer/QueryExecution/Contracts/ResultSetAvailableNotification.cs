using Microsoft.VisualStudio.LanguageServer.Protocol;

namespace MarkMpn.Sql4Cds.LanguageServer.QueryExecution.Contracts
{
    static class ResultSetAvailableNotification
    {
        public const string MessageName = "query/resultSetAvailable";

        public static readonly LspNotification<ResultSetAvailableEventParams> Type = new LspNotification<ResultSetAvailableEventParams>(MessageName);
    }
}
