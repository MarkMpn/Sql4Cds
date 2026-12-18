using Microsoft.VisualStudio.LanguageServer.Protocol;

namespace MarkMpn.Sql4Cds.LanguageServer.QueryExecution.Contracts
{
    static class ResultSetUpdatedNotification
    {
        public const string MessageName = "query/resultSetUpdated";

        public static readonly LspNotification<ResultSetUpdatedEventParams> Type = new LspNotification<ResultSetUpdatedEventParams>(MessageName);
    }
}
