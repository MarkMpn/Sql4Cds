using Microsoft.VisualStudio.LanguageServer.Protocol;

namespace MarkMpn.Sql4Cds.LanguageServer.QueryExecution.Contracts
{
    static class ConfirmationResponseNotification
    {
        public const string MessageName = "sql4cds/confirm";

        public static readonly LspNotification<ConfirmationResponseParams> Type = new LspNotification<ConfirmationResponseParams>(MessageName);
    }
}
