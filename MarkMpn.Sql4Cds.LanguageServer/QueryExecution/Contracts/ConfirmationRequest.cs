using Microsoft.VisualStudio.LanguageServer.Protocol;

namespace MarkMpn.Sql4Cds.LanguageServer.QueryExecution.Contracts
{
    static class ConfirmationRequest
    {
        public const string MessageName = "sql4cds/confirmation";
        public static readonly LspNotification<ConfirmationParams> Type = new LspNotification<ConfirmationParams>(MessageName);
    }
}
