using Microsoft.VisualStudio.LanguageServer.Protocol;

namespace MarkMpn.Sql4Cds.LanguageServer.ObjectExplorer.Contracts
{
    /// <summary>
    /// Session notification mapping entry 
    /// </summary>
    static class CreateSessionCompleteNotification
    {
        public const string MessageName = "objectexplorer/sessioncreated";

        public static readonly LspNotification<SessionCreatedParams> Type = new LspNotification<SessionCreatedParams>(MessageName);
    }
}
