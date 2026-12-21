using Microsoft.VisualStudio.LanguageServer.Protocol;

namespace MarkMpn.Sql4Cds.LanguageServer.ObjectExplorer.Contracts
{
    /// <summary>
    /// Session disconnected notification
    /// </summary>
    static class SessionDisconnectedNotification
    {
        public const string MessageName = "objectexplorer/sessiondisconnected";

        public static readonly LspNotification<SessionDisconnectedParams> Type = new LspNotification<SessionDisconnectedParams>(MessageName);
    }
}
