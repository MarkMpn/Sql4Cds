using Microsoft.VisualStudio.LanguageServer.Protocol;

namespace MarkMpn.Sql4Cds.LanguageServer.Connection.Contracts
{
    /// <summary>
    /// Connection association request mapping entry 
    /// </summary>
    public class ConnectionAssociateRequest
    {
        public const string MessageName = "connection/associate";

        public static readonly LspRequest<ConnectParams, bool> Type = new LspRequest<ConnectParams, bool>(MessageName);
    }
}
