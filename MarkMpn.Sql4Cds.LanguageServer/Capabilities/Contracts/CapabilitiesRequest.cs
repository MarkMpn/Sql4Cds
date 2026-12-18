using MarkMpn.Sql4Cds.LanguageServer.Configuration;
using Microsoft.VisualStudio.LanguageServer.Protocol;

namespace MarkMpn.Sql4Cds.LanguageServer.Capabilities.Contracts
{
    /// <summary>
    /// Defines a message that is sent from the client to request
    /// the version of the server.
    /// </summary>
    static class CapabilitiesRequest
    {
        public const string MessageName = "capabilities/list";

        public static readonly LspRequest<CapabilitiesParams, CapabilitiesResult> Type = new LspRequest<CapabilitiesParams, CapabilitiesResult>(MessageName);
    }
}
