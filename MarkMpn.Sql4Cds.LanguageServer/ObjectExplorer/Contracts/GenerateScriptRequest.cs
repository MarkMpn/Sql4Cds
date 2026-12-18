using Microsoft.VisualStudio.LanguageServer.Protocol;

namespace MarkMpn.Sql4Cds.LanguageServer.ObjectExplorer.Contracts
{
    static class GenerateScriptRequest
    {
        public const string MessageName = "objectexplorer/generateScript";

        public static readonly LspRequest<GenerateScriptParams, string> Type =
            new LspRequest<GenerateScriptParams, string>(MessageName);
    }
}
