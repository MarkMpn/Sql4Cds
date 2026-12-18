using System;

namespace MarkMpn.Sql4Cds.LanguageServer.ObjectExplorer.Contracts
{
    public class GenerateScriptParams
    {
        public Uri SessionId { get; set; }

        public string NodePath { get; set; }

        public string Action { get; set; }
    }
}
