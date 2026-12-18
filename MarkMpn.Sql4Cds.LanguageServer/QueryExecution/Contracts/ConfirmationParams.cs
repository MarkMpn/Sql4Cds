using System;

namespace MarkMpn.Sql4Cds.LanguageServer.QueryExecution.Contracts
{
    public class ConfirmationParams
    {
        public Uri OwnerUri { get; set; }

        public string Msg { get; set; }
    }
}
