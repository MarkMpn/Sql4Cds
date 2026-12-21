using System;

namespace MarkMpn.Sql4Cds.LanguageServer.QueryExecution.Contracts
{
    public class ConfirmationResponseParams
    {
        public Uri OwnerUri { get; set; }

        public ConfirmationResult Result { get; set; }
    }

    public enum ConfirmationResult
    {
        No,
        Yes,
        All
    }
}
