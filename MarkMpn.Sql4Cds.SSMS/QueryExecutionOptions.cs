using System;
using System.Threading.Tasks;
using MarkMpn.Sql4Cds.Engine;
using Microsoft.Xrm.Sdk.Metadata;
using MarkMpn.Sql4Cds.SSMS.Reflection;

namespace MarkMpn.Sql4Cds.SSMS
{
    class QueryExecutionOptions
    {
        private readonly SqlScriptEditorControlWrapper _sqlScriptEditorControl;
        private readonly OptionsPage _options;
        private readonly bool _useTds;
        private readonly Sql4CdsCommand _cmd;

        public QueryExecutionOptions(SqlScriptEditorControlWrapper sqlScriptEditorControl, OptionsPage options, bool useTds, Sql4CdsCommand cmd)
        {
            _sqlScriptEditorControl = sqlScriptEditorControl;
            _options = options;
            _useTds = useTds;
            _cmd = cmd;
        }

        class RevertSettings : IDisposable
        {
            private readonly QueryExecutionOptions _options;
            private readonly Sql4CdsConnection _con;

            public RevertSettings(QueryExecutionOptions options, Sql4CdsConnection con)
            {
                _options = options;
                _con = con;
            }

            public void Dispose()
            {
                _con.PreInsert -= _options.ConfirmInsert;
                _con.PreDelete -= _options.ConfirmDelete;
                _con.PreUpdate -= _options.ConfirmUpdate;
                _con.Progress -= _options.Progress;
            }
        }

        public IDisposable ApplySettings(Sql4CdsConnection con)
        {
            con.QuotedIdentifiers = _sqlScriptEditorControl.QuotedIdentifiers;
            con.BlockUpdateWithoutWhere = _options.BlockUpdateWithoutWhere;
            con.BlockDeleteWithoutWhere = _options.BlockDeleteWithoutWhere;
            con.UseBulkDelete = _options.UseBulkDelete;
            con.BatchSize = _options.BatchSize;
            con.UseTDSEndpoint = _useTds;
            con.MaxDegreeOfParallelism = _options.MaxDegreeOfParallelism;
            con.UseLocalTimeZone = false;
            con.BypassCustomPlugins = _options.BypassCustomPlugins;
            con.IncludeDetailedErrorTelemetry = _options.IncludeDetailedErrorTelemetry;

            con.PreInsert += ConfirmInsert;
            con.PreDelete += ConfirmDelete;
            con.PreUpdate += ConfirmUpdate;
            con.Progress += Progress;

            return new RevertSettings(this, con);
        }

        private void ConfirmInsert(object sender, ConfirmDmlStatementEventArgs e)
        {
            if (e.Metadata != null)
                ConfirmInsert(e.Count, e.Metadata);
        }

        private void ConfirmInsert(int count, EntityMetadataInfo meta)
        {
            if (count == 1)
                _sqlScriptEditorControl.Results.AddStringToMessages($"Inserting 1 {meta.DisplayName?.UserLocalizedLabel?.Label ?? meta.LogicalName}...\r\n");
            else
                _sqlScriptEditorControl.Results.AddStringToMessages($"Inserting {count:N0} {meta.DisplayCollectionName?.UserLocalizedLabel?.Label ?? meta.LogicalCollectionName ?? meta.LogicalName}...\r\n");
        }

        private void ConfirmDelete(object sender, ConfirmDmlStatementEventArgs e)
        {
            if (e.Metadata != null)
                ConfirmDelete(e.Count, e.Metadata);
        }

        private void ConfirmDelete(int count, EntityMetadataInfo meta)
        {
            if (count == 1)
                _sqlScriptEditorControl.Results.AddStringToMessages($"Deleting 1 {meta.DisplayName?.UserLocalizedLabel?.Label ?? meta.LogicalName}...\r\n");
            else
                _sqlScriptEditorControl.Results.AddStringToMessages($"Deleting {(count == Int32.MaxValue ? "an unknown number of" : count.ToString("N0"))} {meta.DisplayCollectionName?.UserLocalizedLabel?.Label ?? meta.LogicalCollectionName ?? meta.LogicalName}...\r\n");
        }

        private void ConfirmUpdate(object sender, ConfirmDmlStatementEventArgs e)
        {
            if (e.Metadata != null)
                ConfirmUpdate(e.Count, e.Metadata);
        }

        private void ConfirmUpdate(int count, EntityMetadataInfo meta)
        {
            if (count == 1)
                _sqlScriptEditorControl.Results.AddStringToMessages($"Updating 1 {meta.DisplayName?.UserLocalizedLabel?.Label ?? meta.LogicalName}...\r\n");
            else
                _sqlScriptEditorControl.Results.AddStringToMessages($"Updating {count:N0} {meta.DisplayCollectionName?.UserLocalizedLabel?.Label ?? meta.LogicalCollectionName ?? meta.LogicalName}...\r\n");
        }

        private void Progress(object sender, ProgressEventArgs e)
        {
            Progress(e.Progress, e.Message);
        }

        private void Progress(double? progress, string message)
        {
            if (progress != null)
                _sqlScriptEditorControl.Results.OnQueryProgressUpdateEstimate(progress.Value);
        }

        public Task Task { get; set; }

        public void Cancel()
        {
            IsCancelled = true;
            _sqlScriptEditorControl.Cancelling();
            _ = Task.ContinueWith(t => _sqlScriptEditorControl.DoCancelExec(), TaskScheduler.Default);
            _cmd.Cancel();
        }

        public bool IsCancelled { get; private set; }
    }
}