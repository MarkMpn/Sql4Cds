using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Linq;
using System.Reflection;
using System.Text;
using System.Threading.Tasks;
using Microsoft.VisualStudio.Shell;

namespace MarkMpn.Sql4Cds.SSMS
{
    public class OptionsPage : DialogPage
    {
        [Category("Safety")]
        [DisplayName("Prevent DELETE without WHERE")]
        [Description("Prevents executing a DELETE command without a WHERE clause that would affect all records")]
        [DefaultValue(true)]
        public bool BlockDeleteWithoutWhere { get; set; } = true;

        [Category("Safety")]
        [DisplayName("Prevent UPDATE without WHERE")]
        [Description("Prevents executing an UPDATE command without a WHERE clause that would affect all records")]
        [DefaultValue(true)]
        public bool BlockUpdateWithoutWhere { get; set; } = true;

        [Category("Performance")]
        [DisplayName("Insert/Update/Delete records in batches of")]
        [Description("The number of requests to send in each batch to the Dataverse API")]
        [DefaultValue(100)]
        public int BatchSize { get; set; } = 100;

        [Category("Performance")]
        [DisplayName("Max. Degree of Parallelism")]
        [Description("The number of threads to use for simultaneous requests to the Dataverse API")]
        [DefaultValue(10)]
        public int MaxDegreeOfParallelism { get; set; } = 10;

        [Category("Behavior")]
        [DisplayName("Use bulk delete operations")]
        [Description("Submits eligible DELETE queries as asynchronous Dataverse bulk delete jobs. Queries finish when the job is submitted, not when the records have been deleted.")]
        [DefaultValue(false)]
        public bool UseBulkDelete { get; set; }

        [Category("Behavior")]
        [DisplayName("Bypass custom plugins")]
        [Description("Skips executing custom plugins in response to INSERT/UPDATE/DELETE operations")]
        [DefaultValue(false)]
        public bool BypassCustomPlugins { get; set; }

        [Category("Behavior")]
        [DisplayName("Use native FetchXML to SQL Conversion")]
        [Description("Converts FetchXML to SQL using the same conversion logic as the Dynamics server. Generates more complex queries.")]
        [DefaultValue(false)]
        public bool UseNativeSqlConversion { get; set; }

        [Category("Behavior")]
        [DisplayName("Show FetchXML in Estimated Execution Plans")]
        [Description("Shows FetchXML versions of the estimated execution plan instead of the TDS Endpoint version. Assists with converting queries to FetchXML but does not show the actual execution plan that will be used for most queries.")]
        [DefaultValue(true)]
        public bool ShowFetchXMLInEstimatedExecutionPlans { get; set; } = true;

        [Category("Version")]
        [DisplayName("Installed")]
        [Description("Installed version of SQL 4 CDS - SSMS Edition")]
        public string Version { get; } = Assembly.GetExecutingAssembly().GetName().Version.ToString(3);

        [Category("Version")]
        [DisplayName("Latest")]
        [Description("Latest version of SQL 4 CDS available for download")]
        public string Latest
        {
            get
            {
                if (VersionChecker.Result.IsCompleted && !VersionChecker.Result.IsFaulted)
                    return VersionChecker.Result.Result.ToString(3);

                if (VersionChecker.Result.IsFaulted)
                    return "Error loading latest version";

                return "Loading...";
            }
        }

        public bool ShouldSerializeLatest()
        {
            return VersionChecker.Result.IsCompleted && Latest != Version;
        }

        [Category("Telemetry")]
        [DisplayName("Send basic usage and error telemetry")]
        [Description("Sends basic usage and error telemetry to help improve SQL 4 CDS")]
        [DefaultValue(true)]
        public bool EnableTelemetry { get; set; } = true;

        [Category("Telemetry")]
        [DisplayName("Include full SQL query and error messages in error telemetry reports")]
        [Description("Includes full SQL query and error messages in telemetry reports when an error occurs")]
        [DefaultValue(false)]
        public bool IncludeDetailedErrorTelemetry { get; set; }
    }
}
