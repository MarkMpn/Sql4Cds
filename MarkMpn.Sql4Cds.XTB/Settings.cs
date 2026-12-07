using System;
using MarkMpn.Sql4Cds.Engine;

namespace MarkMpn.Sql4Cds.XTB
{
    /// <summary>
    /// This class can help you to store settings for your plugin
    /// </summary>
    /// <remarks>
    /// This class must be XML serializable
    /// </remarks>
    public class Settings
    {
        public static Settings Instance { get; internal set; }

        public int SelectLimit { get; set; }

        public int InsertWarnThreshold { get; set; } = 1;

        public int UpdateWarnThreshold { get; set; }

        public bool BlockUpdateWithoutWhere { get; set; } = true;
        
        public int DeleteWarnThreshold { get; set; }

        public bool BlockDeleteWithoutWhere { get; set; } = true;

        public bool UseBulkDelete { get; set; }

        public int BatchSize { get; set; } = 100;

        public bool ShowLocalTimes { get; set; }

        public bool QuotedIdentifiers { get; set; } = true;

        public bool UseTSQLEndpoint { get; set; }

        public bool ShowIntellisenseTooltips { get; set; } = true;

        public int MaxDegreeOfPaallelism { get; set; }

        public bool IncludeFetchXml { get; set; }

        public bool AutoSizeColumns { get; set; } = true;

        public bool ShowMessageLineNumbers { get; set; }

        public int MaxRetrievesPerQuery { get; set; } = 100;

        public bool BypassCustomPlugins { get; set; }

        public bool RememberSession { get; set; } = true;

        public TabContent[] Session { get; set; }

        public bool LocalFormatDates { get; set; }

        public bool UseNativeSqlConversion { get; set; }

        public bool ShowFetchXMLInEstimatedExecutionPlans { get; set; } = true;

        public FetchXml2SqlOptions FetchXml2SqlOptions { get; set; } = new FetchXml2SqlOptions();

        public ColumnOrdering ColumnOrdering { get; set; } = ColumnOrdering.Alphabetical;

        public string DockLayout { get; set; }

        public string EditorFontName { get; set; } = "Courier New";

        public int EditorFontSize { get; set; } = 10;

        public bool AllowCopilotSelectQueries { get; set; }

        public bool RememberSessionConnections { get; set; } = true;

        public float? ResultGridFontSize { get; set; }

        public AIProvider? AIProvider { get; set; }

        public string AIEndpoint { get; set; }

        public string AIAPIKey { get; set; }

        public string AIModel { get; set; }

        public bool UseAIAutocomplete { get; set; } = true;

        public ResultType ResultsOutputType { get; set; } = ResultType.Grid;

        public bool EnableTelemetry { get; set; } = true;

        public bool IncludeDetailedErrorTelemetry { get; set; }
    }

    public class TabContent
    {
        public string Type { get; set; }

        public string Filename { get; set; }

        public string Query { get; set; }

        public Guid? Connection { get; set; }
    }

    public enum AIProvider
    {
        Sponsorship,
        Anthropic,
        OpenAI,
        AzureOpenAI,
    }
}