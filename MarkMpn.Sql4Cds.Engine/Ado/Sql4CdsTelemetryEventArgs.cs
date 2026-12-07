using System;

namespace MarkMpn.Sql4Cds.Engine
{
    /// <summary>
    /// Describes a local engine diagnostic event. The engine does not export these events - register a handler for the
    /// <see cref="Sql4CdsConnection.Telemetry"/> event to receive them and export the details as required.
    /// </summary>
    public sealed class Sql4CdsTelemetryEventArgs : EventArgs
    {
        internal Sql4CdsTelemetryEventArgs(string name, string queryType)
        {
            Name = name;
            QueryType = queryType;
        }

        internal Sql4CdsTelemetryEventArgs(string exceptionType, int? errorNumber, Exception exception, string sql)
        {
            Name = "Error";
            ExceptionType = exceptionType;
            ErrorNumber = errorNumber;
            Exception = exception;
            Sql = sql;
        }

        /// <summary>
        /// The event name: Execute, Convert or Error.
        /// </summary>
        public string Name { get; }

        /// <summary>
        /// The execution plan node type for an execution or conversion event.
        /// </summary>
        public string QueryType { get; }

        /// <summary>
        /// The exception type name for an error event, without the message or stack trace.
        /// </summary>
        public string ExceptionType { get; }

        /// <summary>
        /// The first SQL error number, if available.
        /// </summary>
        public int? ErrorNumber { get; }

        /// <summary>
        /// Full exception details, only when <see cref="Sql4CdsConnection.IncludeDetailedErrorTelemetry"/> is enabled.
        /// </summary>
        public Exception Exception { get; }

        /// <summary>
        /// SQL text, only when <see cref="Sql4CdsConnection.IncludeDetailedErrorTelemetry"/> is enabled.
        /// </summary>
        public string Sql { get; }
    }
}
