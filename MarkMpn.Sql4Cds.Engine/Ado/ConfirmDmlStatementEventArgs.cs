using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Data;
using System.Text;
using Microsoft.Xrm.Sdk.Metadata;

namespace MarkMpn.Sql4Cds.Engine
{
    /// <summary>
    /// Contains information about a DML statement (INSERT/UPDATE/DELETE) that is about to be executed
    /// </summary>
    public class ConfirmDmlStatementEventArgs : CancelEventArgs
    {
        /// <summary>
        /// Creates a new <see cref="ConfirmDmlStatementEventArgs"/>
        /// </summary>
        /// <param name="count">The number of records that will be affected</param>
        /// <param name="metadata">The metadata of the entity that will be affected</param>
        /// <param name="bypassBusinessLogic">Indicates if some business logic will be bypassed by the operation</param>
        /// <param name="bypassBusinessLogicDescription">A description of the business logic that will be bypassed, if <paramref name="bypassBusinessLogic"/> is true</param>
        /// <param name="targetDataSource">The data source in which the operation will take place</param>
        internal ConfirmDmlStatementEventArgs(int count, EntityMetadataInfo metadata, bool bypassBusinessLogic, string bypassBusinessLogicDescription, DataSource targetDataSource)
        {
            Count = count;
            Metadata = metadata;
            BypassBusinessLogic = bypassBusinessLogic;
            BypassBusinessLogicDescription = bypassBusinessLogicDescription;
            TargetDataSource = targetDataSource;
        }

        /// <summary>
        /// Creates a new <see cref="ConfirmDmlStatementEventArgs"/>
        /// </summary>
        /// <param name="count">The number of records that will be affected</param>
        /// <param name="dataTable">The details of the temporary table that will be affected</param>
        /// <param name="bypassBusinessLogic">Indicates if some business logic will be bypassed by the operation</param>
        /// <param name="bypassBusinessLogicDescription">A description of the business logic that will be bypassed, if <paramref name="bypassBusinessLogic"/> is true</param>
        internal ConfirmDmlStatementEventArgs(int count, DataTable dataTable, bool bypassBusinessLogic, string bypassBusinessLogicDescription)
        {
            Count = count;
            DataTable = dataTable;
            BypassBusinessLogic = bypassBusinessLogic;
            BypassBusinessLogicDescription = bypassBusinessLogicDescription;
        }

        /// <summary>
        /// Returns the number of records that will be affected by the operation
        /// </summary>
        public int Count { get; }

        /// <summary>
        /// Returns the metadata of the entity that will be affected
        /// </summary>
        public EntityMetadataInfo Metadata { get; }

        /// <summary>
        /// Returns the details of the temporary table that will be affected
        /// </summary>
        public DataTable DataTable { get; }

        /// <summary>
        /// Indicates if some business logic will be bypassed by the operation
        /// </summary>
        public bool BypassBusinessLogic { get; }

        /// <summary>
        /// A description of the business logic that will be bypassed, if <see cref="BypassBusinessLogic"/> is true.
        /// </summary>
        public string BypassBusinessLogicDescription { get; }

        /// <summary>
        /// The data source in which the operation will take place.
        /// </summary>
        public DataSource TargetDataSource { get; }
    }
}
