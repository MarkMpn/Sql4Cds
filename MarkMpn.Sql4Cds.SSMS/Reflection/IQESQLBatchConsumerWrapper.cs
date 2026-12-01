using System;
using System.Collections.Generic;
using System.Text;
using Microsoft.SqlServer.Management.QueryExecution;

namespace MarkMpn.Sql4Cds.SSMS.Reflection
{
    class IQESQLBatchConsumerWrapper : ReflectionObjectBase
    {
        public IQESQLBatchConsumerWrapper(object obj) : base(obj)
        {
        }

        public void OnCancelling(object sender, EventArgs args)
        {
            InvokeMethod(Target, "OnCancelling", sender, args);
        }

        public void OnNewResultSet(object sender, QESQLBatchNewResultSetEventArgsWrapper args)
        {
            InvokeMethod(Target, "OnNewResultSet", sender, args.Target);
        }

        public void OnMessage(object sender, QESQLBatchMessageEventArgsWrapper args)
        {
            InvokeMethod(Target, "OnMessage", sender, args.Target);
        }

        public void OnErrorMessage(object sender, QESQLBatchErrorMessageEventArgsWrapper args)
        {
            InvokeMethod(Target, "OnErrorMessage", sender, args.Target);
        }

        public void OnFinishedProcessingResultSet(object sender, EventArgs args)
        {
            InvokeMethod(Target, "OnFinishedProcessingResultSet", sender, args);
        }

        public void OnStatementCompleted(object sender, QESQLBatchStatementCompletedEventArgsWrapper args)
        {
            InvokeMethod(Target, "OnStatementCompleted", sender, args.Target);
        }
    }

    class QESQLBatchNewResultSetEventArgsWrapper : ReflectionObjectBase
    {
        public QESQLBatchNewResultSetEventArgsWrapper(QEResultSetWrapper resultSet) : base("Microsoft.SqlServer.Management.QueryExecution.QESQLBatchNewResultSetEventArgs, SqlEditors", resultSet.Target)
        {
        }
    }

    class QESQLBatchMessageEventArgsWrapper : ReflectionObjectBase
    {
        public QESQLBatchMessageEventArgsWrapper(string msg) : base("Microsoft.SqlServer.Management.QueryExecution.QESQLBatchMessageEventArgs, SqlEditors", msg)
        {
        }

        public QESQLBatchMessageEventArgsWrapper(string detailedMsg, string msg) : base("Microsoft.SqlServer.Management.QueryExecution.QESQLBatchMessageEventArgs, SqlEditors", msg)
        {
        }
    }

    class QESQLBatchErrorMessageEventArgsWrapper : ReflectionObjectBase
    {
        public QESQLBatchErrorMessageEventArgsWrapper(string detailedMessage, string description) : base("Microsoft.SqlServer.Management.QueryExecution.QESQLBatchErrorMessageEventArgs, SqlEditors", detailedMessage, description)
        {
        }

        public QESQLBatchErrorMessageEventArgsWrapper(string detailedMessage, string description, int line, ITextSpan textSpan) : base("Microsoft.SqlServer.Management.QueryExecution.QESQLBatchErrorMessageEventArgs, SqlEditors", detailedMessage, description, line, textSpan)
        {
        }
    }

    class QESQLBatchStatementCompletedEventArgsWrapper : ReflectionObjectBase
    {
        public QESQLBatchStatementCompletedEventArgsWrapper(int rowsAffected, bool isDebugging) : base("Microsoft.SqlServer.Management.QueryExecution.QESQLBatchStatementCompletedEventArgs, SqlEditors", rowsAffected, isDebugging)
        {
        }
    }
}
