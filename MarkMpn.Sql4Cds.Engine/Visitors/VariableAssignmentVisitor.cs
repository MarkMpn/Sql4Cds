using Microsoft.SqlServer.TransactSql.ScriptDom;
using System;
using System.Collections.Generic;

namespace MarkMpn.Sql4Cds.Engine.Visitors
{
    /// <summary>
    /// Collect all the variables updated throughout a query
    /// </summary>
    class VariableAssignmentVisitor : TSqlFragmentVisitor
    {
        /// <summary>
        /// Returns the list of variables set throughout the query
        /// </summary>
        public HashSet<string> Variables { get; } = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        public override void ExplicitVisit(SetVariableStatement node)
        {
            base.ExplicitVisit(node);

            if (node.Variable != null)
                Variables.Add(node.Variable.Name);
        }

        public override void ExplicitVisit(SelectSetVariable node)
        {
            base.ExplicitVisit(node);

            if (node.Variable != null)
                Variables.Add(node.Variable.Name);
        }
    }
}
