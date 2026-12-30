using System;
using System.Collections.Generic;
using System.Text;
using MarkMpn.Sql4Cds.Engine.ExecutionPlan;

namespace MarkMpn.Sql4Cds.Engine
{
    static class ExecutionPlanNodeExtensions
    {
        public static IEnumerable<IExecutionPlanNode> GetDescendents(this IExecutionPlanNode node)
        {
            foreach (var source in node.GetSources())
            {
                if (source == null)
                    continue;

                yield return source;

                foreach (var descendent in source.GetDescendents())
                    yield return descendent;
            }
        }

        public static IEnumerable<IExecutionPlanNode> GetAncestors(this IExecutionPlanNode node)
        {
            var parent = node.Parent;
            while (parent != null)
            {
                yield return parent;
                parent = parent.Parent;
            }
        }
    }
}
