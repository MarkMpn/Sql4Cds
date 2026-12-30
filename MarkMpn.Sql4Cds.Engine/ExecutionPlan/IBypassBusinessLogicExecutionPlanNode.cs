using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using Microsoft.SqlServer.TransactSql.ScriptDom;
using Microsoft.Xrm.Sdk;

namespace MarkMpn.Sql4Cds.Engine.ExecutionPlan
{
    /// <summary>
    /// An execution plan node that can bypass business logic including plugins and flows
    /// </summary>
    interface IBypassBusinessLogicExecutionPlanNode : IExecutionPlanNodeInternal
    {
        /// <summary>
        /// Indicates if custom plugins should be skipped
        /// </summary>
        BypassBusinessLogicExecution BypassBusinessLogicExecution { get; set; }

        /// <summary>
        /// Gets or sets the identifiers of business logic execution steps to bypass.
        /// </summary>
        Guid[] BypassBusinessLogicExecutionStepIds { get; set; }

        /// <summary>
        /// Indicates if Power Automate flows should be skipped
        /// </summary>
        bool SuppressCallbackRegistrationExpanderJob { get; set; }
    }

    [Flags]
    public enum BypassBusinessLogicExecution
    {
        None = 0,
        CustomSync = 1,
        CustomAsync = 2
    }

    static class BypassBusinessLogicHelpers
    {
        public static void ApplyBypassHints(this IBypassBusinessLogicExecutionPlanNode node, NodeCompilationContext context, IList<OptimizerHint> queryHints)
        {
            node.BypassBusinessLogicExecution = GetBypassBusinessLogicExecution(context, queryHints);
            node.BypassBusinessLogicExecutionStepIds = GetBypassBusinessLogicExecutionStepIds(context, queryHints);
            node.SuppressCallbackRegistrationExpanderJob = GetSuppressCallbackRegistrationExpanderJob(context, queryHints);
        }

        public static void AddBypassParameters(this IBypassBusinessLogicExecutionPlanNode node, OrganizationRequest request)
        {
            if (node.BypassBusinessLogicExecution == BypassBusinessLogicExecution.CustomSync ||
                node.BypassBusinessLogicExecution == BypassBusinessLogicExecution.CustomAsync)
            {
                request.Parameters["BypassBusinessLogicExecution"] = node.BypassBusinessLogicExecution.ToString();
            }
            else if (node.BypassBusinessLogicExecution == (BypassBusinessLogicExecution.CustomSync | BypassBusinessLogicExecution.CustomAsync))
            {
                request.Parameters["BypassBusinessLogicExecution"] = "CustomSync,CustomAsync";
            }

            if (node.BypassBusinessLogicExecutionStepIds?.Length > 0)
            {
                request.Parameters["BypassBusinessLogicExecutionStepIds"] = String.Join(",", node.BypassBusinessLogicExecutionStepIds);
            }

            if (node.SuppressCallbackRegistrationExpanderJob)
            {
                request.Parameters["SuppressCallbackRegistrationExpanderJob"] = true;
            }
        }

        private static BypassBusinessLogicExecution GetBypassBusinessLogicExecution(NodeCompilationContext context, IList<OptimizerHint> queryHints)
        {
            if (queryHints == null)
                return context.Options.BypassCustomPlugins ? BypassBusinessLogicExecution.CustomSync : BypassBusinessLogicExecution.None;

            var hints = new[]
            {
                "BYPASS_CUSTOM_PLUGIN_EXECUTION",
                "BYPASS_BUSINESS_LOGIC_EXECUTION_CUSTOM_SYNC",
                "BYPASS_BUSINESS_LOGIC_EXECUTION_CUSTOM_ASYNC",
            };

            var bypassBusinessLogicExecution = queryHints
                .OfType<UseHintList>()
                .SelectMany(hint => hint.Hints)
                .Where(hint => hints.Contains(hint.Value, StringComparer.OrdinalIgnoreCase))
                .ToArray();

            if (bypassBusinessLogicExecution.Length == 0)
                return context.Options.BypassCustomPlugins ? BypassBusinessLogicExecution.CustomSync : BypassBusinessLogicExecution.None;

            var bypass = BypassBusinessLogicExecution.None;

            foreach (var hint in bypassBusinessLogicExecution)
            {
                switch (hint.Value.ToUpperInvariant())
                {
                    case "BYPASS_CUSTOM_PLUGIN_EXECUTION":
                        bypass |= BypassBusinessLogicExecution.CustomSync;
                        break;
                    case "BYPASS_BUSINESS_LOGIC_EXECUTION_CUSTOM_SYNC":
                        bypass |= BypassBusinessLogicExecution.CustomSync;
                        break;
                    case "BYPASS_BUSINESS_LOGIC_EXECUTION_CUSTOM_ASYNC":
                        bypass |= BypassBusinessLogicExecution.CustomAsync;
                        break;
                    default:
                        throw new NotSupportedQueryFragmentException(Sql4CdsError.InvalidHint(bypassBusinessLogicExecution[0]));
                }
            }

            return bypass;
        }

        private static Guid[] GetBypassBusinessLogicExecutionStepIds(NodeCompilationContext context, IList<OptimizerHint> queryHints)
        {
            if (queryHints == null)
                return Array.Empty<Guid>();

            const string hintPrefix = "BYPASS_BUSINESS_LOGIC_EXECUTION_STEP_ID_";

            var stepIds = queryHints
                .OfType<UseHintList>()
                .SelectMany(hint => hint.Hints)
                .Where(hint => hint.Value.StartsWith(hintPrefix, StringComparison.OrdinalIgnoreCase))
                .ToArray();

            var stepGuids = new List<Guid>();

            foreach (var hint in stepIds)
            {
                if (!Guid.TryParse(hint.Value.Substring(hintPrefix.Length), out var stepId))
                    throw new NotSupportedQueryFragmentException(Sql4CdsError.InvalidHint(hint)) { Suggestion = "BYPASS_BUSINESS_LOGIC_EXECUTION_STEP_ID requires a valid GUID value" };

                stepGuids.Add(stepId);
            }

            return stepGuids.ToArray();
        }

        private static bool GetSuppressCallbackRegistrationExpanderJob(NodeCompilationContext context, IList<OptimizerHint> queryHints)
        {
            if (queryHints == null)
                return false;

            var suppress = queryHints
                .OfType<UseHintList>()
                .Where(hint => hint.Hints.Any(s => s.Value.Equals("SUPPRESS_CALLBACK_REGISTRATION_EXPANDER_JOB", StringComparison.OrdinalIgnoreCase)))
                .Any();

            return suppress;
        }
    }
}
