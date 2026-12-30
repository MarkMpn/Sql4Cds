using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Data.SqlTypes;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using Microsoft.SqlServer.TransactSql.ScriptDom;
using Microsoft.Xrm.Sdk;

namespace MarkMpn.Sql4Cds.Engine.ExecutionPlan
{
    /// <summary>
    /// Implements a nested loop join
    /// </summary>
    class NestedLoopNode : BaseJoinNode, IExecutionPlanNodeWarning
    {
        /// <summary>
        /// The condition that must be true for two records to join
        /// </summary>
        [Category("Join")]
        [Description("The condition that must be true for two records to join")]
        [DisplayName("Join Condition")]
        public BooleanExpression JoinCondition { get; set; }

        /// <summary>
        /// Values from the outer query that should be passed as references to the inner query
        /// </summary>
        [Category("Join")]
        [Description("Values from the outer query that should be passed as references to the inner query")]
        [DisplayName("Outer References")]
        public Dictionary<string,string> OuterReferences { get; set; }

        [Browsable(false)]
        public string Warning => JoinCondition == null && (OuterReferences == null || OuterReferences.Count == 0) ? "No Join Predicate or Outer References" : null;

        protected override IEnumerable<Entity> ExecuteInternal(NodeExecutionContext context)
        {
            INodeSchema leftSchema = null;
            IDictionary<string, DataTypeReference> innerParameterTypes = null;
            NodeCompilationContext rightCompilationContext = null;
            INodeSchema rightSchema = null;
            INodeSchema mergedSchema = null;
            Func<ExpressionExecutionContext, bool> joinCondition = null;
            ExpressionExecutionContext joinConditionContext = null;

            foreach (var left in LeftSource.Execute(context))
            {
                if (leftSchema == null)
                {
                    // Do setup work after getting the first result from the left source:
                    // 1. Avoid the overhead if the left source is empty
                    // 2. Schema returned from FetchXmlScan changes on first execution
                    leftSchema = LeftSource.GetSchema(context);
                    innerParameterTypes = GetInnerParameterTypes(leftSchema);
                    rightCompilationContext = context.CreateChildContext(innerParameterTypes);
                }

                var innerParameters = new Dictionary<string, INullable>(StringComparer.OrdinalIgnoreCase);

                if (OuterReferences != null)
                {
                    foreach (var kvp in OuterReferences)
                    {
                        left.Attributes.TryGetValue(kvp.Key, out var outerValue);
                        innerParameters[kvp.Value] = (INullable)outerValue;
                    }
                }

                var hasRight = false;

                foreach (var right in RightSource.Execute(context.CreateChildContext(innerParameterTypes, innerParameters)))
                {
                    if (rightSchema == null)
                    {
                        rightSchema = RightSource.GetSchema(rightCompilationContext);
                        mergedSchema = GetSchema(context, true);
                        joinCondition = JoinCondition?.Compile(new ExpressionCompilationContext(context, mergedSchema, null));
                        joinConditionContext = joinCondition == null ? null : new ExpressionExecutionContext(context);
                    }

                    var finalMerged = Merge(left, leftSchema, right, rightSchema, false);

                    if (joinCondition == null)
                    {
                        yield return finalMerged;
                    }
                    else
                    {
                        joinConditionContext.Entity = OutputLeftSchema && OutputRightSchema ? finalMerged : Merge(left, leftSchema, right, rightSchema, true);

                        if (joinCondition(joinConditionContext))
                            yield return finalMerged;
                        else
                            continue;
                    }

                    hasRight = true;

                    if (SemiJoin)
                        break;
                }

                if (!hasRight && JoinType == QualifiedJoinType.LeftOuter)
                {
                    if (rightSchema == null)
                    {
                        rightSchema = RightSource.GetSchema(rightCompilationContext);
                        mergedSchema = GetSchema(context, true);
                        joinCondition = JoinCondition?.Compile(new ExpressionCompilationContext(context, mergedSchema, null));
                        joinConditionContext = joinCondition == null ? null : new ExpressionExecutionContext(context);
                    }

                    yield return Merge(left, leftSchema, null, rightSchema, false);
                }
            }
        }

        private IDictionary<string, DataTypeReference> GetInnerParameterTypes(INodeSchema leftSchema)
        {
            var innerParameterTypes = new Dictionary<string, DataTypeReference>(StringComparer.OrdinalIgnoreCase);

            if (OuterReferences != null)
            {
                foreach (var kvp in OuterReferences)
                    innerParameterTypes[kvp.Value] = leftSchema.Schema[kvp.Key].Type;
            }

            return innerParameterTypes;
        }

        public override IDataExecutionPlanNodeInternal FoldQuery(NodeCompilationContext context, IList<OptimizerHint> hints)
        {
            if (JoinType == QualifiedJoinType.RightOuter)
            {
                // Right outer join isn't supported but left outer join is, so swap the sides and change the join type
                var right = RightSource;
                RightSource = LeftSource;
                LeftSource = right;
                JoinType = QualifiedJoinType.LeftOuter;
            }

            if (JoinType == QualifiedJoinType.FullOuter)
            {
                if (JoinHint == JoinHint.Loop)
                {
                    // TODO: We can work around this by doing a concatenate of this join as a left outer join
                    // followed by a left anti semijoin of the sources in the opposite order.
                    throw new NotSupportedQueryFragmentException(Sql4CdsError.HintsPreventQueryPlan(null));
                }

                // Full outer join isn't supported, so use a merge join instead. It will use its many-to-many version with
                // an internal work table so we can also remove any table spool applied to the right side
                if (RightSource is TableSpoolNode innerSpool)
                    RightSource = innerSpool.Source;

                return new MergeJoinNode
                {
                    LeftSource = LeftSource,
                    RightSource = RightSource,
                    JoinType = JoinType,
                    AdditionalJoinCriteria = JoinCondition,
                    SemiJoin = SemiJoin
                }.FoldQuery(context, hints);
            }

            var leftSchema = LeftSource.GetSchema(context);
            LeftSource = LeftSource.FoldQuery(context, hints);
            LeftSource.Parent = this;

            var innerParameterTypes = GetInnerParameterTypes(leftSchema);
            var innerContext = context.CreateChildContext(innerParameterTypes);
            var rightSchema = RightSource.GetSchema(innerContext);
            RightSource = RightSource.FoldQuery(innerContext, hints);
            RightSource.Parent = this;

            if (JoinCondition != null)
            {
                var joinColumns = JoinCondition.GetColumns().ToList();
                var hasLeftColumn = joinColumns.Any(c => leftSchema.ContainsColumn(c, out _));
                var hasRightColumn = joinColumns.Any(c => rightSchema.ContainsColumn(c, out _));
                var foldedFilter = false;

                if (!hasLeftColumn && JoinType == QualifiedJoinType.Inner)
                {
                    // Join condition doesn't reference columns from the left source, so we can remove it from the join
                    // and apply it as a filter to the right source. Inner source will often have a table spool - add the filter
                    // to the source of that spool to allow for better folding
                    if (RightSource is TableSpoolNode innerSpool)
                        innerSpool.Source = new FilterNode { Source = innerSpool.Source, Filter = JoinCondition };
                    else
                        RightSource = new FilterNode { Source = RightSource, Filter = JoinCondition };

                    RightSource = RightSource.FoldQuery(innerContext, hints);
                    RightSource.Parent = this;
                    foldedFilter = true;
                }

                if (!hasRightColumn && (JoinType == QualifiedJoinType.Inner || JoinType == QualifiedJoinType.LeftOuter))
                {
                    // Join condition doesn't reference columns from the right source, so we can remove it from the join
                    // and apply it as a filter to the left source
                    LeftSource = new FilterNode { Source = LeftSource, Filter = JoinCondition }.FoldQuery(context, hints);
                    LeftSource.Parent = this;
                    foldedFilter = true;
                }

                if (foldedFilter)
                    JoinCondition = null;
            }

            FoldDefinedValues(rightSchema);

            if (LeftSource is ConstantScanNode constant &&
                constant.Schema.Count == 0 &&
                constant.Values.Count == 1 &&
                JoinType == QualifiedJoinType.LeftOuter &&
                SemiJoin &&
                JoinCondition == null &&
                RightSource.EstimateRowsOut(context) is RowCountEstimateDefiniteRange range &&
                range.Minimum == 1 &&
                range.Maximum == 1)
            {
                // Subquery that will always produce one value - no need for the join at all, replace with a Compute Scalar
                // to produce the same effect as the Defined Values
                if (RightSource is TableSpoolNode subquerySpool)
                    RightSource = subquerySpool.Source;

                var compute = new ComputeScalarNode
                {
                    Source = RightSource
                };

                foreach (var value in DefinedValues)
                    compute.Columns[value.Key] = value.Value.ToColumnReference();

                RightSource.Parent = compute;

                return compute;
            }

            FoldSpooledJoinToBatchedProbe(context, leftSchema, rightSchema, hints);
            FoldSpooledJoinToProbe(context, leftSchema, rightSchema, hints);

            if (RightSource is TableSpoolNode spool && spool.Producer == null && LeftSource.EstimateRowsOut(context).Value <= 1)
            {
                RightSource = spool.Source;
                RightSource.Parent = this;
            }
            else if (JoinType == QualifiedJoinType.LeftOuter &&
                SemiJoin &&
                DefinedValues.Count == 1 &&
                RightSource is AssertNode assert &&
                assert.Source is StreamAggregateNode aggregate &&
                aggregate.Aggregates.Count == 2 &&
                aggregate.Aggregates[DefinedValues.Single().Value].AggregateType == AggregateType.First &&
                aggregate.Source is TopNode top &&
                top.Source is IndexSpoolNode indexSpool &&
                indexSpool.Source is FetchXmlScan fetch &&
                LeftSource.EstimateRowsOut(context).Value < 100 &&
                fetch.EstimateRowsOut(innerContext).Value > 5000)
            {
                // Scalar subquery was folded to use an index spool due to an expected large number of outer records,
                // but the estimate has now changed (e.g. due to a TopNode being folded). Remove the index spool and replace
                // with filter
                var filter = new FilterNode
                {
                    Source = fetch,
                    Filter = new BooleanComparisonExpression
                    {
                        FirstExpression = indexSpool.KeyColumn.ToColumnReference(),
                        ComparisonType = BooleanComparisonType.Equals,
                        SecondExpression = new VariableReference { Name = indexSpool.SeekValue }
                    },
                    Parent = aggregate
                };
                top.Source = filter;
                aggregate.Source = top.FoldQuery(innerContext, hints);
            }
            else if (RightSource is AliasNode applyAlias &&
                applyAlias.Source is IndexSpoolNode applyIndexSpool &&
                LeftSource.EstimateRowsOut(context).Value < 100)
            {
                // CROSS or OUTER APPLY was folded to use an index spool, but the outer query is now estimated to produce
                // a small number of records. Remove the index spool and replace with filter if that filter can be folded
                // to the datasource
                var filter = new FilterNode
                {
                    Source = applyIndexSpool.Source,
                    Filter = new BooleanComparisonExpression
                    {
                        FirstExpression = applyIndexSpool.KeyColumn.ToColumnReference(),
                        ComparisonType = BooleanComparisonType.Equals,
                        SecondExpression = new VariableReference { Name = applyIndexSpool.SeekValue }
                    },
                    Parent = applyAlias
                };

                if (filter.FoldQuery(innerContext, hints) != filter)
                {
                    applyAlias.Source = filter;
                    RightSource = applyAlias.FoldQuery(innerContext, hints);
                }
            }

            return this;
        }

        private void FoldSpooledJoinToBatchedProbe(NodeCompilationContext context, INodeSchema leftSchema, INodeSchema rightSchema, IList<OptimizerHint> hints)
        {
            if ((JoinType == QualifiedJoinType.Inner || JoinType == QualifiedJoinType.LeftOuter) &&
                RightSource is TableSpoolNode rightSpool &&
                ExtractComparisionCondition(JoinCondition, leftSchema, rightSchema, out var leftAttr, out var rightAttr, out var remainingCondition))
            {
                // If we've got a simple equality condition, we can create batches of the values from the left source using
                // a window function and then use those batches to filter the right source. This is more efficient than a
                // naive nested loop probing on each individual value as it reduces the round trips to the server, and more
                // efficient than a hash or merge join that has to retrieve a lot of values that might not match. This requires
                // an internal SqlArray type to hold the batched values which is calculated by a custom BUILD_ARRAY window
                // aggregate function. This is aggregated in batches of 100 rows via the standard ROW_NUMBER window function.
                // The nested loop passes this down to a table spool node to ensure the results are cached across all 100 rows,
                // and the final equality condition is applied in the join condition as normal.
                var rightSource = rightSpool.Source;

                var innerParameterTypes = GetInnerParameterTypes(leftSchema);
                var innerContext = context.CreateChildContext(innerParameterTypes);

                // We've got a spool on the right hand side, which we'll fill in pages. Estimate 1000 rows per page. Assume each
                // row on the left hand side has a unique value for the probe column. As we'll be getting those values in batches
                // of 100 we can work out how many probe requests we'd need to make to get the matching values, and therefore whether
                // this optimization actually reduces the number of API requests.
                var leftCount = LeftSource.EstimateRowsOut(context).Value;
                var probeCount = leftCount / 100;
                var spoolPages = RightSource.EstimateRowsOut(innerContext).Value / 1000;
                if (leftCount <= 1 || probeCount >= spoolPages)
                    return;

                var leftSource = LeftSource;
                var segmentCol = context.GetExpressionName();
                var rowNumberCol = context.GetExpressionName();
                var batchNumberCol = context.GetExpressionName();
                var batchSegmentCol = context.GetExpressionName();
                var batchValuesCol = context.GetExpressionName();
                var batchValuesExpr = "@" + context.GetExpressionName();
                var individualValueExpr = "@" + context.GetExpressionName();
                leftSource = new SegmentNode
                {
                    Source = leftSource,
                    SegmentColumn = segmentCol,
                    GroupBy = new List<string>(),
                };
                leftSource = new SequenceProjectNode
                {
                    Source = leftSource,
                    SegmentColumn = segmentCol,
                    DefinedValues =
                    {
                        [rowNumberCol] = new Aggregate
                        {
                            AggregateType = AggregateType.RowNumber,
                            ReturnType = DataTypeHelpers.BigInt
                        }
                    },
                };
                leftSource = new ComputeScalarNode
                {
                    Source = leftSource,
                    Columns =
                    {
                        [batchNumberCol] = new BinaryExpression
                        {
                            FirstExpression = rowNumberCol.ToColumnReference(),
                            BinaryExpressionType = BinaryExpressionType.Divide,
                            SecondExpression = new IntegerLiteral { Value = "100" }
                        }
                    },
                };
                leftSource = new SegmentNode
                {
                    Source = leftSource,
                    SegmentColumn = batchSegmentCol,
                    GroupBy = new List<string> { batchNumberCol },
                };
                var spoolProducer = new TableSpoolNode(leftSource, context)
                {
                    SpoolType = SpoolType.Lazy,
                    SegmentColumn = batchSegmentCol,
                };
                leftSource = spoolProducer;

                var spoolConsumerAggregate = new TableSpoolNode(spoolProducer)
                {
                    SpoolType = spoolProducer.SpoolType,
                };
                var aggregate = new StreamAggregateNode
                {
                    Source = spoolConsumerAggregate,
                    Aggregates =
                    {
                        [batchValuesCol] = new Aggregate
                        {
                            AggregateType = AggregateType.BuildArray,
                            Distinct = true,
                            SqlExpression = leftAttr.ToColumnReference(),
                        }
                    }
                };
                var spoolConsumer = new TableSpoolNode(spoolProducer)
                {
                    SpoolType = spoolProducer.SpoolType,
                };
                var loop1 = new NestedLoopNode
                {
                    LeftSource = aggregate,
                    RightSource = spoolConsumer
                };
                var loop2 = new NestedLoopNode
                {
                    LeftSource = spoolProducer,
                    RightSource = loop1
                };

                if (OuterReferences == null)
                    OuterReferences = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);

                OuterReferences[batchValuesCol] = batchValuesExpr;
                OuterReferences[leftAttr] = individualValueExpr;

                innerParameterTypes[batchValuesExpr] = DataTypeHelpers.Array(leftSchema.Schema[leftAttr].Type);
                innerParameterTypes[individualValueExpr] = leftSchema.Schema[leftAttr].Type;
                innerContext = context.CreateChildContext(innerParameterTypes);

                rightSource = new FilterNode
                {
                    Filter = new InPredicate
                    {
                        Expression = rightAttr.ToColumnReference(),
                        Values =
                        {
                            new VariableReference { Name = batchValuesExpr }
                        }
                    },
                    Source = rightSource,
                    Parent = this
                };
                var foldedRightSource = rightSource.FoldQuery(innerContext, hints);

                if (foldedRightSource != rightSource || (foldedRightSource is FilterNode filter && filter.HasFoldedToVirtualDataSource))
                {
                    LeftSource = loop2;
                    JoinCondition = remainingCondition;
                    RightSource = new IndexSpoolNode
                    {
                        Source = foldedRightSource,
                        KeyColumn = rightAttr,
                        SeekValue = individualValueExpr,
                        Parent = this
                    }.FoldQuery(innerContext, hints);

                    foldedRightSource.Parent = RightSource;
                }
                else
                {
                    // Couldn't fold the filter into the right source, so remove the outer reference and leave the join condition as-is
                    OuterReferences.Remove(batchValuesCol);
                    OuterReferences.Remove(leftAttr);

                    if (OuterReferences.Count == 0)
                        OuterReferences = null;
                }
            }
        }

        private void FoldSpooledJoinToProbe(NodeCompilationContext context, INodeSchema leftSchema, INodeSchema rightSchema, IList<OptimizerHint> hints)
        {
            if ((JoinType == QualifiedJoinType.Inner || JoinType == QualifiedJoinType.LeftOuter) &&
                RightSource is TableSpoolNode rightSpool &&
                ExtractComparisionCondition(JoinCondition, leftSchema, rightSchema, out var leftAttr, out var rightAttr, out var remainingCondition))
            {
                // If we've got a condition which compares values from the left and right sources, extract the required
                // values from the left side and push them down as parameters to the right side to allow it to do more efficient filtering.
                var rightSource = RightSource;

                var innerParameterTypes = GetInnerParameterTypes(leftSchema);
                var innerContext = context.CreateChildContext(innerParameterTypes);

                // We'll normally have a table spool node on our right side already. If we know we will only have a small
                // number of rows on the left side, we can remove that spool and just use the source directly. This allows
                // us to only retrieve the exact records we need, which might be significantly smaller than the full table
                // that we would otherwise retrieve and spool. Assume a page size of 1000 rows - if we can fill the table spool
                // in fewer API requests than we would need to do individual probes from the left side, we should keep the spool.
                var probeCount = LeftSource.EstimateRowsOut(context).Value;
                var spoolPages = RightSource.EstimateRowsOut(innerContext).Value / 1000;
                if (probeCount <= 1 || probeCount < spoolPages)
                    rightSource = rightSpool.Source;

                if (OuterReferences == null)
                    OuterReferences = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);

                var expr = "@" + context.GetExpressionName();
                OuterReferences[leftAttr] = expr;

                innerParameterTypes[expr] = leftSchema.Schema[leftAttr].Type;
                innerContext = context.CreateChildContext(innerParameterTypes);

                rightSource = new FilterNode
                {
                    Filter = new BooleanComparisonExpression
                    {
                        FirstExpression = rightAttr.ToColumnReference(),
                        ComparisonType = BooleanComparisonType.Equals,
                        SecondExpression = new VariableReference { Name = expr }
                    },
                    Source = rightSource,
                    Parent = this
                };
                var foldedRightSource = rightSource.FoldQuery(innerContext, hints);

                if (foldedRightSource != rightSource || (foldedRightSource is FilterNode filter && filter.HasFoldedToVirtualDataSource))
                {
                    JoinCondition = remainingCondition;
                    RightSource = foldedRightSource;
                    RightSource.Parent = this;
                }
                else
                {
                    // Couldn't fold the filter into the right source, so remove the outer reference and leave the join condition as-is
                    OuterReferences.Remove(leftAttr);

                    if (OuterReferences.Count == 0)
                        OuterReferences = null;
                }
            }
        }

        private static bool ExtractComparisionCondition(BooleanExpression joinCondition, INodeSchema leftSchema, INodeSchema rightSchema, out string leftAttribute, out string rightAttribute, out BooleanExpression remainingCondition)
        {
            leftAttribute = null;
            rightAttribute = null;
            remainingCondition = null;

            if (joinCondition is BooleanComparisonExpression cmp &&
                cmp.ComparisonType == BooleanComparisonType.Equals &&
                cmp.FirstExpression is ColumnReferenceExpression col1 &&
                cmp.SecondExpression is ColumnReferenceExpression col2)
            {
                // Check col1 is from the left input and col2 is from the right, or vice versa
                if (leftSchema.ContainsColumn(col1.GetColumnName(), out leftAttribute) &&
                    rightSchema.ContainsColumn(col2.GetColumnName(), out rightAttribute))
                {
                    return true;
                }
                else if (leftSchema.ContainsColumn(col2.GetColumnName(), out leftAttribute) &&
                    rightSchema.ContainsColumn(col1.GetColumnName(), out rightAttribute))
                {
                    return true;
                }
            }
            else if (joinCondition is BooleanBinaryExpression bin &&
                bin.BinaryExpressionType == BooleanBinaryExpressionType.And)
            {
                if (ExtractComparisionCondition(bin.FirstExpression, leftSchema, rightSchema, out leftAttribute, out rightAttribute, out remainingCondition))
                {
                    if (remainingCondition == null)
                    {
                        remainingCondition = bin.SecondExpression;
                    }
                    else
                    {
                        remainingCondition = new BooleanBinaryExpression
                        {
                            BinaryExpressionType = BooleanBinaryExpressionType.And,
                            FirstExpression = remainingCondition,
                            SecondExpression = bin.SecondExpression
                        };
                    }

                    return true;
                }
                else if (ExtractComparisionCondition(bin.SecondExpression, leftSchema, rightSchema, out leftAttribute, out rightAttribute, out remainingCondition))
                {
                    if (remainingCondition == null)
                    {
                        remainingCondition = bin.FirstExpression;

                    }
                    else
                    {
                        remainingCondition = new BooleanBinaryExpression
                        {
                            BinaryExpressionType = BooleanBinaryExpressionType.And,
                            FirstExpression = remainingCondition,
                            SecondExpression = bin.FirstExpression
                        };
                    }
                    
                    return true;
                }
            }
            else if (joinCondition is BooleanParenthesisExpression paren)
            {
                if (ExtractComparisionCondition(paren.Expression, leftSchema, rightSchema, out leftAttribute, out rightAttribute, out remainingCondition))
                {
                    return true;
                }
            }

            return false;
        }

        public override void AddRequiredColumns(NodeCompilationContext context, IList<string> requiredColumns)
        {
            var criteriaCols = JoinCondition?.GetColumns() ?? Enumerable.Empty<string>();

            var leftSchema = LeftSource.GetSchema(context);
            var leftColumns = requiredColumns.Where(col => OutputLeftSchema)
                .Concat(criteriaCols)
                .Where(col => leftSchema.ContainsColumn(col, out _))
                .Concat((IEnumerable<string>) OuterReferences?.Keys ?? Enumerable.Empty<string>())
                .Distinct(StringComparer.OrdinalIgnoreCase)
                .ToList();
            var innerParameterTypes = GetInnerParameterTypes(leftSchema);
            var innerContext = context.CreateChildContext(innerParameterTypes);
            var rightSchema = RightSource.GetSchema(innerContext);
            var rightColumns = requiredColumns.Where(col => OutputRightSchema)
                .Concat(criteriaCols)
                .Where(col => rightSchema.ContainsColumn(col, out _))
                .Concat(DefinedValues.Values)
                .Distinct(StringComparer.OrdinalIgnoreCase)
                .ToList();

            LeftSource.AddRequiredColumns(context, leftColumns);
            RightSource.AddRequiredColumns(innerContext, rightColumns);
        }

        protected override INodeSchema GetRightSchema(NodeCompilationContext context)
        {
            var leftSchema = LeftSource.GetSchema(context);
            var innerParameterTypes = GetInnerParameterTypes(leftSchema);
            var innerContext = context.CreateChildContext(innerParameterTypes);
            return RightSource.GetSchema(innerContext);
        }

        protected override RowCountEstimate EstimateRowsOutInternal(NodeCompilationContext context)
        {
            var leftEstimate = LeftSource.EstimateRowsOut(context);
            ParseEstimate(leftEstimate, out var leftMin, out var leftMax, out var leftIsRange);
            var leftSchema = LeftSource.GetSchema(context);
            var innerParameterTypes = GetInnerParameterTypes(leftSchema);
            var innerContext = context.CreateChildContext(innerParameterTypes);

            var rightEstimate = RightSource.EstimateRowsOut(innerContext);
            ParseEstimate(rightEstimate, out var rightMin, out var rightMax, out var rightIsRange);

            if (JoinType == QualifiedJoinType.LeftOuter && SemiJoin)
                return leftEstimate;

            if (JoinType == QualifiedJoinType.RightOuter && SemiJoin)
                return rightEstimate;

            int min;
            int max;

            if (OuterReferences != null && OuterReferences.Count > 0 ||
                JoinCondition == null)
            {
                min = leftMin * rightMin;
                max = leftMax * rightMax;
            }
            else if (JoinType == QualifiedJoinType.Inner)
            {
                min = Math.Min(leftMin, rightMin);
                max = Math.Max(leftMax, rightMax);
            }
            else
            {
                min = Math.Max(leftMin, rightMin);
                max = Math.Max(leftMax, rightMax);
            }

            if (JoinCondition != null)
                min = 0;

            RowCountEstimate estimate;

            if (leftIsRange && rightIsRange)
                estimate = new RowCountEstimateDefiniteRange(min, max);
            else
                estimate = new RowCountEstimate(max);

            return estimate;
        }

        protected override IEnumerable<string> GetVariablesInternal()
        {
            return JoinCondition?.GetVariables() ?? Array.Empty<string>();
        }

        protected override IReadOnlyList<string> GetSortOrder(INodeSchema outerSchema, INodeSchema innerSchema)
        {
            if (outerSchema.SortOrder.Count == 1 && outerSchema.SortOrder[0] == outerSchema.PrimaryKey)
                return outerSchema.SortOrder.Concat(innerSchema.SortOrder).ToList();
            else
                return outerSchema.SortOrder;
        }

        public override object Clone()
        {
            var clone = new NestedLoopNode
            {
                JoinCondition = JoinCondition,
                JoinType = JoinType,
                LeftSource = (IDataExecutionPlanNodeInternal)LeftSource.Clone(),
                OuterReferences = OuterReferences,
                RightSource = (IDataExecutionPlanNodeInternal)RightSource?.Clone(),
                SemiJoin = SemiJoin,
                OutputLeftSchema = OutputLeftSchema,
                OutputRightSchema = OutputRightSchema,
                JoinHint = JoinHint,
            };

            foreach (var kvp in DefinedValues)
                clone.DefinedValues.Add(kvp);

            clone.LeftSource.Parent = clone;

            if (clone.RightSource != null)
                clone.RightSource.Parent = clone;

            return clone;
        }
    }
}
