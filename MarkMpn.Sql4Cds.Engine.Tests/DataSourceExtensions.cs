using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using MarkMpn.Sql4Cds.Engine.ExecutionPlan;

namespace MarkMpn.Sql4Cds.Engine.Tests
{
    static class DataSourceExtensions
    {
        public static DataSource WithTableSizeCache(this DataSource dataSource, ITableSizeCache tableSizeCache)
        {
            return new DataSource(dataSource.Name, dataSource.Connection, dataSource.Metadata, tableSizeCache, dataSource.MessageCache, dataSource.Version);
        }
    }
}
