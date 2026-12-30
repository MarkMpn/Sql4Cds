using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using MarkMpn.Sql4Cds.Engine.ExecutionPlan;

namespace MarkMpn.Sql4Cds.Engine.Tests
{
    class FixedTableSizeCache : ITableSizeCache
    {
        private readonly int _size;

        public FixedTableSizeCache(int size)
        {
            _size = size;

        }
        public int this[string logicalName] => _size;
    }
}
