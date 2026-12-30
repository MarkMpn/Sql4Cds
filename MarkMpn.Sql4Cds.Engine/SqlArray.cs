using System;
using System.Collections.Generic;
using System.Data.SqlTypes;
using System.Text;

namespace MarkMpn.Sql4Cds.Engine
{
    struct SqlArray : INullable
    {
        private readonly INullable[] _values;

        public SqlArray(INullable[] values)
        {
            _values = values;
        }

        public static readonly SqlArray Null = new SqlArray(null);

        public bool IsNull => _values == null;

        public INullable[] Values => _values;
    }
}
