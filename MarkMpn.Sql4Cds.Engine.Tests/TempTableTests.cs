using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace MarkMpn.Sql4Cds.Engine.Tests
{
    [TestClass]
    public class TempTableTests : FakeXrmEasyTestsBase
    {
        [TestMethod]
        public void BasicTempTableUsage()
        {
            using (var con = new Sql4CdsConnection(_localDataSources))
            using (var cmd = con.CreateCommand())
            {
                cmd.CommandTimeout = 0;
                // Create a temp table, insert a record, read the record, delete it, check it's deleted, drop the table
                cmd.CommandText = @"
CREATE TABLE #TempTable (Id INT, Name NVARCHAR(100))
INSERT INTO #TempTable (Id, Name) VALUES (1, 'Hello'), (2, 'World')
SELECT * FROM #TempTable
UPDATE #TempTable SET Name = 'Updated' WHERE Id = 1
SELECT * FROM #TempTable
DELETE FROM #TempTable WHERE Id = 2
SELECT * FROM #TempTable
DROP TABLE #TempTable";

                using (var reader = cmd.ExecuteReader())
                {
                    Assert.IsTrue(reader.Read());
                    Assert.AreEqual("Hello", reader["Name"]);
                    Assert.IsTrue(reader.Read());
                    Assert.AreEqual("World", reader["Name"]);
                    Assert.IsFalse(reader.Read());

                    Assert.IsTrue(reader.NextResult());

                    Assert.IsTrue(reader.Read());
                    Assert.AreEqual("Updated", reader["Name"]);
                    Assert.IsTrue(reader.Read());
                    Assert.AreEqual("World", reader["Name"]);
                    Assert.IsFalse(reader.Read());

                    Assert.IsTrue(reader.NextResult());

                    Assert.IsTrue(reader.Read());
                    Assert.AreEqual("Updated", reader["Name"]);
                    Assert.IsFalse(reader.Read());

                    Assert.IsFalse(reader.NextResult());
                }
            }
        }

        [TestMethod]
        public void InsertWithoutColumns()
        {
            using (var con = new Sql4CdsConnection(_localDataSources))
            using (var cmd = con.CreateCommand())
            {
                cmd.CommandText = @"
CREATE TABLE #TempTable (Id INT, Name NVARCHAR(100))
INSERT INTO #TempTable VALUES (1, 'Hello'), (2, 'World')
SELECT * FROM #TempTable
DROP TABLE #TempTable";

                using (var reader = cmd.ExecuteReader())
                {
                    Assert.IsTrue(reader.Read());
                    Assert.AreEqual("Hello", reader["Name"]);
                    Assert.IsTrue(reader.Read());
                    Assert.AreEqual("World", reader["Name"]);
                    Assert.IsFalse(reader.Read());
                }
            }
        }

        [TestMethod]
        public void SelectWithAlias()
        {
            using (var con = new Sql4CdsConnection(_localDataSources))
            using (var cmd = con.CreateCommand())
            {
                cmd.CommandText = @"
CREATE TABLE #TempTable (Id INT, Name NVARCHAR(100))
INSERT INTO #TempTable VALUES (1, 'Hello'), (2, 'World')
SELECT t.Id AS a, t.Name as b FROM #TempTable AS t
DROP TABLE #TempTable";

                using (var reader = cmd.ExecuteReader())
                {
                    Assert.IsTrue(reader.Read());
                    Assert.AreEqual(1, reader["a"]);
                    Assert.AreEqual("Hello", reader["b"]);
                    Assert.IsTrue(reader.Read());
                    Assert.AreEqual(2, reader["a"]);
                    Assert.AreEqual("World", reader["b"]);
                    Assert.IsFalse(reader.Read());
                }
            }
        }

        [TestMethod]
        public void ListTempTables()
        {
            using (var con = new Sql4CdsConnection(_localDataSources))
            using (var cmd = con.CreateCommand())
            {
                cmd.CommandText = @"
                    CREATE TABLE #TestA (id INT);
                    CREATE TABLE #TestB (id INT, name VARCHAR(50));

                    INSERT INTO #TestA VALUES (1), (2), (3);

                    SELECT name, row_count, column_count, is_internal
                    FROM sys.temptables
                    WHERE is_internal = 0
                    ORDER BY name";

                using (var reader = cmd.ExecuteReader())
                {
                    Assert.IsTrue(reader.Read());
                    Assert.AreEqual("#TestA", reader.GetString(0));
                    Assert.AreEqual(3L, reader.GetInt64(1));
                    Assert.AreEqual(1, reader.GetInt32(2));
                    Assert.IsFalse(reader.GetBoolean(3));

                    Assert.IsTrue(reader.Read());
                    Assert.AreEqual("#TestB", reader.GetString(0));
                    Assert.AreEqual(0L, reader.GetInt64(1));
                    Assert.AreEqual(2, reader.GetInt32(2));
                    Assert.IsFalse(reader.GetBoolean(3));

                    Assert.IsFalse(reader.Read());
                }

                cmd.CommandText = @"
                    DROP TABLE #TestA;

                    SELECT name, row_count, column_count, is_internal
                    FROM sys.temptables;";

                using (var reader = cmd.ExecuteReader())
                {
                    Assert.IsTrue(reader.Read());
                    Assert.AreEqual("#TestB", reader.GetString(0));
                    Assert.IsFalse(reader.Read());
                }

                cmd.CommandText = @"
                    DROP TABLE #TestB;

                    SELECT * FROM sys.temptables;";

                using (var reader = cmd.ExecuteReader())
                {
                    Assert.IsFalse(reader.Read());
                }
            }
        }

        [TestMethod]
        public void TempTableSessionIsolation()
        {
            using (var con1 = new Sql4CdsConnection(_localDataSources))
            using (var con2 = new Sql4CdsConnection(_localDataSources))
            using (var cmd1 = con1.CreateCommand())
            using (var cmd2 = con2.CreateCommand())
            {
                cmd1.CommandText = "CREATE TABLE #SessionOne (id INT);";
                cmd1.ExecuteNonQuery();

                cmd2.CommandText = "CREATE TABLE #SessionTwo (id INT);";
                cmd2.ExecuteNonQuery();

                cmd1.CommandText = "SELECT name FROM sys.temptables;";

                using (var reader = cmd1.ExecuteReader())
                {
                    Assert.IsTrue(reader.Read());
                    Assert.AreEqual("#SessionOne", reader.GetString(0));
                    Assert.IsFalse(reader.Read());
                }

                cmd2.CommandText = "SELECT name FROM sys.temptables;";

                using (var reader = cmd2.ExecuteReader())
                {
                    Assert.IsTrue(reader.Read());
                    Assert.AreEqual("#SessionTwo", reader.GetString(0));
                    Assert.IsFalse(reader.Read());
                }
            }
        }

        [TestMethod]
        public void ListInternalTempTables()
        {
            using (var con = new Sql4CdsConnection(_localDataSources))
            using (var cmd = con.CreateCommand())
            {
                cmd.CommandText = @"
                    CREATE TABLE #UserTable (id INT);

                    INSERT INTO #UserTable VALUES (1), (2), (3);

                    DECLARE MyCursor CURSOR GLOBAL
                    FOR
                    SELECT id FROM #UserTable;

                    OPEN MyCursor;

                    SELECT name, row_count, is_internal
                    FROM sys.temptables
                    ORDER BY is_internal;";

                using (var reader = cmd.ExecuteReader())
                {
                    // User-created temporary table
                    Assert.IsTrue(reader.Read());
                    Assert.AreEqual("#UserTable", reader.GetString(0));
                    Assert.AreEqual(3L, reader.GetInt64(1));
                    Assert.IsFalse(reader.GetBoolean(2));

                    // Internal cursor temporary table
                    Assert.IsTrue(reader.Read());
                    Assert.IsTrue(reader.GetString(0).StartsWith("#"));
                    Assert.AreEqual(3L, reader.GetInt64(1));
                    Assert.IsTrue(reader.GetBoolean(2));

                    Assert.IsFalse(reader.Read());
                }

                // Verify internal tables can be filtered out
                cmd.CommandText = @"
                    SELECT name
                    FROM sys.temptables
                    WHERE is_internal = 0;";

                using (var reader = cmd.ExecuteReader())
                {
                    Assert.IsTrue(reader.Read());
                    Assert.AreEqual("#UserTable", reader.GetString(0));
                    Assert.IsFalse(reader.Read());
                }

                // Release the cursor and verify its table is removed
                cmd.CommandText = @"
                    CLOSE MyCursor;
                    DEALLOCATE MyCursor;

                    SELECT name
                    FROM sys.temptables;";

                using (var reader = cmd.ExecuteReader())
                {
                    Assert.IsTrue(reader.Read());
                    Assert.AreEqual("#UserTable", reader.GetString(0));
                    Assert.IsFalse(reader.Read());
                }
            }
        }
S
        [TestMethod]
        public void TempTableRowCountChanges()
        {
            using (var con = new Sql4CdsConnection(_localDataSources))
            using (var cmd = con.CreateCommand())
            {
                cmd.CommandText = @"
                    CREATE TABLE #RowCountTest (id INT);

                    SELECT row_count
                    FROM sys.temptables
                    WHERE name = '#RowCountTest';";

                Assert.AreEqual(0L, cmd.ExecuteScalar());

                cmd.CommandText = @"
                    INSERT INTO #RowCountTest VALUES (1), (2), (3);

                    SELECT row_count
                    FROM sys.temptables
                    WHERE name = '#RowCountTest';";

                Assert.AreEqual(3L, cmd.ExecuteScalar());

                cmd.CommandText = @"
                    DELETE FROM #RowCountTest WHERE id = 2;

                    SELECT row_count
                    FROM sys.temptables
                    WHERE name = '#RowCountTest';";

                Assert.AreEqual(2L, cmd.ExecuteScalar());

                cmd.CommandText = @"
                    DELETE FROM #RowCountTest WHERE id > 0;

                    SELECT row_count
                    FROM sys.temptables
                    WHERE name = '#RowCountTest';";

                Assert.AreEqual(0L, cmd.ExecuteScalar());
            }
        }
    }
}
