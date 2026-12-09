# ![](https://markcarrington.dev/sql4cds-icon/) SQL 4 CDS

By [Mark Carrington](https://markcarrington.dev/sql-4-cds/), supported by [Data8](https://www.data-8.co.uk/)

SQL 4 CDS provides an [engine](https://www.nuget.org/packages/MarkMpn.Sql4Cds.Engine/),
[XrmToolBox tool](https://www.xrmtoolbox.com/plugins/MarkMpn.SQL4CDS/),
[Visual Studio Code extension](VSCodeExtension/README.md),
[Power Platform ToolBox tool](MarkMpn.Sql4Cds.PPTB/README.md)
and [SSMS plugin](https://markcarrington.dev/sql-4-cds/sql-4-cds-ssms-edition/)
for using standard SQL syntax to query data stored in Microsoft Dataverse / Dynamics 365.

It converts the provided SQL query into the corresponding [FetchXML](https://docs.microsoft.com/en-us/powerapps/developer/common-data-service/fetchxml-schema?WT.mc_id=DX-MVP-5004203)
syntax and allows the associated query to be executed, including the following types of query:

* `SELECT`
* `INSERT`
* `UPDATE`
* `DELETE`

For example:

```sql
-- Get contact details
SELECT   c.firstname,
         c.lastname,
         a.telephone1
FROM     contact AS c
         INNER JOIN account AS a
         ON c.parentcustomerid = a.accountid
WHERE    c.firstname = 'Mark' AND
         a.statecode = 0
ORDER BY c.createdon DESC

-- Deactivate contacts without an email address
UPDATE contact
SET    statecode = 1, statuscode = 2
WHERE  emailaddress1 IS NULL
```

> ✅ Although you are writing SQL, you are not directly running the queries against the back-end database. All data retrieval and
> modification is done through the supported Dataverse API. Running an UPDATE/INSERT/DELETE command against the underlying SQL
> database is unsafe, but the same query in SQL 4 CDS is translated to safe & supported API requests.

The engine converts all the SQL syntax that has a direct equivalent in FetchXML. It also attempts to support some more SQL features
that do not have an equivalent in FetchXML, such as calculated fields, `HAVING` clauses and more.

When executing a query it will take into account specific Dataverse features to improve the performance or results compared to
simply executing the FetchXML directly, e.g.:

* Faster `SELECT count(*) FROM entity` query execution using [RetrieveTotalRecordCountRequest](https://docs.microsoft.com/dotnet/api/microsoft.crm.sdk.messages.retrievetotalrecordcountrequest?WT.mc_id=DX-MVP-5004203)
* Automatically retrieving multiple pages of large result sets
* Work around `AggregateQueryRecordLimit` errors by retrieving all the individual records and applying the aggregation in-memory.

As well as querying data with FetchXML, SQL 4 CDS can also query metadata by translating the SQL query into a
[RetrieveMetadataChangesRequest](https://docs.microsoft.com/dotnet/api/microsoft.xrm.sdk.messages.retrievemetadatachangesrequest?WT.mc_id=DX-MVP-5004203) or 
[RetrieveAllOptionSetsRequest](https://docs.microsoft.com/dotnet/api/microsoft.xrm.sdk.messages.retrievealloptionsetsrequest?WT.mc_id=DX-MVP-5004203):

```sql
-- Find attributes without a description
SELECT entity.logicalname,
       attribute.logicalname
FROM   metadata.entity
       INNER JOIN metadata.attribute
       ON entity.logicalname = attribute.entitylogicalname
WHERE  attribute.description IS NULL
```

You can also execute messages using stored procedure or table valued function syntax:

```sql
-- Execute the WhoAmI message as a stored procedure. Capture the output parameters in variables
declare @orgid uniqueidentifier, @buid uniqueidentifier, @userid uniqueidentifier
exec WhoAmI @UserId = @userid output, @BusinessUnitId = @buid output, @OrganizationId = @orgid output

-- Show the values of the variables
select @userid, @orgid, @buid

-- Execute the same message using table valued function syntax
select * from WhoAmI()
```

## Feature Comparison

The same query engine powers every edition of SQL 4 CDS, so the supported SQL language and Dataverse translation are consistent
across all of them. The user interface features available depend on the host application.

| Key | Meaning |
|--|--|
| ✅ | Supported |
| ⚠️ | Partially supported - see notes |
| 🔷 | Provided by the host application rather than SQL 4 CDS |
| ❌ | Not supported |
| ➖ | Not applicable |

### Query Language

| Feature | Engine | XrmToolBox | Power Platform ToolBox | VS Code | SSMS |
|--|:--:|:--:|:--:|:--:|:--:|
| `SELECT`, `INSERT`, `UPDATE`, `DELETE` | ✅ | ✅ | ✅ | ✅ | ✅ |
| Joins, subqueries, `UNION` / `INTERSECT` / `EXCEPT`, CTEs | ✅ | ✅ | ✅ | ✅ | ✅ |
| `GROUP BY`, `HAVING`, aggregates (incl. `STRING_AGG`, `COUNT(DISTINCT)`) | ✅ | ✅ | ✅ | ✅ | ✅ |
| Window functions (`ROW_NUMBER`, `RANK`, `OVER` etc.) | ✅ | ✅ | ✅ | ✅ | ✅ |
| Variables, `#temp` tables and cursors | ✅ | ✅ | ✅ | ✅ | ✅ |
| Control flow (`IF`, `WHILE`, `TRY`/`CATCH`, `GOTO`, `RETURN`, `THROW`, `RAISERROR`, `PRINT`, `WAITFOR`) | ✅ | ✅ | ✅ | ✅ | ✅ |
| Dynamic SQL (`EXEC`, `sp_executesql`) | ✅ | ✅ | ✅ | ✅ | ✅ |
| Impersonation (`EXECUTE AS` / `REVERT`) | ✅ | ✅ | ✅ | ✅ | ✅ |
| String, date, math, JSON (`OPENJSON`, `JSON_VALUE` etc.) and `STRING_SPLIT` functions | ✅ | ✅ | ✅ | ✅ | ✅ |
| `OPENROWSET(BULK ...)` | ✅ | ✅ | ✅ | ✅ | ✅ |
| `MERGE`, `OUTPUT`, `PIVOT` / `UNPIVOT`, transactions | ❌ | ❌ | ❌ | ❌ | ❌ |

### Dataverse Translation

| Feature | Engine | XrmToolBox | Power Platform ToolBox | VS Code | SSMS |
|--|:--:|:--:|:--:|:--:|:--:|
| Translate queries to FetchXML, pushing down joins, filters, sorts, aggregates and paging | ✅ | ✅ | ✅ | ✅ | ✅ |
| Automatic paging of large result sets | ✅ | ✅ | ✅ | ✅ | ✅ |
| Work around `AggregateQueryRecordLimit` errors | ✅ | ✅ | ✅ | ✅ | ✅ |
| Fast `COUNT(*)` with `RetrieveTotalRecordCountRequest` | ✅ | ✅ | ✅ | ✅ | ✅ |
| Query metadata (`metadata` schema) | ✅ | ✅ | ✅ | ✅ | ✅ |
| Long-term retention (`archive` schema) and recycle bin (`bin` schema) data | ✅ | ✅ | ✅ | ✅ | ✅ |
| Execute Dataverse messages as stored procedures and table-valued functions | ✅ | ✅ | ✅ | ✅ | ✅ |
| Execute compatible queries using the TDS Endpoint | ✅ | ✅ | ❌ | ✅ | ✅ |
| Cross-instance queries (`instance.dbo.table`) | ✅ | ✅ | ✅ | ✅ | ❌ |
| Batched and parallel data modification requests | ✅ | ✅ | ✅ | ✅ | ✅ |
| Bypass custom plugins | ✅ | ✅ | ✅ | ✅ | ✅ |
| Bulk delete jobs | ✅ | ✅ | ✅ | ✅ | ✅ |
| Local time zone conversion | ✅ | ✅ | ✅ | ✅ | ❌<sup>2</sup> |
| Block `UPDATE` / `DELETE` without `WHERE` | ✅ | ✅ | ✅ | ✅ | ✅ |
| Confirm data modifications before they are executed | ✅<sup>1</sup> | ✅ | ✅ | ✅ | ✅ |
| Estimated and actual execution plans | ✅ | ✅ | ✅ | ✅ | ✅ |
| Convert SQL to FetchXML | ✅ | ✅ | ✅ | ✅ | ✅ |
| Convert FetchXML to SQL | ✅ | ✅ | ✅ | ❌ | ✅ |
| Convert SQL to Power BI (M) | ❌ | ✅ | ✅ | ✅ | ✅ |

<sup>1</sup> The engine raises events (`PreInsert`, `PreUpdate`, `PreDelete`, `PreRetrieve`) for the application to confirm or cancel the operation.<br />
<sup>2</sup> Local time zone conversion is not supported in SSMS to maintain compatibility with the TDS Endpoint, which handles most `SELECT` queries in SSMS and always returns datetime values in UTC.

### Query Editor

| Feature | Engine | XrmToolBox | Power Platform ToolBox | VS Code | SSMS |
|--|:--:|:--:|:--:|:--:|:--:|
| Syntax highlighting | ➖ | ✅ | ✅ | ✅ | 🔷 |
| Autocomplete | ✅<sup>3</sup> | ✅ | ✅ | ✅ | 🔷 |
| Hover tooltips, including function signatures | ✅<sup>3</sup> | ✅ | ✅ | ✅ | 🔷 |
| Parameter hints while typing function and message calls | ❌ | ❌ | ✅ | ✅ | 🔷 |
| Error highlighting | ✅ | ✅ | ✅ | ✅ | ✅ |
| Format query, preserving comments | ✅<sup>3</sup> | ✅ | ✅ | ✅ | 🔷 |
| Add display names as column aliases | ✅<sup>3</sup> | ✅ | ✅ | ✅ | ❌ |
| Snippets | ➖ | ❌ | ❌ | ✅ | 🔷 |
| Open and save query files | ➖ | ✅ | ✅ | 🔷 | 🔷 |
| Restore open queries on restart | ➖ | ✅ | ✅ | 🔷 | 🔷 |
| Run whole query or current selection, and cancel running queries | ✅ | ✅ | ✅ | ✅ | ✅ |
| AI assistant (Copilot) | ➖ | ✅ | ❌ | ❌ | ❌ |
| MCP invocation: open, convert, and execute queries with user confirmation | ➖ | ❌ | ✅ | ❌ | ❌ |

<sup>3</sup> Exposed through the `Autocomplete` and `QueryFormatter` classes for client applications to use.

### Results

| Feature | Engine | XrmToolBox | Power Platform ToolBox | VS Code | SSMS |
|--|:--:|:--:|:--:|:--:|:--:|
| Results grid with multiple result sets and messages | ➖ | ✅ | ✅ | ✅ | 🔷 |
| Results to text | ➖ | ✅ | ✅ | ✅ | 🔷 |
| Copy with headers | ➖ | ✅ | ✅ | ✅ | 🔷 |
| Export results | ➖ | CSV, Excel | CSV, Excel, JSON, Markdown, XML | CSV, Excel, JSON, Markdown, XML | 🔷 |
| Open records in the browser from lookup and primary key values | ➖ | ✅ | ✅ | ✅ | ❌ |
| Copy record URL / create `SELECT` statement from a record | ➖ | ✅ | ✅ | ✅ | ❌ |
| Execution plan node properties | ✅ | ✅ | ✅ | ✅ | ✅ |
| Open FetchXML from execution plan | ✅ | ✅ | ✅ | ✅ | ✅ |
| Edit FetchXML in an external tool | ➖ | FetchXML Builder | FetchXML Studio | ❌ | ❌ |

### Object Explorer

| Feature | Engine | XrmToolBox | Power Platform ToolBox | VS Code | SSMS |
|--|:--:|:--:|:--:|:--:|:--:|
| Browse tables, columns, relationships and messages | ➖ | ✅ | ✅ | ✅ | 🔷<sup>4</sup> |
| Insert object names into the query | ➖ | ✅ | ✅ | ✅ | 🔷 |
| Select Top 1000 Rows | ✅<sup>5</sup> | ✅ | ✅ | ✅ | 🔷 |
| Script as `SELECT` / `INSERT` / `UPDATE` / `DELETE` / `EXECUTE` to a new query, file or clipboard | ✅<sup>5</sup> | ✅ | ✅ | ✅ | 🔷<sup>4</sup> |

<sup>4</sup> Uses the standard SSMS Object Explorer for the TDS Endpoint, which only shows tables.<br />
<sup>5</sup> Script generation is exposed through the `ScriptGenerator` class for client applications to use.

### Connections

| Feature | Engine | XrmToolBox | Power Platform ToolBox | VS Code | SSMS |
|--|:--:|:--:|:--:|:--:|:--:|
| Multiple connections, with a connection per query | ✅ | ✅ | ✅ | ✅ | 🔷 |
| Impersonate another user from the UI | ➖ | ✅ | ❌ | ❌ | ❌ |
| Environment highlighting | ➖ | ✅ | 🔷 | ❌ | 🔷 |
| Connection management | ➖ | 🔷 | 🔷 | ✅ | 🔷 |

## FetchXML Builder Integration

As well as writing and executing queries as SQL, the generated FetchXML can be sent to [FetchXML Builder](https://fetchxmlbuilder.com/)
for further editing or converting to another syntax such as OData. You can also start building a query in FetchXML Builder and then edit
it in SQL 4 CDS.

## Library Usage

The NuGet package includes assemblies for .NET Framework 4.6.2 and later, and .NET Core 3.1 and later.

You can use it in the same way as a SQL Server connection, using `Sql4CdsConnection` instead of `SqlConnection`:

```csharp
using (var con = new Sql4CdsConnection(connectionString))
using (var cmd = con.CreateCommand())
{
	cmd.CommandText = "INSERT INTO account (name) VALUES (@name)";

	var nameParam = cmd.CreateParameter();
	nameParam.Name = "@name";
	nameParam.Value =  "My New Account";
	cmd.Parameters.Add(nameParam);

	// Add the new account
	cmd.ExecuteNonQuery();

	// Get the IDs of all accounts with the same name
	cmd.CommandText = "SELECT accountid FROM account WHERE name = @name";

	using (var reader = cmd.ExecuteReader())
	{
		while (reader.Read())
		{
			var accountId = reader.GetGuid(0);
			Console.WriteLine(accountId.ToString());
		}
	}
}
```

The connection string should be any [standard XRM connection string](https://docs.microsoft.com/en-us/powerapps/developer/data-platform/xrm-tooling/use-connection-strings-xrm-tooling-connect?WT.mc_id=DX-MVP-5004203).

If you already have an `IOrganizationService` connection to the instance you want to use, you can pass that to the
constructor instead of the connection string.

You can also connect to multiple instances at once and execute queries to combine or copy data between them. To use this,
pass all the `IOrganizationService` instances to the `Sql4CdsConnection` constructor. You can then reference
data from a specific instance using `instancename.dbo.tablename`.

### Telemetry

The engine library does not configure a telemetry destination or send usage/error reports. It has no direct Application Insights dependency.
Applications can subscribe to the connection's `Telemetry` event to collect local `Execute`, `Convert` and `Error` diagnostics and choose their own exporter.
Usage events expose the execution plan node type; error events expose the exception type and first SQL error number.
SQL text and the original exception are omitted unless `IncludeDetailedErrorTelemetry` is explicitly enabled (off by default).
Event handlers run synchronously and should be lightweight; as with other connection events, subscriber exceptions propagate to the caller.

The packaged XrmToolBox, SSMS and language-server integrations export basic usage diagnostics to the SQL 4 CDS maintainer through Microsoft Application Insights by default.
They include the library version and client name, but exclude SQL text, result data and connection details. Clear **Send basic usage and error telemetry** in XrmToolBox Settings,
**Enable Telemetry** in the SSMS SQL 4 CDS options, or set `SQL4CDS.enableTelemetry` to `false` in an LSP client's configuration to stop reporting.
Power Platform ToolBox exposes the same option in SQL 4 CDS Settings; VS Code also respects its global telemetry preference.
Detailed error reporting is a separate, default-off option and requires basic telemetry to be enabled.

### Advanced Options

There are various properties available on the `Sql4CdsConnection` class that you can use to control exactly how your queries are executed:

| Property | Description |
|--|--|
| `BatchSize` | When executing DML operations, how many requests should be sent to the server at once? |
| `BypassCustomPlugins` | When executing DML operations, should custom plugins be bypassed? |
| `UseLocalTimeZone` | When working with date values, this property indicates whether the local or UTC time zone should be used. |
| `MaxDegreeOfParallelism` | How many requests can be made in parallel? Currently used for DML and partitioned aggregate queries. |
| `UseTDSEndpoint` | Indicates if the preview TDS Endpoint should be used where possible to execute SELECT queries. |
| `BlockDeleteWithoutWhere` | Indicates if an error should be produced if running a DELETE query without a corresponding WHERE clause. |
| `BlockUpdateWithoutWhere` | Indicates if an error should be produced if running a UPDATE query without a corresponding WHERE clause. |
| `UseBulkDelete` | Set to `true` to use a bulk delete job instead of deleting individual records for a DELETE query. |
| `ReturnEntityReferenceAsGuid` | Indicates if lookup values should be returned as simple `Guid` values rather than the default `SqlEntityReference` type. |
| `UseRetrieveTotalRecordCount` | Indicates if a [RetrieveTotalRecordCountRequest](https://docs.microsoft.com/dotnet/api/microsoft.crm.sdk.messages.retrievetotalrecordcountrequest?WT.mc_id=DX-MVP-5004203) request should be used for simple `COUNT(*)` queries. This lets the query run faster but may produce out-of-date results. |
| `QuotedIdentifiers` | Indicates if `"` can be used to quote identifiers such as column and table names. Equivalent to `SET QUOTED_IDENTIFIERS ON`. |

There are also events that you can attach to to receive notifications while a query is executing. The `InfoMessage` and `StatementCompleted` events follow the pattern
provided by the SqlClient classes for SQL Server, but add extra data specific to SQL 4 CDS.

| Event | Description |
|--|--|
| `PreDelete`<br />`PreInsert`<br />`PreUpdate` | These events on the connection are raised just before an INSERT/DELETE/UPDATE command is about to be executed. The event argument includes the metadata of the entity type that will be affected along with the number of rows. The event handler can prevent the operation by setting the `Cancel` property of the event argument to `true`. Cancelling the operation will also cancel the entire batch. |
| `PreRetrieve` | This event on the connection is raised just before more data is about to be retrieved from the server. The event argument contains the number of rows already retrieved so far. The event handler can prevent the retrieval from continuing by setting the `Cancel` property of the event argument to `true`. Cancelling a data retrieval will not cancel the entire batch, but will cause it to operate only on partial results. |
| `Progress` | This event on the connection is raised when there is some update to the internal progress of executing a query, and can be used to provide feedback to the user that their query is progressing. |
| `InfoMessage` | This event on the connection is raised when there is some textual output from the query available. |
| `Telemetry` | This local-only connection event reports execution, conversion and errors. The application controls whether and where to export it. |
| `StatementCompleted` | This event on the command is raised when a statement within the current query has completed successfully. The event arguments show the number of records that were affected by the query as well as the details of the internal query plan that was executed for the statement. |
