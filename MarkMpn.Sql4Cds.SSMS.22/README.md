# SQL 4 CDS for SSMS

Query and modify Dataverse data using standard SQL syntax inside [SQL Server Management Studio](https://learn.microsoft.com/en-us/ssms/) (SSMS) 22.

All standard table data is available to query using `SELECT` statements. Data can also be modified using `INSERT`, `UPDATE`
and `DELETE` statements. Most Dataverse messages can also be invoked using either stored procedure or table-valued function
syntax.

![Screenshot](https://github.com/MarkMpn/Sql4Cds/raw/refs/heads/master/MarkMpn.Sql4Cds.SSMS.22/screenshot.png)

## Examples

```sql
-- Simple SELECT statement
SELECT TOP 10
       name
FROM   account
WHERE  ownerid = CURRENT_USER

-- Add a record using INSERT
INSERT INTO account (name)
VALUES ('Hello from SSMS!')

-- UPDATE existing records
UPDATE account
SET    name = 'SSMS'
WHERE  name = 'XrmToolBox'

-- DELETE unwanted records
DELETE account
WHERE  name = 'MSCRM'

-- Query metadata
SELECT logicalname, displayname
FROM   metadata.entity

-- Execute messages
EXEC WhoAmI

DECLARE @accountid EntityReference
SELECT TOP 1 @accountid = accountid FROM account
SELECT * FROM RetrieveRecordChangeHistory(@accountid)
```

## Installation

First, ensure you have the latest version of SSMS installed. This has been tested against 22.11.3 but will be updated to work with the
latest version over time. If you are experiencing problems and are running an older version of SSMS, please try updating that first.

You can download the latest version of the SQL 4 CDS extension from the [SSMS Extension Gallery](https://ssmsgallery.azurewebsites.net/extension/MarkMpn.Sql4Cds.SSMS.6739e1e9-23a8-45a5-a025-5130fd478647). Download it and run the resulting .vsix file to start the installer.

Once you restart SSMS you should see the new "FetchXML", "SQL" and "M" buttons for converting queries in the toolbar, and a "SQL 4 CDS"
section under Tools > Options.

## Features

A wide variety of SQL Server compatible T-SQL syntax is supported, see the [SQL 4 CDS wiki](https://github.com/MarkMpn/Sql4Cds/wiki) for details.

### Query Editing

The query editing experience is exactly the same as normal in SSMS. SQL 4 CDS only takes over when you try to execute a query against
a Dataverse environment that the standard TDS endpoint can't manage, such as INSERT/UPDATE/DELETE statements and other more complex logic.

### Query Execution

Run your query exactly as normal in SSMS. SQL 4 CDS will check if you're running it against a Dataverse environment and, if so, whether
the TDS endpoint can handle it. If so, the query runs exactly as normal without SQL 4 CDS getting involved.

If you're using a query that the TDS endpoint doesn't support however, SQL 4 CDS will intercept it and run it directly. Your results are
still shown in the normal results grid, and any messages will be shown in the normal messages pane.

### Object Explorer

The Object Explorer is driven by the TDS endpoint, and as such only shows the tables and columns that are supported by it. More tables
are supported by SQL 4 CDS, such as elastic tables and metadata, but these are not shown in the Object Explorer. Using one of these
tables in your query will force the SQL 4 CDS engine to intercept and run your query instead of passing it on to the TDS endpoint.

### Execution Plans

You can retrieve an estimated execution plan in advance of running a query, or opt to view the actual plan used as part of query execution. Both plans will be the same, although
the actual plan will also include statistics such as how long each node took to execute, number of rows it produced etc.

Use the normal SSMS toolbar buttons to retrieve the execution plan - it will be shown in a new "SQL 4 CDS Execution Plan" tab.

From the execution plan view, select a node and open the "Properties" tool window on the right hand side to view more information about it.

Double-click on a "FetchXML Scan" node to open the FetchXML query in a new tab.

You can also convert a query directly to FetchXML using the "FetchXML" toolbar button. There is also a "SQL" button to convert a FetchXML
query back to SQL, and an "M" button to convert your SQL query to M for inclusion in Power BI.

## Error telemetry

The **Include detailed error telemetry** option in SQL 4 CDS Settings sends SQL query text and full exception details, including stack traces,
to Microsoft Application Insights when an error occurs. These details may contain sensitive data. The option is off by default; changes apply
to existing connections without restarting the tool. When disabled, error telemetry excludes SQL text and full exception details.

## Limitations

The following are not available when running SQL 4 CDS inside SSMS compared to other implementations such as XrmToolBox:

- Cross-instance queries are not supported.
- Date/time values will always be shown in UTC, not local time zone.
- Lookup values are not clickable in the results grid - only the raw guid value is shown.