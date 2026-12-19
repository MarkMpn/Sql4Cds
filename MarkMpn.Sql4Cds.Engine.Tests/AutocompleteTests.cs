using System;
using System.Collections.Generic;
using System.Linq;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using Microsoft.Xrm.Sdk.Metadata;

namespace MarkMpn.Sql4Cds.Engine.Tests
{
    [TestClass]
    public class AutocompleteTests : FakeXrmEasyTestsBase
    {
        private readonly Autocomplete _autocomplete;

        public AutocompleteTests()
        {
            var metadata = _localDataSource.Metadata;
            var a = metadata["account"];
            var c = metadata["contact"];

            // Autocomplete uses delay loading from the metadata cache, so make sure the attributes are loaded
            // for all the entities we care about in the tests first.
            _ = metadata["new_customentity"];

            typeof(AttributeMetadata).GetProperty(nameof(AttributeMetadata.IsValidForUpdate)).SetValue(a.Attributes.Single(attr => attr.LogicalName == "primarycontactidname"), false);
            typeof(AttributeMetadata).GetProperty(nameof(AttributeMetadata.AttributeOf)).SetValue(a.Attributes.Single(attr => attr.LogicalName == "primarycontactidname"), "primarycontactid");
            typeof(AttributeMetadata).GetProperty(nameof(AttributeMetadata.IsValidForUpdate)).SetValue(c.Attributes.Single(attr => attr.LogicalName == "fullname"), false);

            _autocomplete = new Autocomplete(_localDataSources, "local", ColumnOrdering.Strict);

            // Make sure the entity list is loaded before we start running tests
            ((AttributeMetadataCache)metadata).EnsureAllEntitiesLoadedAsync().ConfigureAwait(false).GetAwaiter().GetResult();
        }

        [TestMethod]
        public void FromClause()
        {
            var sql = "SELECT * FROM a";
            var suggestions = _autocomplete.GetSuggestions(sql, sql.Length - 1).Where(s => s.Kind == AutocompleteItemKind.Table).Select(s => s.Text).ToList();

            CollectionAssert.AreEqual(new[] { "account", "audit" }, suggestions);
        }

        [TestMethod]
        public void Insert()
        {
            var sql = "INSERT ";
            var suggestions = _autocomplete.GetSuggestions(sql, sql.Length - 1).Select(s => s.Text).ToList();

            CollectionAssert.AreEqual(new[] { "account", "audit", "contact", "new_customentity", "organization", "systemuser", "team" }, suggestions);
        }

        [TestMethod]
        public void InsertInto()
        {
            var sql = "INSERT INTO ";
            var suggestions = _autocomplete.GetSuggestions(sql, sql.Length - 1).Select(s => s.Text).ToList();

            CollectionAssert.AreEqual(new[] { "account", "audit", "contact", "new_customentity", "organization", "systemuser", "team" }, suggestions);
        }

        [TestMethod]
        public void Join()
        {
            var sql = "SELECT * FROM account le";
            var suggestions = _autocomplete.GetSuggestions(sql, sql.Length - 1).Select(s => s.Text).ToList();

            CollectionAssert.AreEqual(Array.Empty<string>(), suggestions);
        }

        /*
         * FakeXrmEasy seems to get the relationship metadata the wrong way round, so removing these tests for now
         * 
        [TestMethod]
        public void JoinClause()
        {
            var sql = "SELECT * FROM account left outer join ";
            var suggestions = _autocomplete.GetSuggestions(sql, sql.Length - 1).ToList();

            CollectionAssert.AreEqual(new[] { "contact ON account.accountid = contact.parentcustomerid", "account", "contact" }, suggestions);
        }

        [TestMethod]
        public void OnRelationship()
        {
            var sql = "SELECT * FROM account a left outer join contact c on ";
            var suggestions = _autocomplete.GetSuggestions(sql, sql.Length - 1, out var currentLength).ToList();

            Assert.AreEqual(0, currentLength);
            Assert.AreEqual("a.accountid = c.parentcustomerid", suggestions.First());
        }
        */

        [TestMethod]
        public void OnClause()
        {
            var sql = "SELECT * FROM account a left outer join contact c on a.accountid = c.p";
            var suggestions = _autocomplete.GetSuggestions(sql, sql.Length - 1).Select(s => s.Text).ToList();

            CollectionAssert.AreEqual(new[] { "parentcustomerid", "parentcustomeridname", "parentcustomeridtype" }, suggestions);
        }

        [TestMethod]
        public void UniqueAttributeName()
        {
            var sql = "SELECT * FROM account a left outer join contact c on a.accountid = c.parentcustomerid where ";
            var suggestions = _autocomplete.GetSuggestions(sql, sql.Length - 1).Where(s => s.GetType().Name != "FunctionAutocompleteItem").Select(s => s.Text).ToList();

            CollectionAssert.AreEqual(new[] { "@@ERROR", "@@FETCH_STATUS", "@@IDENTITY", "@@ROWCOUNT", "@@SERVERNAME", "@@VERSION", "a", "accountid", "c", "cc", "ccname", "contactid", "employees", "firstname", "from", "fromname", "fullname", "lastname", "name", "ownerid", "owneridname", "owneridtype", "parentaccountid", "parentaccountidname", "parentcustomerid", "parentcustomeridname", "parentcustomeridtype", "primarycontactid", "primarycontactidname", "statecode", "statecodename", "statuscode", "statuscodename", "to", "toname", "turnover" }, suggestions);
        }

        [TestMethod]
        public void AllAttributesInEntity()
        {
            var sql = "SELECT * FROM account a left outer join contact c on a.accountid = c.parentcustomerid where a.";
            var suggestions = _autocomplete.GetSuggestions(sql, sql.Length - 1).Select(s => s.Text).ToList();

            CollectionAssert.AreEqual(new[] { "accountid", "cc", "ccname", "createdon", "employees", "from", "fromname", "name", "ownerid", "owneridname", "owneridtype", "parentaccountid", "parentaccountidname", "primarycontactid", "primarycontactidname", "to", "toname", "turnover", "versionnumber" }, suggestions);
        }

        [TestMethod]
        public void SelectClause()
        {
            var sql = "SELECT a. FROM account a left outer join contact c on a.accountid = c.parentcustomerid";
            var suggestions = _autocomplete.GetSuggestions(sql, sql.IndexOf(".")).Select(s => s.Text).ToList();

            CollectionAssert.AreEqual(new[] { "accountid", "cc", "ccname", "createdon", "employees", "from", "fromname", "name", "ownerid", "owneridname", "owneridtype", "parentaccountid", "parentaccountidname", "primarycontactid", "primarycontactidname", "to", "toname", "turnover", "versionnumber" }, suggestions);
        }

        [TestMethod]
        public void MultipleQueries()
        {
            var sql1 = "SELECT * FROM account a left outer join contact c on a.accountid = c.parentcustomerid";
            var sql2 = "SELECT  FROM account left outer join contact on account.accountid = contact.parentcustomerid";
            var sql = sql1 + "\r\n" + sql2;
            var suggestions = _autocomplete.GetSuggestions(sql, sql1.Length + 2 + sql2.IndexOf(" ") + 1).Where(s => s.GetType().Name != "FunctionAutocompleteItem").Select(s => s.Text).ToList();

            CollectionAssert.AreEqual(new[] { "@@ERROR", "@@FETCH_STATUS", "@@IDENTITY", "@@ROWCOUNT", "@@SERVERNAME", "@@VERSION", "account", "accountid", "cc", "ccname", "contact", "contactid", "employees", "firstname", "from", "fromname", "fullname", "lastname", "name", "ownerid", "owneridname", "owneridtype", "parentaccountid", "parentaccountidname", "parentcustomerid", "parentcustomeridname", "parentcustomeridtype", "primarycontactid", "primarycontactidname", "statecode", "statecodename", "statuscode", "statuscodename", "to", "toname", "turnover" }, suggestions);
        }

        [TestMethod]
        public void Function()
        {
            var sql = "SELECT count( FROM account";
            var suggestions = _autocomplete.GetSuggestions(sql, sql.IndexOf("(")).Where(s => s.GetType().Name != "FunctionAutocompleteItem").Select(s => s.Text).ToList();

            CollectionAssert.AreEqual(new[] { "@@ERROR", "@@FETCH_STATUS", "@@IDENTITY", "@@ROWCOUNT", "@@SERVERNAME", "@@VERSION", "account", "accountid", "cc", "ccname", "createdon", "employees", "from", "fromname", "name", "ownerid", "owneridname", "owneridtype", "parentaccountid", "parentaccountidname", "primarycontactid", "primarycontactidname", "to", "toname", "turnover", "versionnumber" }, suggestions);
        }

        [TestMethod]
        public void Update()
        {
            var sql = "UPDATE ";
            var suggestions = _autocomplete.GetSuggestions(sql, sql.Length - 1).Select(s => s.Text).ToList();

            CollectionAssert.AreEqual(new[] { "account", "audit", "contact", "new_customentity", "organization", "systemuser", "team" }, suggestions);
        }

        [TestMethod]
        public void UpdateFrom()
        {
            var sql = "UPDATE  FROM account a";
            var suggestions = _autocomplete.GetSuggestions(sql, sql.IndexOf(" ") + 1).Select(s => s.Text).ToList();

            CollectionAssert.AreEqual(new[] { "a" }, suggestions);
        }

        [TestMethod]
        public void Set()
        {
            var sql = "UPDATE account SET ";
            var suggestions = _autocomplete.GetSuggestions(sql, sql.Length - 1).Select(s => s.Text).ToList();

            CollectionAssert.AreEqual(new[] { "accountid", "cc", "createdon", "employees", "from", "name", "ownerid", "owneridtype", "parentaccountid", "primarycontactid", "to", "turnover", "versionnumber" }, suggestions);
        }

        [TestMethod]
        public void Set2()
        {
            var sql = "UPDATE account SET name = 'test', ";
            var suggestions = _autocomplete.GetSuggestions(sql, sql.Length - 1).Select(s => s.Text).ToList();

            CollectionAssert.AreEqual(new[] { "accountid", "cc", "createdon", "employees", "from", "name", "ownerid", "owneridtype", "parentaccountid", "primarycontactid", "to", "turnover", "versionnumber" }, suggestions);
        }

        [TestMethod]
        public void Top()
        {
            var sql = "SELECT TOP 10 na FROM account";
            var suggestions = _autocomplete.GetSuggestions(sql, sql.IndexOf("na") + 1).Select(s => s.Text).ToList();

            CollectionAssert.AreEqual(new[] { "name" }, suggestions);
        }

        [TestMethod]
        public void InsertColumns()
        {
            var sql = "INSERT INTO account (";
            var suggestions = _autocomplete.GetSuggestions(sql, sql.Length - 1).Select(s => s.Text).Where(s => !s.Contains("(")).ToList();

            CollectionAssert.AreEqual(new[] { "accountid", "cc", "createdon", "employees", "from", "name", "ownerid", "owneridtype", "parentaccountid", "primarycontactid", "to", "turnover", "versionnumber" }, suggestions);
        }

        //[TestMethod]
        public void Custom()
        {
            var sql = @"
                select count(distinct p.new_customentityid)
                from
                    new_customentity n
                    inner join new_customentity p on n";
            var suggestions = _autocomplete.GetSuggestions(sql, sql.Length - 1).Select(s => s.Text).ToList();

            // FakeXrmEasy seems to miss the referencing attribute from the metadata, so these aren't what we'd actually like to
            // see but it's what's currently available.
            CollectionAssert.AreEqual(new[] { "n. = p.new_parentid", "n.new_parentid = p.", "n" }, suggestions);
        }

        [TestMethod]
        public void DateFilterOperator()
        {
            var sql = "SELECT * FROM account WHERE account.createdon = ";

            var suggestions = _autocomplete.GetSuggestions(sql, sql.Length - 1).Select(s => s.Text).ToList();

            CollectionAssert.Contains(suggestions, "today()");
            CollectionAssert.DoesNotContain(suggestions, "under(value)");
        }

        [TestMethod]
        public void GuidFilterOperator()
        {
            var sql = "SELECT * FROM account WHERE accountid = ";

            var suggestions = _autocomplete.GetSuggestions(sql, sql.Length - 1).Select(s => s.MenuText).ToList();

            CollectionAssert.DoesNotContain(suggestions, "today()");
            CollectionAssert.Contains(suggestions, "under(value)");
        }

        [TestMethod]
        public void MultipleTablesTableName()
        {
            var sql = "SELECT * FROM account, cont";

            var suggestions = _autocomplete.GetSuggestions(sql, sql.Length - 1).Select(s => s.Text).ToList();

            CollectionAssert.AreEqual(new[] { "contact" }, suggestions);
        }

        [TestMethod]
        public void MultipleTablesColumnName()
        {
            var sql = "SELECT * FROM account, contact WHERE fi";

            var suggestions = _autocomplete.GetSuggestions(sql, sql.Length - 1).Select(s => s.Text).ToList();

            CollectionAssert.AreEqual(new[] { "firstname" }, suggestions);
        }

        [TestMethod]
        public void FromClauseSuggestsTVFs()
        {
            var sql = "SELECT * FROM sam";

            var suggestions = _autocomplete.GetSuggestions(sql, sql.Length - 1).Select(s => s.Text).ToList();

            CollectionAssert.AreEqual(new[] { "SampleMessage" }, suggestions);
        }

        [TestMethod]
        public void SuggestOutputParametersFromTVF()
        {
            var sql = "SELECT * FROM SampleMessage('test') WHERE outp";

            var suggestions = _autocomplete.GetSuggestions(sql, sql.Length - 1).Select(s => s.Text).ToList();

            CollectionAssert.AreEqual(new[] { "OutputParam1", "OutputParam2" }, suggestions);
        }

        [TestMethod]
        public void SuggestOutputParametersFromTVFWithAlias()
        {
            var sql = "SELECT * FROM SampleMessage('test') AS a WHERE a.";

            var suggestions = _autocomplete.GetSuggestions(sql, sql.Length - 1).Select(s => s.Text).ToList();

            CollectionAssert.AreEqual(new[] { "OutputParam1", "OutputParam2" }, suggestions);
        }

        [TestMethod]
        public void SuggestOutputParametersFromTVFInSelect()
        {
            var sql = "SELECT outp FROM SampleMessage('test')";

            var suggestions = _autocomplete.GetSuggestions(sql, 10).Select(s => s.Text).ToList();

            CollectionAssert.AreEqual(new[] { "OutputParam1", "OutputParam2" }, suggestions);
        }

        [TestMethod]
        public void SuggestSprocNames()
        {
            var sql = "EXEC sam";

            var suggestions = _autocomplete.GetSuggestions(sql, sql.Length - 1).Select(s => s.Text).ToList();

            CollectionAssert.AreEqual(new[] { "SampleMessage" }, suggestions);
        }

        [TestMethod]
        public void SuggestSprocParameters()
        {
            var sql = "SampleMessage @";

            var suggestions = _autocomplete.GetSuggestions(sql, sql.Length - 1).Select(s => s.Text).ToList();

            CollectionAssert.AreEqual(new[] { "@OutputParam1", "@OutputParam2", "@StringParam" }, suggestions);
        }

        [TestMethod]
        public void SelectSuggestsFunctions()
        {
            var sql = "SELECT ";

            var suggestions = _autocomplete.GetSuggestions(sql, sql.Length - 1).Select(s => s.Kind).Distinct().ToList();

            CollectionAssert.IsSubsetOf(new[] { AutocompleteItemKind.Function, AutocompleteItemKind.AggregateFunction }, suggestions);
        }

        [TestMethod]
        public void SuggestOptionSetValuesWhere()
        {
            var sql = "SELECT * FROM new_customentity WHERE new_optionsetvalue = ";

            var suggestions = _autocomplete.GetSuggestions(sql, sql.Length - 1).Select(s => s.Text).ToList();

            CollectionAssert.IsSubsetOf(new[] { "100001", "100002", "100003" }, suggestions);
        }

        [TestMethod]
        public void SuggestOptionSetValuesSet()
        {
            var sql = "UPDATE new_customentity SET new_optionsetvalue = ";

            var suggestions = _autocomplete.GetSuggestions(sql, sql.Length - 1).Select(s => s.Text).ToList();

            CollectionAssert.IsSubsetOf(new[] { "100001", "100002", "100003" }, suggestions);
        }

        [TestMethod]
        public void SuggestColumnsForInsertList1()
        {
            var sql = "INSERT INTO contact (f";

            var suggestions = _autocomplete.GetSuggestions(sql, sql.Length - 1).Select(s => s.Text).ToList();

            CollectionAssert.IsSubsetOf(new[] { "firstname" }, suggestions);
        }

        [TestMethod]
        public void SuggestColumnsForInsertList2()
        {
            var sql = "INSERT INTO contact (firstname, ";

            var suggestions = _autocomplete.GetSuggestions(sql, sql.Length - 1).Select(s => s.Text).ToList();

            CollectionAssert.IsSubsetOf(new[] { "lastname" }, suggestions);
        }

        [TestMethod]
        public void SuggestVariables()
        {
            var sql = @"
                DECLARE @i int
                DECLARE @x varchar

                SELECT * FROM account WHERE name = @";

            var suggestions = _autocomplete.GetSuggestions(sql, sql.Length - 1).Select(s => s.Text).ToList();

            CollectionAssert.IsSubsetOf(new[] { "@i", "@x", "@@ROWCOUNT", "@@IDENTITY", "@@SERVERNAME", "@@VERSION" }, suggestions);
        }

        [TestMethod]
        public void SuggestVariablesWithoutFrom()
        {
            var sql = @"
                DECLARE @i int
                DECLARE @x varchar

                SELECT ";

            var suggestions = _autocomplete.GetSuggestions(sql, sql.Length - 1).Select(s => s.Text).ToList();

            CollectionAssert.IsSubsetOf(new[] { "@i", "@x", "@@ROWCOUNT", "@@IDENTITY", "@@SERVERNAME", "@@VERSION" }, suggestions);
        }

        [TestMethod]
        public void TrailingComment()
        {
            // https://github.com/MarkMpn/Sql4Cds/issues/569
            var prefix = "SELECT * FROM a";
            var suffix = "\r\n-- comment";
            var sql = prefix + suffix;
            var suggestions = _autocomplete.GetSuggestions(sql, prefix.Length - 1).Where(s => s.Kind == AutocompleteItemKind.Table).Select(s => s.Text).ToList();

            CollectionAssert.AreEqual(new[] { "account", "audit" }, suggestions);
        }
    }
}
