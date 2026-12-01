using Microsoft.Xrm.Sdk.Messages;
using Microsoft.Xrm.Sdk.Metadata;
using Microsoft.Xrm.Sdk;
using FakeXrmEasy.Abstractions.FakeMessageExecutors;
using FakeXrmEasy.Abstractions;

namespace MarkMpn.Sql4Cds.TestsBase.NetCore
{
    class RetrieveAllOptionSetsHandler : IFakeMessageExecutor
    {
        public bool CanExecute(OrganizationRequest request)
        {
            return request is RetrieveAllOptionSetsRequest;
        }

        public OrganizationResponse Execute(OrganizationRequest request, IXrmFakedContext ctx)
        {
            var labels = new[]
            {
                new LocalizedLabel("TestGlobalOptionSet", 1033) { MetadataId = Guid.NewGuid() },
                new LocalizedLabel("TranslatedDisplayName-Test", 9999) { MetadataId = Guid.NewGuid() },
                new LocalizedLabel("FooGlobalOptionSet", 1033) { MetadataId = Guid.NewGuid() },
                new LocalizedLabel("TranslatedDisplayName-Foo", 9999) { MetadataId = Guid.NewGuid() },
                new LocalizedLabel("BarGlobalOptionSet", 1033) { MetadataId = Guid.NewGuid() },
                new LocalizedLabel("TranslatedDisplayName-Bar", 9999) { MetadataId = Guid.NewGuid() },
                new LocalizedLabel("Value1", 1033) { MetadataId = Guid.NewGuid() },
                new LocalizedLabel("Value2", 1033) { MetadataId = Guid.NewGuid() }
            };

            return new RetrieveAllOptionSetsResponse
            {
                Results = new ParameterCollection
                {
                    ["OptionSetMetadata"] = new OptionSetMetadataBase[]
                    {
                        CreateOptionSet("test", labels, 0),
                        CreateOptionSet("foo", labels, 2),
                        CreateOptionSet("bar", labels, 4)
                    }
                }
            };
        }

        private OptionSetMetadata CreateOptionSet(string name, LocalizedLabel[] labels, int labelIndex)
        {
            return new OptionSetMetadata(new OptionMetadataCollection(new[]
            {
                new OptionMetadata(1) { MetadataId = Guid.NewGuid(), Label = new Label { UserLocalizedLabel = labels[6] } },
                new OptionMetadata(2) { MetadataId = Guid.NewGuid(), Label = new Label { UserLocalizedLabel = labels[7] } }
            }))
            {
                MetadataId = Guid.NewGuid(),
                Name = name,
                DisplayName = new Label(
                    labels[labelIndex],
                    new[]
                    {
                        labels[labelIndex],
                        labels[labelIndex + 1]
                    })
            };
        }

        public Type GetResponsibleRequestType()
        {
            return typeof(RetrieveAllOptionSetsRequest);
        }
    }
}
