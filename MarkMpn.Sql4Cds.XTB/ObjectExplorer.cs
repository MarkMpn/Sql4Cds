using System;
using System.Collections.Generic;
using System.Drawing;
using System.Data;
using System.Linq;
using System.Windows.Forms;
using MarkMpn.Sql4Cds.Engine;
using McTools.Xrm.Connection;
using Microsoft.Xrm.Sdk.Messages;
using Microsoft.Xrm.Sdk.Metadata;
using XrmToolBox.Extensibility;
using Microsoft.Xrm.Sdk.Metadata.Query;
using Microsoft.Xrm.Tooling.Connector;
using System.Threading.Tasks;
using Microsoft.Xrm.Sdk.Query;
using Microsoft.Xrm.Sdk;

namespace MarkMpn.Sql4Cds.XTB
{
    partial class ObjectExplorer : WeifenLuo.WinFormsUI.Docking.DockContent
    {
        private readonly IDictionary<string, DataSource> _dataSources;
        private readonly Func<ConnectionDetail, string, SqlQueryControl> _newQuery;
        private readonly Action _connect;
        private Func<string> _scriptGenerator;

        class LoaderParam
        {
            public Func<TreeNode, TreeNode[]> Loader;
            public TreeNode Parent;
        }

        public ObjectExplorer(IDictionary<string, DataSource> dataSources, Action<WorkAsyncInfo> workAsync, Func<ConnectionDetail,string,SqlQueryControl> newQuery, Action connect)
        {
            InitializeComponent();

            _dataSources = dataSources;
            WorkAsync = workAsync;
            _newQuery = newQuery;
            _connect = connect;
        }

        public Action<WorkAsyncInfo> WorkAsync { get; }

        private ConnectionDetail GetService(TreeNode node)
        {
            while (node.Parent != null)
                node = node.Parent;

            var con = (ConnectionDetail)node.Tag;

            return con;
        }

        public ConnectionDetail SelectedConnection
        {
            get
            {
                if (treeView.SelectedNode == null)
                    return null;

                return GetService(treeView.SelectedNode);
            }
        }

        private void SetIcon(TreeNode node, string imageKey)
        {
            node.ImageKey = imageKey;
            node.StateImageKey = imageKey;
            node.SelectedImageKey = imageKey;
        }

        public IEnumerable<Image> GetImages()
        {
            return imageList.Images.OfType<Image>();
        }

        enum EntityType
        {
            Regular,
            Archive,
            RecycleBin
        }

        private TreeNode[] LoadEntities(TreeNode parent, EntityType entityType)
        {
            var connection = GetService(parent);
            var metadata = EntityCache.GetEntities(connection.MetadataCacheLoader, connection.ServiceClient);
            var recycleBinEntities = _dataSources[connection.ConnectionName].Metadata.RecycleBinEntities;

            return metadata
                .Where(e =>
                    entityType == EntityType.Regular ||
                    (entityType == EntityType.Archive && (e.IsArchivalEnabled == true || e.IsRetentionEnabled == true)) ||
                    (entityType == EntityType.RecycleBin && recycleBinEntities.Contains(e.LogicalName))
                )
                .OrderBy(e => e.LogicalName)
                .Select(e =>
                {
                    var node = new TreeNode(e.LogicalName);
                    node.Tag = e;
                    SetIcon(node, "Entity");
                    var attrsNode = node.Nodes.Add("Attributes");
                    SetIcon(attrsNode, "Folder");
                    AddVirtualChildNodes(attrsNode, LoadAttributes);

                    if (entityType != EntityType.Archive)
                    {
                        var relsNode = node.Nodes.Add("Relationships");
                        SetIcon(relsNode, "Folder");
                        AddVirtualChildNodes(relsNode, LoadRelationships);
                    }

                    switch (entityType)
                    {
                        case EntityType.Regular:
                            parent.Tag = "dbo";
                            break;

                        case EntityType.Archive:
                            parent.Tag = "archive";
                            break;

                        case EntityType.RecycleBin:
                            parent.Tag = "bin";
                            break;
                    }

                    node.ContextMenuStrip = tableContextMenuStrip;

                    return node;
                })
                .ToArray();
        }

        private TreeNode[] LoadMetadata(TreeNode parent)
        {
            var metadata = MetaMetadataCache.GetMetadata();

            return metadata
                .OrderBy(e => e.LogicalName)
                .Select(e =>
                {
                    var node = new TreeNode(e.LogicalName);
                    node.Tag = e;
                    SetIcon(node, "Entity");
                    var attrsNode = node.Nodes.Add("Attributes");
                    SetIcon(attrsNode, "Folder");
                    AddVirtualChildNodes(attrsNode, LoadAttributes);
                    var relsNode = node.Nodes.Add("Relationships");
                    SetIcon(relsNode, "Folder");
                    AddVirtualChildNodes(relsNode, LoadRelationships);
                    return node;
                })
                .ToArray();
        }

        public void AddConnection(ConnectionDetail con)
        {
            if (treeView.Nodes.Cast<TreeNode>().Any(n => n.Tag == con))
                return;

            var svc = con.ServiceClient;

            EntityCache.TryGetEntities(con.MetadataCacheLoader, svc, out _);

            var conNode = treeView.Nodes.Add(con.ConnectionName);
            conNode.Tag = con;
            conNode.ContextMenuStrip = serverContextMenuStrip;

            // If we have an environment highlight color, create a colorized version of the icon
            var iconKey = "Environment";

            if (con.EnvironmentHighlightingInfo?.Color != null)
            {
                iconKey = con.EnvironmentHighlightingInfo.ColorString;

                if (!treeView.ImageList.Images.ContainsKey(iconKey))
                {
                    var icon = new Bitmap(treeView.ImageList.Images["Environment"]);
                    IconColorizer.ApplyEnvironmentHighlightColor(icon, con.EnvironmentHighlightingInfo.Color.Value, new Point(7, 4), new Rectangle(0, 0, 16, 16));
                    treeView.ImageList.Images.Add(iconKey, icon);
                }
            }

            SetIcon(conNode, iconKey);

            AddConnectionChildNodes(con, svc, conNode);
        }

        private void AddConnectionChildNodes(ConnectionDetail con, CrmServiceClient svc, TreeNode conNode)
        {
            var entitiesNode = conNode.Nodes.Add("Entities");
            SetIcon(entitiesNode, "Folder");
            AddVirtualChildNodes(entitiesNode, parent => LoadEntities(parent, EntityType.Regular));

            if (new Uri(con.OrganizationServiceUrl).Host.EndsWith(".dynamics.com"))
            {
                var archivalNode = conNode.Nodes.Add("Long Term Retention");
                SetIcon(archivalNode, "Folder");
                AddVirtualChildNodes(archivalNode, parent => LoadEntities(parent, EntityType.Archive));
            }

            if (_dataSources[con.ConnectionName].Metadata.RecycleBinEntities != null)
            {
                var recycleBinNode = conNode.Nodes.Add("Recycle Bin");
                SetIcon(recycleBinNode, "Folder");
                AddVirtualChildNodes(recycleBinNode, parent => LoadEntities(parent, EntityType.RecycleBin));
            }

            var metadataNode = conNode.Nodes.Add("Metadata");
            SetIcon(metadataNode, "Folder");
            AddVirtualChildNodes(metadataNode, LoadMetadata);
            var programmabilityNode = conNode.Nodes.Add("Programmability");
            SetIcon(programmabilityNode, "Folder");
            var tvfNode = programmabilityNode.Nodes.Add("Table-valued Functions");
            SetIcon(tvfNode, "Folder");
            var sprocNode = programmabilityNode.Nodes.Add("Stored Procedures");
            SetIcon(sprocNode, "Folder");
            treeView.SelectedNode = conNode;

            AddVirtualChildNodes(tvfNode, parent => LoadMessages(parent, msg => msg.IsValidAsTableValuedFunction(), 25, functionContextMenuStrip));
            AddVirtualChildNodes(sprocNode, parent => LoadMessages(parent, msg => msg.IsValidAsStoredProcedure(), 26, procedureContextMenuStrip));
            
            if (new Uri(con.OrganizationServiceUrl).Host.EndsWith(".dynamics.com") &&
                new Version(con.OrganizationVersion) >= new Version("9.1.0.17437"))
            {
                var tsqlNode = conNode.Nodes.Add("TDS Endpoint");
                SetIcon(tsqlNode, "Loading");

                _ = Handle;
                _ = Task.Run(() =>
                {
                    var enabled = TDSEndpoint.IsEnabled(svc);

                    Invoke((Action)(() =>
                    {
                        if (enabled)
                        {
                            if (!String.IsNullOrEmpty(svc.CurrentAccessToken))
                            {
                                tsqlNode.ImageIndex = 21;
                                tsqlNode.SelectedImageIndex = 21;
                            }
                            else
                            {
                                tsqlNode.Text += " (Unavailable - OAuth authentication required)";
                                tsqlNode.ImageIndex = 22;
                                tsqlNode.SelectedImageIndex = 22;
                            }
                        }
                        else
                        {
                            tsqlNode.Text += " (Disabled)";
                            tsqlNode.ImageIndex = 20;
                            tsqlNode.SelectedImageIndex = 20;
                        }
                    }));
                });

                tsqlNode.ContextMenuStrip = tsqlContextMenuStrip;
            }

            conNode.Expand();
        }

        private TreeNode[] LoadMessages(TreeNode parent, Func<MarkMpn.Sql4Cds.Engine.Message,bool> predicate, int imageIndex, ContextMenuStrip menu)
        {
            var connection = GetService(parent);
            var dataSource = _dataSources[connection.ConnectionName];

            return dataSource.MessageCache.GetAllMessages(false)
                .Where(msg => predicate(msg))
                .OrderBy(msg => msg.Name)
                .Select(msg =>
                {
                    var node = new TreeNode(msg.Name);
                    node.Tag = msg;
                    node.ImageIndex = imageIndex;
                    node.SelectedImageIndex = imageIndex;
                    node.ContextMenuStrip = menu;
                    return node;
                })
                .ToArray();
        }

        private TreeNode[] LoadAttributes(TreeNode parent)
        {
            var logicalName = parent.Parent.Text;

            var metadata = (EntityMetadata)parent.Parent.Tag;
            var connection = GetService(parent);
            var dataSource = _dataSources[connection.ConnectionName];
            
            if (metadata.Attributes == null)
                typeof(EntityMetadata).GetProperty(nameof(EntityMetadata.Attributes)).SetValue(metadata, dataSource.Metadata[logicalName].Attributes?.ToArray());

            return metadata.Attributes
                .Where(a => a.AttributeOf == null)
                .SelectMany(a =>
                {
                    var node = new TreeNode(a.LogicalName);
                    node.Tag = a;
                    SetIcon(node, GetIconType(a));

                    var nodes = new List<TreeNode>();
                    nodes.Add(node);

                    foreach (var virtualAttr in a.GetVirtualAttributes(dataSource, false))
                    {
                        var virtualNode = new TreeNode(a.LogicalName + virtualAttr.Suffix);
                        virtualNode.Tag = a;
                        SetIcon(virtualNode, "Text");
                        nodes.Add(virtualNode);
                    }

                    return nodes;
                })
                .OrderBy(n => n.Text)
                .ToArray();
        }

        private TreeNode[] LoadRelationships(TreeNode parent)
        {
            var logicalName = parent.Parent.Text;

            var metadata = (EntityMetadata)parent.Parent.Tag;
            
            if (metadata.OneToManyRelationships == null)
            {
                metadata = ((RetrieveMetadataChangesResponse)GetService(parent).ServiceClient.Execute(new RetrieveMetadataChangesRequest
                {
                    Query = new EntityQueryExpression
                    {
                        Criteria = new MetadataFilterExpression
                        {
                            Conditions =
                            {
                                new MetadataConditionExpression(nameof(EntityMetadata.LogicalName), MetadataConditionOperator.Equals, metadata.LogicalName)
                            }
                        },
                        Properties = new MetadataPropertiesExpression
                        {
                            PropertyNames =
                            {
                                nameof(EntityMetadata.OneToManyRelationships),
                                nameof(EntityMetadata.ManyToOneRelationships),
                                nameof(EntityMetadata.ManyToManyRelationships)
                            }
                        },
                        RelationshipQuery = new RelationshipQueryExpression
                        {
                            Properties = new MetadataPropertiesExpression
                            {
                                PropertyNames =
                                {
                                    nameof(OneToManyRelationshipMetadata.SchemaName),
                                    nameof(OneToManyRelationshipMetadata.ReferencingEntity),
                                    nameof(OneToManyRelationshipMetadata.ReferencingAttribute),
                                    nameof(OneToManyRelationshipMetadata.ReferencedEntity),
                                    nameof(OneToManyRelationshipMetadata.ReferencedAttribute),
                                    nameof(ManyToManyRelationshipMetadata.Entity1LogicalName),
                                    nameof(ManyToManyRelationshipMetadata.Entity2LogicalName),
                                    nameof(ManyToManyRelationshipMetadata.IntersectEntityName),
                                    nameof(ManyToManyRelationshipMetadata.Entity1IntersectAttribute),
                                    nameof(ManyToManyRelationshipMetadata.Entity2IntersectAttribute)
                                }
                            }
                        }
                    }
                })).EntityMetadata[0];
            }

            return metadata.OneToManyRelationships.Select(r =>
                {
                    var node = new TreeNode(r.SchemaName);
                    node.Tag = r;
                    SetIcon(node, "OneToMany");
                    return node;
                })
                .Union(metadata.ManyToOneRelationships.Select(r =>
                {
                    var node = new TreeNode(r.SchemaName);
                    node.Tag = r;
                    SetIcon(node, "ManyToOne");
                    return node;
                }))
                .Union(metadata.ManyToManyRelationships.Select(r =>
                {
                    var node = new TreeNode(r.SchemaName);
                    node.Tag = r;
                    SetIcon(node, "ManyToMany");
                    return node;
                }))
                .OrderBy(node => node.Text)
                .ToArray();
        }

        private string GetIconType(AttributeMetadata a)
        {
            switch (a.AttributeType.Value)
            {
                case AttributeTypeCode.BigInt:
                case AttributeTypeCode.Integer:
                    return "Integer";

                case AttributeTypeCode.Boolean:
                case AttributeTypeCode.Picklist:
                case AttributeTypeCode.State:
                case AttributeTypeCode.Status:
                    return "OptionSet";

                case AttributeTypeCode.Customer:
                case AttributeTypeCode.Owner:
                case AttributeTypeCode.PartyList:
                    return "Owner";

                case AttributeTypeCode.DateTime:
                    return "DateTime";

                case AttributeTypeCode.Decimal:
                    return "Decimal";

                case AttributeTypeCode.Double:
                    return "Double";

                case AttributeTypeCode.Lookup:
                    return "Lookup";

                case AttributeTypeCode.Memo:
                    return "Multiline";

                case AttributeTypeCode.Money:
                    return "Currency";

                case AttributeTypeCode.String:
                case AttributeTypeCode.Virtual:
                    return "Text";

                case AttributeTypeCode.Uniqueidentifier:
                    return "UniqueIdentifier";

                default:
                    return null;
            }
        }

        private void AddVirtualChildNodes(TreeNode node, Func<TreeNode, TreeNode[]> loader)
        {
            var child = node.Nodes.Add("Loading...");
            child.ForeColor = SystemColors.HotTrack;
            SetIcon(child, "Loading");
            node.Collapse();
            child.Tag = loader;
        }

        private void LoadChildNodes(LoaderParam loader)
        {
            WorkAsync(new WorkAsyncInfo
            {
                Message = "Loading...",
                Work = (worker, args) =>
                {
                    args.Result = loader.Loader(loader.Parent);
                },
                PostWorkCallBack = (args) =>
                {
                    if (args.Error != null)
                    {
                        MessageBox.Show(args.Error.ToString(), "Error", MessageBoxButtons.OK, MessageBoxIcon.Error);
                    }
                    var result = args.Result as TreeNode[];
                    if (result != null)
                    {
                        loader.Parent.TreeView.BeginUpdate();

                        foreach (var child in result)
                            loader.Parent.Nodes.Add(child);

                        loader.Parent.Nodes.RemoveAt(0);

                        loader.Parent.TreeView.EndUpdate();
                    }
                }
            });
        }

        private void treeView_BeforeExpand(object sender, TreeViewCancelEventArgs e)
        {
            if (e.Action.HasFlag(TreeViewAction.Expand) && e.Node.Nodes.Count == 1 && e.Node.Nodes[0].Tag is Func<TreeNode, TreeNode[]> loader)
            {
                LoadChildNodes(new LoaderParam { Loader = loader, Parent = e.Node });
            }
        }

        private void treeView_NodeMouseDoubleClick(object sender, TreeNodeMouseClickEventArgs e)
        {
            if (!(e.Node.Tag is EntityMetadata || e.Node.Tag is AttributeMetadata || e.Node.Tag is RelationshipMetadataBase))
                return;

            if (DockPanel.ActiveDocument == null)
                return;

            var query = (SqlQueryControl)DockPanel.ActiveDocument;

            if (e.Node.Tag is OneToManyRelationshipMetadata oneToMany)
            {
                var join = $@"
{oneToMany.ReferencingEntity}
INNER JOIN {oneToMany.ReferencedEntity}
    ON {oneToMany.ReferencingEntity.Split('.').Last()}.{oneToMany.ReferencingAttribute} = {oneToMany.ReferencedEntity.Split('.').Last()}.{oneToMany.ReferencedAttribute}";

                query.InsertText(join, false);
            }
            else if (e.Node.Tag is ManyToManyRelationshipMetadata manyToMany)
            {
                var con = GetService(e.Node);
                var entities = ((RetrieveMetadataChangesResponse)con.ServiceClient.Execute(new RetrieveMetadataChangesRequest
                {
                    Query = new EntityQueryExpression
                    {
                        Criteria = new MetadataFilterExpression
                        {
                            Conditions =
                            {
                                new MetadataConditionExpression(nameof(EntityMetadata.LogicalName), MetadataConditionOperator.In, new[] { manyToMany.Entity1LogicalName, manyToMany.Entity2LogicalName })
                            }
                        },
                        Properties = new MetadataPropertiesExpression
                        {
                            PropertyNames =
                            {
                                nameof(EntityMetadata.LogicalName),
                                nameof(EntityMetadata.PrimaryIdAttribute)
                            }
                        }
                    }
                })).EntityMetadata;
                var entity1 = entities.Single(entity => entity.LogicalName == manyToMany.Entity1LogicalName);
                var entity2 = entities.Single(entity => entity.LogicalName == manyToMany.Entity2LogicalName);

                var join = $@"
{manyToMany.Entity1LogicalName}
INNER JOIN {manyToMany.IntersectEntityName}
    ON {manyToMany.Entity1LogicalName}.{entity1.PrimaryIdAttribute} = {manyToMany.IntersectEntityName}.{manyToMany.Entity1IntersectAttribute}
INNER JOIN {manyToMany.Entity2LogicalName}
    ON {manyToMany.Entity2LogicalName}.{entity2.PrimaryIdAttribute} = {manyToMany.IntersectEntityName}.{manyToMany.Entity2IntersectAttribute}";

                query.InsertText(join, false);
            }
            else if (e.Node.Tag is EntityMetadata)
            {
                // Use schema name when adding table to ensure we use live or retained data as appropriate
                query.InsertText((string)e.Node.Parent.Tag + "." + e.Node.Text, false);
            }
            else
            {
                query.InsertText(e.Node.Text, false);
            }
        }

        private void contextMenuStrip_Opening(object sender, System.ComponentModel.CancelEventArgs e)
        {
            enableTSQLToolStripMenuItem.Enabled = treeView.SelectedNode.ImageIndex == 20;
            disableTSQLToolStripMenuItem.Enabled = treeView.SelectedNode.ImageIndex != 20;
        }

        private void enableTSQLToolStripMenuItem_Click(object sender, EventArgs e)
        {
            var con = GetService(treeView.SelectedNode);
            var node = treeView.SelectedNode;

            WorkAsync(new WorkAsyncInfo
            {
                Message = "Enabling...",
                Work = (worker, args) =>
                {
                    TDSEndpoint.Enable(con.ServiceClient);
                },
                PostWorkCallBack = (args) =>
                {
                    if (args.Error != null)
                    {
                        MessageBox.Show("Error enabling TDS Endpoint:\r\n\r\n" + args.Error.Message, "Error", MessageBoxButtons.OK, MessageBoxIcon.Error);
                        return;
                    }

                    node.Text = "TDS Endpoint";

                    if (!String.IsNullOrEmpty(con.ServiceClient.CurrentAccessToken))
                    {
                        node.ImageIndex = 21;
                        node.SelectedImageIndex = 21;
                    }
                    else
                    {
                        node.ImageIndex = 21;
                        node.SelectedImageIndex = 21;
                        node.Text += " (Unavailable - OAuth authentication required)";
                    }
                }
            });
        }

        private void disableTSQLToolStripMenuItem_Click(object sender, EventArgs e)
        {
            var con = GetService(treeView.SelectedNode);
            var node = treeView.SelectedNode;

            WorkAsync(new WorkAsyncInfo
            {
                Message = "Disabling...",
                Work = (worker, args) =>
                {
                    TDSEndpoint.Disable(con.ServiceClient);
                },
                PostWorkCallBack = (args) =>
                {
                    if (args.Error != null)
                    {
                        MessageBox.Show("Error disabling TDS Endpoint:\r\n\r\n" + args.Error.Message, "Error", MessageBoxButtons.OK, MessageBoxIcon.Error);
                        return;
                    }

                    node.Text = "TDS Endpoint (Disabled)";
                    node.ImageIndex = 20;
                    node.SelectedImageIndex = 20;
                }
            });
        }

        private void treeView_NodeMouseClick(object sender, TreeNodeMouseClickEventArgs e)
        {
            treeView.SelectedNode = e.Node;
        }

        private void newQueryToolStripMenuItem_Click(object sender, EventArgs e)
        {
            var con = GetService(treeView.SelectedNode);
            _newQuery(con, string.Empty);
        }

        private void disconnectToolStripMenuItem_Click(object sender, EventArgs e)
        {
            var node = treeView.SelectedNode;

            while (node.Parent != null)
                node = node.Parent;

            node.Remove();

            tsbDisconnect.Enabled = treeView.SelectedNode != null;
        }

        private void serverContextMenuStrip_Opening(object sender, System.ComponentModel.CancelEventArgs e)
        {
            var con = GetService(treeView.SelectedNode);

            switch (con.MetadataCacheLoader.Status)
            {
                case TaskStatus.RanToCompletion:
                    refreshToolStripMenuItem.Enabled = con.MetadataCacheLoader.Result != null;
                    break;

                case TaskStatus.Faulted:
                    refreshToolStripMenuItem.Enabled = true;
                    break;

                default:
                    refreshToolStripMenuItem.Enabled = false;
                    break;
            }
        }

        private void refreshToolStripMenuItem_Click(object sender, EventArgs e)
        {
            var con = GetService(treeView.SelectedNode);
            var node = treeView.SelectedNode;
            while (node.Parent != null)
                node = node.Parent;

            WorkAsync(new WorkAsyncInfo
            {
                Message = "Refreshing metadata...",
                Work = (worker, args) =>
                {
                    con.UpdateMetadataCache(con.MetadataCacheLoader.IsFaulted).ConfigureAwait(false).GetAwaiter().GetResult();
                },
                PostWorkCallBack = (args) =>
                {
                    if (args.Error != null)
                    {
                        MessageBox.Show("Error refreshing metadata cache:\r\n\r\n" + args.Error.Message, "Error", MessageBoxButtons.OK, MessageBoxIcon.Error);
                        return;
                    }

                    node.Nodes.Clear();
                    AddConnectionChildNodes(con, con.ServiceClient, node);
                }
            });
        }

        private void tsbConnect_Click(object sender, EventArgs e)
        {
            _connect();
        }

        private void treeView_AfterSelect(object sender, TreeViewEventArgs e)
        {
            tsbDisconnect.Enabled = treeView.SelectedNode != null;
        }

        private void tableContextMenuStrip_Opening(object sender, System.ComponentModel.CancelEventArgs e)
        {
            executeToToolStripMenuItem.Enabled = false;

            var entity = (EntityMetadata)treeView.SelectedNode.Tag;
            var schema = (string)treeView.SelectedNode.Parent.Tag;
            var connection = GetService(treeView.SelectedNode);
            var dataSource = _dataSources[connection.ConnectionName];
            selectTop1000RowsToolStripMenuItem.Tag = (Func<string>)(() => ScriptGenerator.GenerateSelectQuery(schema, dataSource.Metadata[entity.LogicalName], 1000, dataSource, Settings.Instance.ColumnOrdering));
            selectToToolStripMenuItem.Tag = (Func<string>)(() => ScriptGenerator.GenerateSelectQuery(schema, dataSource.Metadata[entity.LogicalName], null, dataSource, Settings.Instance.ColumnOrdering));
            insertToToolStripMenuItem.Tag = (Func<string>)(() => ScriptGenerator.GenerateInsertQuery(schema, dataSource.Metadata[entity.LogicalName], dataSource, Settings.Instance.ColumnOrdering));
            updateToToolStripMenuItem.Tag = (Func<string>)(() => ScriptGenerator.GenerateUpdateQuery(schema, dataSource.Metadata[entity.LogicalName], dataSource, Settings.Instance.ColumnOrdering));
            deleteToToolStripMenuItem.Tag = (Func<string>)(() => ScriptGenerator.GenerateDeleteQuery(schema, entity.LogicalName));

            switch (schema)
            {
                case "dbo":
                    selectToToolStripMenuItem.Enabled = true;
                    insertToToolStripMenuItem.Enabled = true;
                    updateToToolStripMenuItem.Enabled = true;
                    deleteToToolStripMenuItem.Enabled = true;
                    return;
                case "metadata":
                    selectToToolStripMenuItem.Enabled = true;
                    insertToToolStripMenuItem.Enabled = false;
                    updateToToolStripMenuItem.Enabled = false;
                    deleteToToolStripMenuItem.Enabled = false;
                    return;
                case "archive":
                    selectToToolStripMenuItem.Enabled = true;
                    insertToToolStripMenuItem.Enabled = false;
                    updateToToolStripMenuItem.Enabled = false;
                    deleteToToolStripMenuItem.Enabled = false;
                    return;
                case "bin":
                    selectToToolStripMenuItem.Enabled = true;
                    insertToToolStripMenuItem.Enabled = false;
                    updateToToolStripMenuItem.Enabled = false;
                    deleteToToolStripMenuItem.Enabled = true;
                    return;
            }
        }

        private void functionContextMenuStrip_Opening(object sender, System.ComponentModel.CancelEventArgs e)
        {
            var tvf = (Engine.Message)treeView.SelectedNode.Tag;
            var connection = GetService(treeView.SelectedNode);
            var dataSource = _dataSources[connection.ConnectionName];
            
            selectToToolStripMenuItem.Tag = (Func<string>)(() => ScriptGenerator.GenerateSelectQuery(tvf, dataSource, Settings.Instance.ColumnOrdering));

            selectToToolStripMenuItem.Enabled = true;
            insertToToolStripMenuItem.Enabled = false;
            updateToToolStripMenuItem.Enabled = false;
            deleteToToolStripMenuItem.Enabled = false;
            executeToToolStripMenuItem.Enabled = false;
        }

        private void procedureContextMenuStrip_Opening(object sender, System.ComponentModel.CancelEventArgs e)
        {
            var sproc = (Engine.Message)treeView.SelectedNode.Tag;
            var connection = GetService(treeView.SelectedNode);
            var dataSource = _dataSources[connection.ConnectionName];

            executeToToolStripMenuItem.Tag = (Func<string>)(() => ScriptGenerator.GenerateExecuteQuery(sproc, dataSource, Settings.Instance.ColumnOrdering));

            selectToToolStripMenuItem.Enabled = false;
            insertToToolStripMenuItem.Enabled = false;
            updateToToolStripMenuItem.Enabled = false;
            deleteToToolStripMenuItem.Enabled = false;
            executeToToolStripMenuItem.Enabled = true;
        }

        private void scriptTableAsTargetsContextMenuStripOpening(object sender, EventArgs e)
        {
            var menuItem = (ToolStripMenuItem)sender;
            _scriptGenerator = (Func<string>)menuItem.Tag;
        }

        private void newQueryEditorWindowToolStripMenuItem_Click(object sender, EventArgs e)
        {
            var script = _scriptGenerator();
            _newQuery(GetService(treeView.SelectedNode), script);
        }

        private void fileToolStripMenuItem_Click(object sender, EventArgs e)
        {
            using (var dialog = new SaveFileDialog())
            {
                dialog.Filter = "SQL Script (*.sql)|*.sql";

                if (dialog.ShowDialog() == DialogResult.OK)
                {
                    var script = _scriptGenerator();
                    System.IO.File.WriteAllText(dialog.FileName, script);
                }
            }
        }

        private void clipboardToolStripMenuItem_Click(object sender, EventArgs e)
        {
            var script = _scriptGenerator();
            Clipboard.SetText(script);
        }

        private void selectTop1000RowsToolStripMenuItem_Click(object sender, EventArgs e)
        {
            var scriptGenerator = (Func<string>)selectTop1000RowsToolStripMenuItem.Tag;
            var script = scriptGenerator();
            var window = _newQuery(GetService(treeView.SelectedNode), script);
            window.Execute(true, Settings.Instance.IncludeFetchXml, ResultType.Grid);
        }
    }
}
