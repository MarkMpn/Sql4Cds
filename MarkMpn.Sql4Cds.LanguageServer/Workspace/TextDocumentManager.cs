using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Text;

namespace MarkMpn.Sql4Cds.LanguageServer.Workspace
{
    class TextDocumentManager
    {
        private ConcurrentDictionary<Uri, string> _contents;

        public TextDocumentManager()
        {
            _contents = new ConcurrentDictionary<Uri, string>();
        }

        public void SetContent(Uri documentUri, string content)
        {
            if (content == null)
                _contents.TryRemove(documentUri, out _);
            else
                _contents[documentUri] = content;
        }

        public string GetContent(Uri documentUri)
        {
            return _contents[documentUri];
        }
    }
}
