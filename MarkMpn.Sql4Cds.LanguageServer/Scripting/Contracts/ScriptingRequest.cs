//
// Copyright (c) Microsoft. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.
//

#nullable disable

using MarkMpn.Sql4Cds.LanguageServer.QueryExecution.Contracts;
using Microsoft.VisualStudio.LanguageServer.Protocol;

namespace Microsoft.SqlTools.ServiceLayer.Scripting.Contracts
{
    /// <summary>
    /// Defines the scripting request type.
    /// </summary>
    static class ScriptingRequest
    {
        public const string MessageName = "scripting/script";

        public static readonly LspRequest<ScriptingParams, ScriptingResult> Type = new LspRequest<ScriptingParams, ScriptingResult>(MessageName);
    }
}