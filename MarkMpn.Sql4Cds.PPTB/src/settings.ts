/** User settings, including query options passed to the language server. */
export interface Sql4CdsSettings {
    useTdsEndpoint: boolean;
    blockDeleteWithoutWhere: boolean;
    blockUpdateWithoutWhere: boolean;
    useBulkDelete: boolean;
    batchSize: number;
    maxDegreeOfParallelism: number;
    useLocalTimeZone: boolean;
    bypassCustomPlugins: boolean;
    quotedIdentifiers: boolean;
    deleteWarnThreshold: number;
    updateWarnThreshold: number;
    insertWarnThreshold: number;
    selectLimit: number;
    maxRetrievesPerQuery: number;
    localFormatDates: boolean;
    autoSizeColumns: boolean;
    useSchemaColumnOrdering: boolean;
    rememberSession: boolean;
    rememberSessionConnections: boolean;
    enableTelemetry: boolean;
    includeDetailedErrorTelemetry: boolean;
    showMessageLineNumbers: boolean;
    objectExplorerPinned: boolean;
    propertiesPinned: boolean;
    includeActualPlan: boolean;
    /** Shows results as fixed-width text in the Messages tab rather than in a grid. Remembers the most recent choice. */
    resultsToText: boolean;
}

export const defaultSettings: Sql4CdsSettings = {
    useTdsEndpoint: false,
    blockDeleteWithoutWhere: true,
    blockUpdateWithoutWhere: true,
    useBulkDelete: false,
    batchSize: 100,
    maxDegreeOfParallelism: 0,
    useLocalTimeZone: false,
    bypassCustomPlugins: false,
    quotedIdentifiers: false,
    deleteWarnThreshold: 0,
    updateWarnThreshold: 0,
    insertWarnThreshold: 1,
    selectLimit: 0,
    maxRetrievesPerQuery: 100,
    localFormatDates: false,
    autoSizeColumns: true,
    useSchemaColumnOrdering: false,
    rememberSession: true,
    rememberSessionConnections: true,
    enableTelemetry: true,
    includeDetailedErrorTelemetry: false,
    showMessageLineNumbers: false,
    objectExplorerPinned: true,
    propertiesPinned: false,
    includeActualPlan: false,
    resultsToText: false,
};

interface SettingDescriptor {
    key: keyof Sql4CdsSettings;
    group: "Query Execution" | "Safety Limits" | "Editor" | "Results";
    label: string;
    description: string;
    min?: number;
    /** Settings that rely on direct access to Dataverse and can't be proxied through PPTB */
    unsupported?: boolean;
}

const settingDescriptors: SettingDescriptor[] = [
    { group: "Query Execution", key: "quotedIdentifiers", label: "Quoted Identifiers", description: "Treats double-quoted strings as identifiers rather than string literals" },
    { group: "Query Execution", key: "batchSize", label: "Insert/Update/Delete records in batches of", description: "Number of records to modify in each request", min: 1 },
    { group: "Query Execution", key: "maxDegreeOfParallelism", label: "Use up to", description: "Worker threads (0 = Dataverse recommendation, or 1 until a recommendation is received)", min: 0 },
    { group: "Query Execution", key: "useBulkDelete", label: "Use bulk delete operations", description: "Submit eligible DELETE queries as asynchronous Dataverse bulk delete jobs" },
    { group: "Query Execution", key: "bypassCustomPlugins", label: "Bypass custom plugins", description: "Bypasses custom plugin logic when modifying data" },
    { group: "Query Execution", key: "useTdsEndpoint", label: "Use TDS Endpoint where possible (Preview)", description: "Not available in Power Platform ToolBox", unsupported: true },
    { group: "Query Execution", key: "useLocalTimeZone", label: "Use local time zone", description: "Shows and accepts date/time values in your local time zone rather than UTC" },
    { group: "Query Execution", key: "useSchemaColumnOrdering", label: "Use schema column ordering", description: "Orders columns by schema position rather than alphabetically" },
    { group: "Safety Limits", key: "selectLimit", label: "Limit results to", description: "Maximum number of records to retrieve for a SELECT query (0 = unlimited)", min: 0 },
    { group: "Safety Limits", key: "maxRetrievesPerQuery", label: "Stop query execution after", description: "Maximum number of retrievals per query (0 = unlimited)", min: 0 },
    { group: "Safety Limits", key: "insertWarnThreshold", label: "Warn when inserting more than", description: "Ask for confirmation before inserting more than this number of records", min: 0 },
    { group: "Safety Limits", key: "updateWarnThreshold", label: "Warn when updating more than", description: "Ask for confirmation before updating more than this number of records", min: 0 },
    { group: "Safety Limits", key: "blockUpdateWithoutWhere", label: "Prevent UPDATE without WHERE", description: "Prevents UPDATE statements from running unless they include a WHERE clause" },
    { group: "Safety Limits", key: "deleteWarnThreshold", label: "Warn when deleting more than", description: "Ask for confirmation before deleting more than this number of records", min: 0 },
    { group: "Safety Limits", key: "blockDeleteWithoutWhere", label: "Prevent DELETE without WHERE", description: "Prevents DELETE statements from running unless they include a WHERE clause" },
    { group: "Editor", key: "rememberSession", label: "Remember session details", description: "Saves your open query tabs, including any unsaved changes, and reopens them the next time the tool starts" },
    { group: "Editor", key: "rememberSessionConnections", label: "Reopen sessions with the original connection", description: "Reconnects each reopened query tab to the connection it was using in the previous session" },
    { group: "Editor", key: "enableTelemetry", label: "Send basic usage and error telemetry", description: "Sends basic usage and error telemetry to the SQL 4 CDS maintainer through Microsoft Application Insights. Excludes SQL text, result data and connection details. Disable to stop all SQL 4 CDS telemetry without restarting." },
    { group: "Editor", key: "includeDetailedErrorTelemetry", label: "Include full SQL query and error messages in error telemetry reports", description: "When usage telemetry is enabled, sends SQL query text and full exception details, including stack traces, to Microsoft Application Insights. These details may contain sensitive data. Applies to existing connections without restarting." },
    { group: "Results", key: "autoSizeColumns", label: "Auto-size columns to fit data", description: "Automatically sizes columns in new result grids to fit their data" },
    { group: "Results", key: "localFormatDates", label: "Show date/time values in local format", description: "Formats date/time values using your local formatting preferences" },
    { group: "Results", key: "showMessageLineNumbers", label: "Show line numbers in Messages tab", description: "Shows sequential line numbers next to each message in the Messages tab" },
];

const SETTINGS_KEY = "settings";

export async function loadSettings(): Promise<Sql4CdsSettings> {
    try {
        const stored = (await window.toolboxAPI.settings.get(SETTINGS_KEY)) as Partial<Sql4CdsSettings> | undefined;
        return sanitize({ ...defaultSettings, ...(stored ?? {}) });
    } catch {
        return { ...defaultSettings };
    }
}

export async function saveSettings(settings: Sql4CdsSettings): Promise<void> {
    await window.toolboxAPI.settings.set(SETTINGS_KEY, settings);
}

/** Forces settings that can't be supported when running through PPTB back to their defaults */
function sanitize(settings: Sql4CdsSettings): Sql4CdsSettings {
    if (typeof settings.enableTelemetry !== "boolean") settings.enableTelemetry = defaultSettings.enableTelemetry;
    if (typeof settings.includeDetailedErrorTelemetry !== "boolean") settings.includeDetailedErrorTelemetry = defaultSettings.includeDetailedErrorTelemetry;
    if (typeof settings.rememberSession !== "boolean") settings.rememberSession = defaultSettings.rememberSession;
    if (typeof settings.rememberSessionConnections !== "boolean") settings.rememberSessionConnections = defaultSettings.rememberSessionConnections;
    if (typeof settings.objectExplorerPinned !== "boolean") settings.objectExplorerPinned = defaultSettings.objectExplorerPinned;
    if (typeof settings.propertiesPinned !== "boolean") settings.propertiesPinned = defaultSettings.propertiesPinned;
    if (typeof settings.includeActualPlan !== "boolean") settings.includeActualPlan = defaultSettings.includeActualPlan;
    if (typeof settings.resultsToText !== "boolean") settings.resultsToText = defaultSettings.resultsToText;
    if (typeof settings.showMessageLineNumbers !== "boolean") settings.showMessageLineNumbers = defaultSettings.showMessageLineNumbers;
    if (typeof settings.autoSizeColumns !== "boolean") settings.autoSizeColumns = defaultSettings.autoSizeColumns;
    for (const descriptor of settingDescriptors) {
        if (descriptor.unsupported) {
            (settings as unknown as Record<string, unknown>)[descriptor.key] = defaultSettings[descriptor.key];
        }
    }
    return settings;
}

/** Shows the settings dialog. Resolves with the updated settings, or null if the dialog was cancelled. */
export function showSettingsDialog(current: Sql4CdsSettings): Promise<Sql4CdsSettings | null> {
    return new Promise((resolve) => {
        const dialog = document.createElement("dialog");
        dialog.className = "settings-dialog";

        const form = document.createElement("form");
        form.method = "dialog";

        const title = document.createElement("h2");
        title.textContent = "SQL 4 CDS Settings";
        form.appendChild(title);

        const groups = ["Query Execution", "Safety Limits", "Editor", "Results"] as const;
        const tabs = document.createElement("div");
        tabs.className = "settings-tabs";
        tabs.setAttribute("role", "tablist");
        tabs.setAttribute("aria-label", "Settings categories");
        form.appendChild(tabs);
        const panels = new Map<string, HTMLDivElement>();
        const tabButtons: HTMLButtonElement[] = [];
        const selectTab = (selected: number, focus = false) => {
            tabButtons.forEach((button, index) => {
                button.setAttribute("aria-selected", String(index === selected));
                button.tabIndex = index === selected ? 0 : -1;
                panels.get(groups[index])!.hidden = index !== selected;
            });
            if (focus) tabButtons[selected].focus();
        };
        groups.forEach((group, index) => {
            const tab = document.createElement("button");
            tab.type = "button";
            tab.id = `settings-tab-${index}`;
            tab.textContent = group;
            tab.setAttribute("role", "tab");
            tab.setAttribute("aria-controls", `settings-panel-${index}`);
            tab.addEventListener("click", () => selectTab(index));
            tab.addEventListener("keydown", (event) => {
                let next = index;
                if (event.key === "ArrowRight") next = (index + 1) % groups.length;
                else if (event.key === "ArrowLeft") next = (index + groups.length - 1) % groups.length;
                else if (event.key === "Home") next = 0;
                else if (event.key === "End") next = groups.length - 1;
                else return;
                event.preventDefault();
                selectTab(next, true);
            });
            tabs.appendChild(tab);
            tabButtons.push(tab);

            const panel = document.createElement("div");
            panel.className = "settings-list";
            panel.id = `settings-panel-${index}`;
            panel.setAttribute("role", "tabpanel");
            panel.setAttribute("aria-labelledby", tab.id);
            panels.set(group, panel);
            form.appendChild(panel);
        });
        selectTab(0);
        const inputs = new Map<keyof Sql4CdsSettings, HTMLInputElement>();

        for (const descriptor of settingDescriptors) {
            const value = current[descriptor.key];
            const row = document.createElement("label");
            row.className = "setting-row";
            row.title = descriptor.description;

            const input = document.createElement("input");
            if (typeof value === "boolean") {
                input.type = "checkbox";
                input.checked = value;
            } else {
                input.type = "number";
                input.value = String(value);
                if (descriptor.min !== undefined) input.min = String(descriptor.min);
            }
            input.disabled = !!descriptor.unsupported;
            inputs.set(descriptor.key, input);

            const text = document.createElement("span");
            text.className = "setting-label";
            text.textContent = descriptor.label;

            const help = document.createElement("small");
            help.textContent = descriptor.description;
            text.appendChild(help);

            if (input.type === "checkbox") {
                row.append(input, text);
            } else {
                row.append(text, input);
            }
            panels.get(descriptor.group)!.appendChild(row);
        }

        const buttons = document.createElement("div");
        buttons.className = "dialog-buttons";

        const reset = document.createElement("button");
        reset.type = "button";
        reset.textContent = "Reset to defaults";
        reset.addEventListener("click", () => {
            for (const [key, input] of inputs) {
                const value = defaultSettings[key];
                if (typeof value === "boolean") input.checked = value;
                else input.value = String(value);
            }
        });

        const cancel = document.createElement("button");
        cancel.value = "cancel";
        cancel.textContent = "Cancel";

        const ok = document.createElement("button");
        ok.value = "ok";
        ok.className = "primary";
        ok.textContent = "Save";

        buttons.append(reset, cancel, ok);
        form.appendChild(buttons);
        dialog.appendChild(form);
        document.body.appendChild(dialog);

        dialog.addEventListener("close", () => {
            dialog.remove();

            if (dialog.returnValue !== "ok") {
                resolve(null);
                return;
            }

            const updated: Record<string, unknown> = { ...current };
            for (const [key, input] of inputs) {
                if (typeof defaultSettings[key] === "boolean") {
                    updated[key] = input.checked;
                } else {
                    const parsed = Number.parseInt(input.value, 10);
                    updated[key] = Number.isFinite(parsed) ? parsed : defaultSettings[key];
                }
            }
            resolve(sanitize(updated as unknown as Sql4CdsSettings));
        });

        dialog.showModal();
    });
}
