const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");
const { test } = require("node:test");
const ts = require("typescript");

function fixture(stored) {
    const elements = [];
    const saved = [];
    const document = {
        body: { appendChild() {} },
        createElement(tag) {
            const element = {
                tag, children: [], events: {},
                append(...children) { this.children.push(...children); },
                appendChild(child) { this.children.push(child); },
                addEventListener(name, handler) { this.events[name] = handler; },
                setAttribute(name, value) { this[name] = value; },
                focus() { this.focused = true; },
                remove() {},
                showModal() {},
            };
            elements.push(element);
            return element;
        },
    };
    const module = { exports: {} };
    const filename = path.resolve(__dirname, "..", "src", "settings.ts");
    const code = ts.transpileModule(fs.readFileSync(filename, "utf8"), {
        compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022 },
    }).outputText;
    vm.runInNewContext(code, {
        module, exports: module.exports, document,
        window: { toolboxAPI: { settings: {
            get: async () => stored,
            set: async (key, value) => saved.push({ key, value }),
        } } },
    }, { filename });
    return { settings: module.exports, elements, saved };
}

test("basic telemetry defaults on and preserves an explicit opt-out in PPTB and VS Code", async () => {
    for (const stored of [undefined, {}, { enableTelemetry: "false" }]) {
        const { settings } = fixture(stored);
        assert.equal((await settings.loadSettings()).enableTelemetry, true);
    }
    for (const enabled of [false, true]) {
        const { settings } = fixture({ enableTelemetry: enabled });
        assert.equal((await settings.loadSettings()).enableTelemetry, enabled);
    }
    const manifest = JSON.parse(fs.readFileSync(path.resolve(__dirname, "..", "..", "VSCodeExtension", "package.json"), "utf8"));
    const setting = manifest.contributes.configuration.properties["SQL4CDS.enableTelemetry"];
    assert.equal(setting.type, "boolean");
    assert.equal(setting.default, true);
    assert.equal(setting.scope, "application");
});

test("usage telemetry opt-out can be saved and reset in the settings dialog", async () => {
    const { settings, elements, saved } = fixture();
    const result = settings.showSettingsDialog({ ...settings.defaultSettings });
    const label = elements.find(element => element.className === "setting-label" && element.textContent === "Send basic usage and error telemetry");
    assert.ok(label);
    const row = elements.find(element => element.children.includes(label));
    const checkbox = row.children.find(element => element.tag === "input");
    assert.equal(checkbox.checked, true);
    checkbox.checked = false;
    elements.find(element => element.textContent === "Reset to defaults").events.click();
    assert.equal(checkbox.checked, true);
    checkbox.checked = false;
    const dialog = elements.find(element => element.tag === "dialog");
    dialog.returnValue = "ok";
    dialog.events.close();
    const updated = await result;
    await settings.saveSettings(updated);
    assert.equal(saved[0].value.enableTelemetry, false);
});

test("detailed error telemetry is opt-in in PPTB and VS Code", async () => {
    for (const stored of [undefined, {}, { includeDetailedErrorTelemetry: "true" }]) {
        const { settings } = fixture(stored);
        assert.equal((await settings.loadSettings()).includeDetailedErrorTelemetry, false);
    }
    for (const enabled of [false, true]) {
        const { settings } = fixture({ includeDetailedErrorTelemetry: enabled });
        assert.equal((await settings.loadSettings()).includeDetailedErrorTelemetry, enabled);
    }
    const manifest = JSON.parse(fs.readFileSync(path.resolve(__dirname, "..", "..", "VSCodeExtension", "package.json"), "utf8"));
    const setting = manifest.contributes.configuration.properties["SQL4CDS.includeDetailedErrorTelemetry"];
    assert.equal(setting.type, "boolean");
    assert.equal(setting.default, false);
    assert.equal(setting.scope, "application");
    assert.match(setting.description, /SQL query text.*exception details.*sensitive data/);
});

test("settings dialog exposes, saves and resets detailed error telemetry", async () => {
    const { settings, elements, saved } = fixture();
    const result = settings.showSettingsDialog({ ...settings.defaultSettings });
    const label = elements.find(element => element.className === "setting-label" &&
        element.textContent === "Include full SQL query and error messages in error telemetry reports");
    assert.ok(label);
    const row = elements.find(element => element.children.includes(label));
    const checkbox = row.children.find(element => element.tag === "input");
    assert.equal(checkbox.type, "checkbox");
    assert.equal(checkbox.checked, false);
    assert.match(label.children[0].textContent, /SQL query text.*exception details.*sensitive data/);
    checkbox.checked = true;
    elements.find(element => element.textContent === "Reset to defaults").events.click();
    assert.equal(checkbox.checked, false);
    checkbox.checked = true;
    const dialog = elements.find(element => element.tag === "dialog");
    dialog.returnValue = "ok";
    dialog.events.close();
    const updated = await result;
    assert.equal(updated.includeDetailedErrorTelemetry, true);
    await settings.saveSettings(updated);
    assert.equal(saved[0].key, "settings");
    assert.equal(saved[0].value.includeDetailedErrorTelemetry, true);
});

test("settings tabs group all controls, support keyboard navigation and preserve changes across tabs", async () => {
    const { settings, elements, saved } = fixture();
    const result = settings.showSettingsDialog({ ...settings.defaultSettings });
    const tabs = elements.filter(element => element.role === "tab");
    const panels = elements.filter(element => element.role === "tabpanel");
    assert.deepEqual(tabs.map(tab => tab.textContent), ["Query Execution", "Safety Limits", "Editor", "Results"]);
    assert.deepEqual(panels.map(panel => panel.hidden), [false, true, true, true]);
    assert.deepEqual(panels.map(panel => panel.children.map(row => row.children.find(child => child.className === "setting-label").textContent)), [
        ["Quoted Identifiers", "Insert/Update/Delete records in batches of", "Use up to", "Use bulk delete operations",
            "Bypass custom plugins", "Use TDS Endpoint where possible (Preview)", "Use local time zone", "Use schema column ordering"],
        ["Limit results to", "Stop query execution after", "Warn when inserting more than", "Warn when updating more than",
            "Prevent UPDATE without WHERE", "Warn when deleting more than", "Prevent DELETE without WHERE"],
        ["Remember session details", "Reopen sessions with the original connection", "Send basic usage and error telemetry",
            "Include full SQL query and error messages in error telemetry reports"],
        ["Auto-size columns to fit data", "Show date/time values in local format", "Show line numbers in Messages tab"],
    ]);
    const inputFor = (panel, label) => panel.children.find(row =>
        row.children.some(child => child.textContent === label)).children.find(child => child.tag === "input");
    inputFor(panels[0], "Quoted Identifiers").checked = true;
    let prevented = false;
    tabs[0].events.keydown({ key: "End", preventDefault() { prevented = true; } });
    assert.equal(prevented, true);
    assert.equal(tabs[3].focused, true);
    assert.equal(tabs[3]["aria-selected"], "true");
    assert.deepEqual(panels.map(panel => panel.hidden), [true, true, true, false]);
    inputFor(panels[3], "Auto-size columns to fit data").checked = false;
    tabs[1].events.click();
    inputFor(panels[1], "Stop query execution after").value = "0";
    assert.equal(inputFor(panels[1], "Stop query execution after").min, "0");
    const dialog = elements.find(element => element.tag === "dialog");
    dialog.returnValue = "ok";
    dialog.events.close();
    const updated = await result;
    assert.equal(updated.quotedIdentifiers, true);
    assert.equal(updated.autoSizeColumns, false);
    assert.equal(updated.maxRetrievesPerQuery, 0);
    await settings.saveSettings(updated);
    assert.equal(saved[0].value.autoSizeColumns, false);
});

test("auto-size setting defaults on, rejects invalid stored values and resets across tabs", async () => {
    for (const stored of [undefined, {}, { autoSizeColumns: "false" }]) {
        const { settings } = fixture(stored);
        assert.equal((await settings.loadSettings()).autoSizeColumns, true);
    }
    const { settings, elements } = fixture({ autoSizeColumns: false });
    assert.equal((await settings.loadSettings()).autoSizeColumns, false);
    const result = settings.showSettingsDialog({ ...settings.defaultSettings, autoSizeColumns: false });
    const label = elements.find(element => element.className === "setting-label" && element.textContent === "Auto-size columns to fit data");
    const checkbox = elements.find(element => element.children.includes(label)).children.find(element => element.tag === "input");
    elements.find(element => element.textContent === "Reset to defaults").events.click();
    assert.equal(checkbox.checked, true);
    const dialog = elements.find(element => element.tag === "dialog");
    dialog.returnValue = "cancel";
    dialog.events.close();
    assert.equal(await result, null);
});

test("Messages tab line numbers default to off in PPTB and VS Code, for consistency with SSMS", async () => {
    for (const stored of [undefined, {}, { showMessageLineNumbers: "true" }]) {
        const { settings } = fixture(stored);
        assert.equal((await settings.loadSettings()).showMessageLineNumbers, false);
    }
    for (const enabled of [false, true]) {
        const { settings } = fixture({ showMessageLineNumbers: enabled });
        assert.equal((await settings.loadSettings()).showMessageLineNumbers, enabled);
    }
    const manifest = JSON.parse(fs.readFileSync(path.resolve(__dirname, "..", "..", "VSCodeExtension", "package.json"), "utf8"));
    const setting = manifest.contributes.configuration.properties["SQL4CDS.showMessageLineNumbers"];
    assert.equal(setting.type, "boolean");
    assert.equal(setting.default, false);
});

test("settings dialog exposes, saves and resets the Messages tab line number preference", async () => {
    const { settings, elements, saved } = fixture();
    const result = settings.showSettingsDialog({ ...settings.defaultSettings });
    const label = elements.find(element => element.className === "setting-label" &&
        element.textContent === "Show line numbers in Messages tab");
    assert.ok(label);
    const row = elements.find(element => element.children.includes(label));
    const checkbox = row.children.find(element => element.tag === "input");
    assert.equal(checkbox.type, "checkbox");
    assert.equal(checkbox.checked, false);
    checkbox.checked = true;
    elements.find(element => element.textContent === "Reset to defaults").events.click();
    assert.equal(checkbox.checked, false);
    checkbox.checked = true;
    const dialog = elements.find(element => element.tag === "dialog");
    dialog.returnValue = "ok";
    dialog.events.close();
    const updated = await result;
    assert.equal(updated.showMessageLineNumbers, true);
    await settings.saveSettings(updated);
    assert.equal(saved[0].key, "settings");
    assert.equal(saved[0].value.showMessageLineNumbers, true);
});
