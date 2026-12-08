const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");
const { test, afterEach } = require("node:test");
const ts = require("typescript");
const { observable, autorun, runInAction } = require("mobx");
const { JSDOM } = require("jsdom");
const dom = new JSDOM("<!doctype html><html><body></body></html>");
global.window = dom.window;
global.document = dom.window.document;
global.Node = dom.window.Node;
global.Element = dom.window.Element;
const { flushSync } = require("react-dom");
require("mobx-react-lite").observerBatching(callback => flushSync(callback));
const cleanups = [];
afterEach(() => {
    flushSync(() => { for (const cleanup of cleanups.splice(0)) cleanup(); });
    document.body.replaceChildren();
    delete window.toolboxAPI;
});

Object.defineProperty(dom.window.Element.prototype, "classes", { get() { return new Set(this.classList); } });
Object.defineProperty(dom.window.Element.prototype, "events", { get() {
    return new Proxy({}, { get: (_, name) => (options = {}) => {
        const event = new dom.window.Event(name, { bubbles: true, cancelable: true });
        for (const [key, value] of Object.entries(options)) Object.defineProperty(event, key, { value });
        flushSync(() => this.dispatchEvent(event));
        return new Promise(resolve => setImmediate(resolve));
    } });
} });
dom.window.HTMLElement.prototype.scrollIntoView = function() {};
dom.window.HTMLDialogElement.prototype.showModal = function() { this.open = true; };
dom.window.HTMLCollection.prototype.find = Array.prototype.find;
dom.window.HTMLCollection.prototype.map = Array.prototype.map;
dom.window.HTMLCollection.prototype.filter = Array.prototype.filter;

class Element {
    constructor() {
        return document.createElement("div");
    }
}

function load(relativePath, dependencies, globals = {}, extra = "") {
    const filename = path.resolve(__dirname, "..", "src", relativePath);
    const module = { exports: {} };
    const code = ts.transpileModule(fs.readFileSync(filename, "utf8"), {
        compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022, jsx: ts.JsxEmit.ReactJSX },
    }).outputText;
    vm.runInNewContext(code + extra, {
        module, exports: module.exports, require: (name) => {
            if (name in dependencies) return dependencies[name];
            if (!name.startsWith(".")) return require(name);
            assert.fail(`Unexpected dependency: ${name}`);
        },
        URL, Error, console, ...globals,
    }, { filename });
    return module.exports;
}

function setup(pinned = true) {
    flushSync(() => { for (const cleanup of cleanups.splice(0)) cleanup(); });
    const logs = [];
    let now = 1000;
    const document = dom.window.document;
    const window = dom.window;
    document.body.replaceChildren();
    delete window.toolboxAPI;
    for (const target of [window, document]) {
        const add = target.addEventListener;
        target.addEventListener = function(name, callback, options) {
            add.call(this, name, callback, options);
            cleanups.push(() => {
                if (name === "pagehide" && options?.once) {
                    if (app.editor) app.editor.dispose ??= () => {};
                    callback(new window.Event("pagehide"));
                }
                this.removeEventListener(name, callback, options);
            });
        };
        cleanups.push(() => { target.addEventListener = add; });
    }
    document.events = new Proxy({}, { get: (_, name) => (options = {}) => {
        const event = new window.Event(name, { bubbles: true, cancelable: true });
        for (const [key, value] of Object.entries(options)) Object.defineProperty(event, key, { value });
        flushSync(() => document.dispatchEvent(event));
    } });
    const element = document.createElement("div");
    element.id = "app";
    document.body.appendChild(element);
    const elements = { get: (id) => document.getElementById(id) };
    const listeners = new Map();
    const executions = [];
    let clientEvents;
    const client = {
        addListener: (uri, listener) => listeners.set(uri, listener),
        openDocument: async () => {},
        changeDocument: async () => {},
        disposeQuery: async () => {},
        executeDocumentSelection: async (uri, selection, planOptions) => { executions.push(planOptions); },
        cancelQuery: async () => ({}),
        associateConnection: async (uri) => {
            listeners.get(uri).connectionComplete({
                ownerUri: uri,
                connectionSummary: { serverName: "contoso.crm.dynamics.com", userName: "test.user@contoso.com", databaseName: "contoso_2" },
            });
            return true;
        },
    };
    const registry = observable({
        all: [],
        get: () => ({ options: { url: "https://contoso.crm.dynamics.com", connectionName: "contoso_2" } }),
    }, { all: observable.shallow, get: false }, { deep: false });
    const timers = new Map();
    let nextTimer = 0;
    const modelLanguages = [];
    const savedSettings = [];
    const editorActions = new Map();
    const settingsApi = {
        saveSettings: async (settings) => { savedSettings.push({ ...settings }); },
    };
    const invocation = load("mcpInvocation.ts", {}, { TextEncoder });
    const globals = {
        document, window, Node: dom.window.Node, Element: dom.window.Element,
        ResizeObserver: class { observe() {} disconnect() {} },
        setTimeout, clearTimeout,
        console: {
            error: (message) => logs.push({ type: "error", message }),
            warn: (message) => logs.push({ type: "warning", message }),
            log: (message) => logs.push({ type: "info", message }),
        },
        setInterval: (callback) => { timers.set(++nextTimer, callback); return nextTimer; },
        clearInterval: (id) => timers.delete(id),
    };
    const protocol = load("lsp/protocol.ts", { "../resultsProtocol": load("resultsProtocol.ts", {}) });
    const appContext = load("appContext.tsx", {}, globals);
    const explorerController = { ObjectExplorer: class {
        snapshots = [];
        constructor(_client, _error, _insert, _newQuery, registry) {
            this.stop = autorun(() => this.snapshots.push(registry.all.map(entry => ({ slot: entry.slot, status: entry.status }))));
        }
        engineStopped() { this.stopped = true; }
        async dispose() { this.stop(); this.disposed = true; }
    } };
    const { App } = load("app.ts", {
        "mobx": require("mobx"),
        "./styles.css": {},
        "./connections": { ConnectionRegistry: class {
            constructor() { return registry; }
            static ownerUri(slot) { return `pptb://connection/${slot}`; }
        } },
        "./editor/monacoSetup": {
            configureMonaco() {},
            toMonacoRange: (range) => ({
                startLineNumber: range.start.line + 1, startColumn: range.start.character + 1,
                endLineNumber: range.end.line + 1, endColumn: range.end.character + 1,
            }),
            monaco: {
                editor: { create: () => ({ addAction: action => editorActions.set(action.id, action), dispose() {} }) },
                KeyCode: {},
                KeyMod: { CtrlCmd: 1 },
                Range: class {
                    constructor(startLineNumber, startColumn, endLineNumber, endColumn) {
                        Object.assign(this, { startLineNumber, startColumn, endLineNumber, endColumn });
                    }
                }
            }
        },
        "./lsp/client": { Sql4CdsClient: class { constructor(events) { clientEvents = events; return client; } } },
        "./lsp/protocol": protocol,
        "./dialogs": load("dialogs.ts", { "./lsp/protocol": protocol }, globals),
        "./statusBar": load("statusBar.ts", {
            "mobx": require("mobx"),
        }, globals),
        "./appView": {
            mountApp: (element, app) => {
                const unmountRoot = load("appView.tsx", {
                    "./appContext": appContext,
                    "./toolbar": load("toolbar.tsx", { "./appContext": appContext }, globals),
                    "./tabStripView": load("tabStripView.tsx", { "./appContext": appContext }, globals),
                    "./pinnablePaneView": load("pinnablePaneView.tsx", { "./appContext": appContext }, globals),
                    "./objectExplorerView": { ExplorerTree: () => require("react").createElement("div", {
                        id: "explorer-tree", className: "explorer-tree", role: "tree", "aria-label": "Object Explorer",
                    }) },
                    "./propertiesPanel": load("propertiesPanel.tsx", {
                        "./appContext": appContext,
                        "./executionPlan/propertyRows": load("executionPlan/propertyRows.ts"),
                    }, globals),
                    "./statusBarView": load("statusBarView.tsx", { "./appContext": appContext }, globals),
                }, globals).mountApp(element, app);
                let mounted = true;
                const unmount = () => { if (mounted) { mounted = false; unmountRoot(); } };
                cleanups.push(unmount);
                return unmount;
            },
        },
        "./query/queryTab": {},
        "./objectExplorer": explorerController,
        "./executionPlan/executionPlanView": { getFetchXmlQuery: (node) =>
            node.nodeType === "FetchXmlScan" ? node.properties?.find(property => property.name === "FetchXML")?.value ?? null : null },
        "./settings": settingsApi,
        "./mcpInvocation": invocation,
        "./session": { loadSession: async () => null, saveSession: async () => {} },
    }, globals, "\nexports.App = App;");
    let app;
    flushSync(() => {
        app = new App();
        runInAction(() => {
            app.settings = { objectExplorerPinned: pinned, batchSize: 100, includeActualPlan: false };
            app.ready = true;
            app.editorReady = true;
            app.settingsReady = true;
        });
    });
    const grids = [];
    const planViews = [];
    const { QueryTab } = load("query/queryTab.ts", {
        "mobx": require("mobx"),
        "../mcpInvocation": invocation,
        "../lsp/protocol": load("lsp/protocol.ts", { "../resultsProtocol": load("resultsProtocol.ts", {}) }),
        "../editor/monacoSetup": {
            monaco: {
                Range: class {
                    constructor(startLineNumber, startColumn, endLineNumber, endColumn) {
                        Object.assign(this, { startLineNumber, startColumn, endLineNumber, endColumn });
                    }
                },
                editor: {
                    createModel: (initialText, language) => {
                        modelLanguages.push(language);
                        let value = initialText;
                        let version = 1;
                        let onChange;
                        return {
                            setEOL() {},
                            getValue: () => value,
                            getLineCount: () => value.split("\n").length,
                            getLineMaxColumn: (line) => value.split("\n")[line - 1].length + 1,
                            onDidChangeContent: (callback) => { onChange = callback; return { dispose() {} }; },
                            setValue: (text) => { value = text; version++; onChange?.(); },
                            getVersionId: () => version,
                            getOptions: () => ({ tabSize: 4, insertSpaces: true }),
                            isDisposed: () => false,
                            getFullModelRange: () => ({ fullModel: true }),
                            getValueInRange: () => value,
                            pushStackElement() {},
                            pushEditOperations: (_selection, edits) => { value = edits[0].text; version++; onChange?.(); },
                        };
                    },
                    EndOfLineSequence: { LF: 1 },
                    setModelMarkers() {},
                },
                Uri: { parse: (uri) => uri },
            },
        },
        "../connections": { ConnectionRegistry: { ownerUri: (slot) => `connection:${slot}` } },
        "../executionPlan/executionPlanView": { ExecutionPlanView: class {
            constructor(getImageUrl, onSelectionChanged) {
                this.element = new Element();
                this.plans = [];
                this.selectedNode = null;
                this.onSelectionChanged = onSelectionChanged;
                planViews.push(this);
            }
            get count() { return this.plans.length; }
            addPlan(plan) { this.plans.push(plan); }
            clear() { this.plans = []; this.selectedNode = null; }
            select(node) { this.selectedNode = node; this.onSelectionChanged(node); }
        } },
        "../executionPlan/nodeImages": { getNodeImageUrl: () => "" },
        "./resultsGrid": { ResultsGrid: class {
            constructor(_columns, _fetch, _copy, _open, status, onExport, recordActions, autoSizeColumns) {
                this.element = new Element();
                this.status = status;
                this.onExport = onExport;
                this.recordActions = recordActions;
                this.autoSizeColumns = autoSizeColumns;
                grids.push(this);
            }
            setExportEnabled(enabled) { this.exportEnabled = enabled; }
            setRowCount() {}
            dispose() {}
        } },
    }, { document, window, Date: { now: () => now } });
    function createTab(options) {
        const tab = new QueryTab(app, "", options);
        app.activeTab = tab;
        return { tab, events: listeners.get(tab.uri) };
    }
    return { app, client, clientEvents, registry, createTab, elements, timers, grids, planViews, executions, document, savedSettings, settingsApi, window, modelLanguages, listeners, logs, editorActions, setNow: (value) => { now = value; } };
}

test("new results use the current auto-size preference", () => {
    const { app, createTab, grids } = setup();
    const { events } = createTab();
    runInAction(() => { app.settings = { ...app.settings, autoSizeColumns: false }; });
    events.resultSetAvailable({ resultSetSummary: summary(0, 0, 1) });
    runInAction(() => { app.settings = { ...app.settings, autoSizeColumns: true }; });
    events.resultSetAvailable({ resultSetSummary: summary(0, 1, 1) });
    assert.deepEqual(grids.map(grid => grid.autoSizeColumns), [false, true]);
});

test("the Monaco close-query action returns its promise including rejections to the editor", async () => {
    const { app, editorActions, createTab } = setup();
    app.createEditor();
    const { tab } = createTab();
    let rejectClose;
    const closing = new Promise((_resolve, reject) => { rejectClose = reject; });
    app.closeTab = target => { assert.equal(target, tab); return closing; };
    const result = editorActions.get("sql4cds.closeTab").run();
    assert.equal(result, closing);
    const rejected = assert.rejects(result, /Close failed/);
    rejectClose(new Error("Close failed"));
    await rejected;
});

test("the status bar is rendered in the global root and observes the context's shared StatusBarState", () => {
    const { app, elements, document } = setup();
    assert.equal(app.statusBar.state, app.statusState);
    assert.equal(document.querySelectorAll("#app #status-bar").length, 1);
    const statusElement = elements.get("status-bar");
    runInAction(() => {
        app.statusState.ready = false;
        app.statusState.setStatus("Starting through context", "busy");
    });
    assert.equal(elements.get("status-text").textContent, "Starting through context");
    runInAction(() => { app.statusState.setStatus("Engine failed", "error"); });
    assert.equal(elements.get("status-icon").classList.contains("error"), true);
    assert.equal(elements.get("status-bar"), statusElement);
    assert.equal(app.statusBar.state, app.statusState);
});

test("the React shell follows the active query's connection and execution state without refresh calls", () => {
    const { app, registry, createTab, elements } = setup();
    const first = createTab().tab;
    const second = createTab().tab;
    runInAction(() => {
        registry.all = [
            { slot: 0, connection: { url: "https://dev.example" }, options: { connectionName: "Dev" }, status: "connected" },
            { slot: 1, connection: { url: "https://test.example" }, options: { connectionName: "Test" }, status: "connected" },
        ];
        first.connectionSlot = 0;
        first.connected = true;
        second.connectionSlot = 1;
        second.connected = true;
        second.resultsMode = "text";
        app.tabs.push(first, second);
        app.activeTab = first;
    });
    const firstTabElement = elements.get("tab-strip").children[0];
    assert.equal(elements.get("connection-select").value, "0");
    assert.equal(elements.get("btn-run").disabled, false);
    assert.equal(elements.get("btn-results-grid").getAttribute("aria-pressed"), "true");
    runInAction(() => { first.running = true; });
    assert.equal(elements.get("btn-run").disabled, true);
    assert.equal(elements.get("btn-cancel").disabled, false);
    assert.equal(elements.get("connection-select").disabled, true);
    assert.equal(firstTabElement.classList.contains("running"), true);
    runInAction(() => { app.activeTab = second; });
    assert.equal(elements.get("connection-select").value, "1");
    assert.equal(elements.get("btn-run").disabled, false);
    assert.equal(elements.get("btn-cancel").disabled, true);
    assert.equal(elements.get("btn-results-text").getAttribute("aria-pressed"), "true");
    runInAction(() => { first.running = false; });
    assert.equal(elements.get("connection-select").value, "1");
    assert.equal(elements.get("tab-strip").children[0], firstTabElement);
    assert.equal("onStateChanged" in app, false);
    assert.equal("updateToolbar" in app, false);
    assert.equal("renderConnectionList" in app, false);
});

test("dirty tabs, Save enablement and close protection react to edits, undo and asynchronous saves", async () => {
    const { app, createTab, elements, window } = setup();
    const protection = [];
    window.toolboxAPI = {
        preventClose: async () => protection.push("prevent"),
        releasePreventClose: async () => protection.push("release"),
        utils: { showNotification: async () => {} },
    };
    const { tab } = createTab();
    tab.setFile("C:\\queries\\saved.sql");
    runInAction(() => { app.settings = { ...app.settings, rememberSession: false }; app.tabs.push(tab); });
    const tabElement = elements.get("tab-strip").children[0];
    assert.equal(elements.get("btn-save").disabled, true);
    tab.model.setValue("SELECT 1");
    await app.closePreventionQueue;
    assert.equal(tabElement.classList.contains("modified"), true);
    assert.equal(elements.get("btn-save").disabled, false);
    assert.deepEqual(protection, ["prevent"]);
    tab.model.setValue("");
    await app.closePreventionQueue;
    assert.equal(tabElement.classList.contains("modified"), false);
    assert.equal(elements.get("btn-save").disabled, true);
    assert.deepEqual(protection, ["prevent", "release"]);
    tab.model.setValue("SELECT 1");
    let finishWrite;
    const writes = [];
    window.toolboxAPI.fileSystem = {
        writeText: async (path, text) => {
            writes.push([path, text]);
            await new Promise(resolve => { finishWrite = resolve; });
        },
    };
    const saving = app.saveTab(tab);
    tab.model.setValue("SELECT 2");
    finishWrite();
    assert.equal(await saving, true);
    assert.deepEqual(writes, [["C:\\queries\\saved.sql", "SELECT 1"]]);
    assert.equal(tab.isDirty, true, "Saving an older snapshot must not mark newer edits saved");
    assert.equal(elements.get("btn-save").disabled, false);
    tab.model.setValue("SELECT 1");
    assert.equal(tab.isDirty, false);
    assert.equal(tabElement.classList.contains("modified"), false);
    assert.equal(elements.get("btn-save").disabled, true);
    tab.setFile("C:\\queries\\renamed.sql");
    assert.equal(tabElement.querySelector(".tab-label").textContent, "renamed.sql");
});

test("React host wrappers preserve editor and per-tab result widgets across updates and tab switches", () => {
    const { app, createTab, elements, document } = setup();
    const first = createTab().tab;
    const second = createTab().tab;
    const editorElement = elements.get("editor");
    const editorWidget = document.createElement("textarea");
    const gridWidget = document.createElement("table");
    editorElement.appendChild(editorWidget);
    first.resultsElement.appendChild(gridWidget);
    runInAction(() => {
        app.tabs.push(first, second);
        app.activeTab = first;
        first.hasResults = true;
    });
    const firstHost = first.resultsElement.parentElement;
    const secondHost = second.resultsElement.parentElement;
    assert.equal(firstHost.hidden, false);
    assert.equal(secondHost.hidden, true);
    assert.equal(elements.get("results-host").hidden, false);
    runInAction(() => { first.title = "Renamed"; first.running = true; app.activeTab = second; });
    assert.equal(first.resultsElement.parentElement, firstHost);
    assert.equal(firstHost.hidden, true);
    assert.equal(secondHost.hidden, false);
    assert.equal(elements.get("results-host").hidden, true);
    assert.equal(gridWidget.parentElement, first.resultsElement);
    assert.equal(editorElement, elements.get("editor"));
    assert.equal(editorElement.firstChild, editorWidget);
    runInAction(() => { app.activeTab = first; app.tabs.splice(1, 1); });
    assert.equal(first.resultsElement.parentElement, firstHost);
    assert.equal(firstHost.hidden, false);
    assert.equal(second.resultsElement.parentElement, null);
});

test("split menus react to disabled state, retain keyboard navigation and do not reopen after execution", () => {
    const { createTab, elements, document } = setup();
    const { tab } = createTab();
    runInAction(() => { tab.connected = true; });
    const toggle = elements.get("btn-convert-menu");
    const menu = elements.get("convert-menu");
    toggle.events.keydown({ key: "ArrowDown" });
    assert.equal(menu.hidden, false);
    assert.equal(document.activeElement, elements.get("btn-convert-fetchxml"));
    menu.events.keydown({ key: "End" });
    assert.equal(document.activeElement, elements.get("btn-convert-m"));
    menu.events.keydown({ key: "ArrowDown" });
    assert.equal(document.activeElement, elements.get("btn-convert-fetchxml"));
    runInAction(() => { tab.running = true; });
    assert.equal(menu.hidden, true);
    assert.equal(toggle.getAttribute("aria-expanded"), "false");
    runInAction(() => { tab.running = false; });
    assert.equal(menu.hidden, true);
    toggle.events.click();
    assert.equal(menu.hidden, false);
    menu.events.keydown({ key: "Escape" });
    assert.equal(menu.hidden, true);
    assert.equal(document.activeElement, toggle);
});

test("unloading the React shell removes menus, stops the clock and disposes the editor and reactions", () => {
    const { app, createTab, elements, timers, window, document } = setup();
    const { tab } = createTab();
    let disposed = 0;
    app.editor = { dispose: () => disposed++ };
    runInAction(() => { app.tabs.push(tab); tab.running = true; });
    elements.get("btn-tab-list").events.click();
    assert.ok(document.querySelector(".tab-list-menu"));
    assert.equal(timers.size, 1);
    flushSync(() => window.dispatchEvent(new window.Event("pagehide")));
    assert.equal(disposed, 1);
    assert.equal(document.querySelector(".tab-list-menu"), null);
    assert.equal(elements.get("app").childElementCount, 0);
    assert.equal(timers.size, 0);
    runInAction(() => { tab.running = false; tab.title = "Closed"; tab.running = true; });
    assert.equal(timers.size, 0);
    assert.equal(elements.get("app").childElementCount, 0);
});

test("server warnings and errors are logged and shown as PPTB notifications", async () => {
    const { clientEvents, window, logs } = setup();
    const notifications = [];
    window.toolboxAPI = { utils: { showNotification: async (notification) => notifications.push(notification) } };
    for (const type of [1, 2, 3, 4]) clientEvents.log({ type, message: `message ${type}` });
    await Promise.resolve();
    assert.deepEqual(notifications.map(notification => ({ ...notification })), [
        { title: "SQL 4 CDS", body: "message 1", type: "error" },
        { title: "SQL 4 CDS", body: "message 2", type: "warning" },
    ]);
    assert.deepEqual(logs, [
        { type: "error", message: "message 1" }, { type: "warning", message: "message 2" },
        { type: "info", message: "message 3" }, { type: "info", message: "message 4" },
    ]);
});

test("Messages tab line numbers follow the showMessageLineNumbers preference and default to off", async () => {
    const { app, createTab } = setup();
    app.settings.showMessageLineNumbers = false;
    const { tab: tabOff } = createTab();
    const paneOff = tabOff.resultsElement.children.find(child => child.className === "messages-pane");
    assert.ok(paneOff);
    assert.equal(paneOff.classes.has("show-line-numbers"), false);

    app.settings.showMessageLineNumbers = true;
    const { tab: tabOn } = createTab();
    const paneOn = tabOn.resultsElement.querySelector(".messages-pane");
    assert.equal(paneOn.classes.has("show-line-numbers"), true);
});

test("double-clicking a message with a range navigates to it in the editor, but non-navigable messages are inert", async () => {
    const { app, createTab } = setup();
    const { events } = createTab();
    const range = { start: { line: 2, character: 4 }, end: { line: 2, character: 10 } };
    const setSelections = [];
    const revealedRanges = [];
    let focused = false;
    app.editor = {
        setSelection: (r) => setSelections.push(r),
        revealRangeInCenterIfOutsideViewport: (r) => revealedRanges.push(r),
        focus: () => { focused = true; },
    };

    events.message({ message: { message: "SQL error", isError: true, range } });
    events.message({ message: { message: "info with no location", isError: false } });

    const navigable = app.activeTab.messagesPane.children.find(child => child.classes.has("navigable"));
    const inert = app.activeTab.messagesPane.children.find(child => !child.classes.has("navigable"));
    assert.ok(navigable);
    assert.ok(inert);

    inert.events.dblclick?.();
    assert.equal(setSelections.length, 0, "Messages without a range must not trigger navigation");

    navigable.events.dblclick();
    assert.deepEqual(setSelections, [{ startLineNumber: 3, startColumn: 5, endLineNumber: 3, endColumn: 11 }]);
    assert.deepEqual(revealedRanges, setSelections);
    assert.equal(focused, true);
});

function summary(batchId, id, rowCount) {
    return { batchId, id, rowCount, columnInfo: [], complete: false };
}

test("results area stays hidden for new tabs until the active tab runs a query", async () => {
    const { app, createTab, elements } = setup();
    const first = createTab();
    const second = new (first.tab.constructor)(app, "");
    app.tabs.push(first.tab, second);
    app.editor = {
        saveViewState: () => null,
        restoreViewState: () => {},
        setModel: () => {},
        updateOptions: () => {},
        focus: () => {},
    };
    app.activeTab = undefined;
    app.activateTab(first.tab);
    assert.equal(elements.get("results-host").hidden, true);
    assert.equal(elements.get("splitter").hidden, true);
    runInAction(() => { first.tab.connected = true; });
    await first.tab.execute(null);
    assert.equal(elements.get("results-host").hidden, false);
    assert.equal(elements.get("splitter").hidden, false);
    app.activateTab(second);
    assert.equal(elements.get("results-host").hidden, true);
    app.activateTab(first.tab);
    assert.equal(elements.get("results-host").hidden, false);
});

test("fatal worker failure stops all tabs, preserves editors and shows a restart notification", async () => {
    const { app, clientEvents, createTab, grids, elements, timers, window, setNow } = setup();
    const notifications = [];
    window.toolboxAPI = {
        preventClose: async () => {},
        releasePreventClose: async () => {},
        utils: { showNotification: async notification => notifications.push(notification) },
    };
    const first = createTab();
    const second = createTab();
    const idle = createTab();
    app.tabs.push(first.tab, second.tab, idle.tab);
    for (const { tab, events } of [first, second]) {
        runInAction(() => { tab.connected = true; });
        tab.model.setValue("SELECT 1; -- unsaved");
        await tab.execute(null);
        events.resultSetAvailable({ resultSetSummary: summary(0, 0, 1) });
    }
    app.activeTab = first.tab;
    assert.equal(timers.size, 1);
    app.progressMessage = "Retrieving...";
    setNow(2500);
    const message = "SQL 4 CDS engine failed: WORKER_FAILED. Close and reopen the SQL 4 CDS tool to restart the engine.";
    clientEvents.failed(message);
    assert.equal(app.ready, false);
    assert.equal(timers.size, 0);
    assert.equal(elements.get("btn-run").disabled, true);
    assert.equal(elements.get("btn-cancel").disabled, true);
    assert.equal(elements.get("status-text").textContent, message);
    assert.equal(elements.get("status-progress").textContent, "");
    for (const { tab } of [first, second, idle]) {
        assert.equal(tab.running, false);
        assert.equal(tab.connected, false);
        assert.equal(tab.statusKind, "error");
        assert.equal(tab.statusMessage, message);
        assert.equal(tab.view, "messages");
        assert.equal(tab.hasResults, true);
        }
    assert.equal(first.tab.model.getValue(), "SELECT 1; -- unsaved");
    assert.equal(first.tab.elapsedMilliseconds, 1500);
    assert.ok(grids.every(grid => grid.exportEnabled === false));
    first.events.queryComplete({ batchSummaries: [] });
    assert.equal(first.tab.statusMessage, message);
    await assert.rejects(first.tab.execute(null), /restart the engine/);
    assert.equal(notifications.length, 1);
    assert.equal(notifications[0].type, "error");
    assert.match(notifications[0].body, /restart the engine/);
});

test("worker failure releases a tab waiting for connection completion", async () => {
    const { client, createTab } = setup();
    client.associateConnection = async () => true;
    const { tab } = createTab();
    const connecting = tab.connect(0);
    await Promise.resolve();
    tab.engineStopped("Engine failed. Restart required.");
    await assert.rejects(connecting, /Restart required/);
    assert.equal(tab.connecting, false);
    assert.equal(tab.connected, false);
    assert.equal(tab.statusKind, "error");
    assert.equal(tab.statusMessage, "Engine failed. Restart required.");
});

test("record menu wiring copies the shared URL and appends SELECT SQL at the latest document end as an undoable edit", async () => {
    const { app, registry, createTab, grids, window } = setup();
    const reference = { dataSource: "Other", logicalName: "email", id: "123", isNull: false };
    const sql = "SELECT * FROM [Other].dbo.[email] WHERE [activityid] = '123';";
    const copied = [];
    const requests = [];
    window.toolboxAPI = { utils: { copyToClipboard: async text => copied.push(text) } };
    registry.getRecordUrl = ref => { assert.equal(ref, reference); return "https://org/main.aspx?id=123"; };
    let resolveSql;
    registry.getRecordSelectStatement = (source, ref) => {
        requests.push([ref, source]);
        return new Promise(resolve => { resolveSql = resolve; });
    };
    const { tab, events } = createTab();
    runInAction(() => { tab.connectionSlot = 0; });
    events.resultSetAvailable({ resultSetSummary: summary(0, 0, 1) });
    grids[0].recordActions.copyUrl(reference);
    await new Promise(resolve => setImmediate(resolve));
    assert.deepEqual(copied, ["https://org/main.aspx?id=123"]);
    tab.model.setValue("SELECT 1;");
    let undoStops = 0;
    const edits = [];
    tab.model.pushStackElement = () => undoStops++;
    tab.model.pushEditOperations = (_selection, operations) => {
        edits.push(operations[0]);
        tab.model.setValue(tab.model.getValue() + operations[0].text);
    };
    grids[0].recordActions.createSelect(reference);
    tab.model.setValue("SELECT 1;\n-- added while metadata loads");
    resolveSql(sql);
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(requests[0][0], reference);
    assert.equal(requests[0][1], tab.uri);
    assert.equal(undoStops, 2);
    assert.equal(edits.length, 1);
    assert.equal(edits[0].range.startLineNumber, 2);
    assert.equal(edits[0].range.startColumn, 30);
    assert.equal(edits[0].range.endLineNumber, 2);
    assert.equal(edits[0].range.endColumn, 30);
    assert.equal(tab.model.getValue(), `SELECT 1;\n-- added while metadata loads\n\n${sql}`);
});

test("record SELECT failures notify the user without changing the editor", async () => {
    const { registry, createTab, window } = setup();
    const notifications = [];
    window.toolboxAPI = { utils: { showNotification: async message => notifications.push(message) } };
    registry.getRecordSelectStatement = async () => { throw new Error("Metadata denied"); };
    const { tab } = createTab();
    tab.model.setValue("SELECT 1;");
    await tab.appendRecordSelectStatement({ dataSource: "Other", logicalName: "account", id: "123", isNull: false });
    assert.equal(tab.model.getValue(), "SELECT 1;");
    assert.equal(tab.gridStatusIsError, true);
    assert.match(tab.gridStatus, /Metadata denied/);
    assert.equal(notifications[0].type, "error");
});

test("record SELECT insertion handles empty, disposed, and read-only editors", async () => {
    const { registry, createTab, window } = setup();
    const notifications = [];
    window.toolboxAPI = { utils: { showNotification: async message => notifications.push(message) } };
    const sql = "SELECT * FROM [account] WHERE [accountid] = '123';";
    registry.getRecordSelectStatement = async () => sql;
    const reference = { dataSource: "contoso_2", logicalName: "account", id: "123", isNull: false };
    const { tab } = createTab();
    await tab.appendRecordSelectStatement(reference);
    assert.equal(tab.model.getValue(), sql, "Empty editors do not receive leading blank lines");
    tab.model.isDisposed = () => true;
    await tab.appendRecordSelectStatement(reference);
    assert.equal(tab.model.getValue(), sql);
    const { tab: readOnly } = createTab({ readOnly: true });
    await readOnly.appendRecordSelectStatement(reference);
    assert.equal(readOnly.model.getValue(), "");
    assert.match(notifications[0].body, /read-only/);
});

test("record URL copying reports missing connections and clipboard failures", async () => {
    const { app, registry, window } = setup();
    const notifications = [];
    window.toolboxAPI = { utils: {
        showNotification: async message => notifications.push(message),
        copyToClipboard: async () => { throw new Error("Clipboard denied"); },
    } };
    registry.getRecordUrl = () => { throw new Error("Missing connection"); };
    app.copyRecordUrl({});
    await new Promise(resolve => setImmediate(resolve));
    assert.match(notifications[0].body, /Missing connection/);
    registry.getRecordUrl = () => "https://org/main.aspx";
    app.copyRecordUrl({});
    await new Promise(resolve => setImmediate(resolve));
    assert.match(notifications[1].body, /Clipboard denied/);
});

test("connection dropdown shows only the registered Object Explorer name", () => {
    const { app, registry, elements } = setup();
    registry.all = [
        { slot: 0, connection: { name: "Old alternate", url: "https://org.crm.dynamics.com" }, options: { connectionName: "Contoso Dev" } },
        { slot: 1, connection: { name: "Old alternate", url: "https://org2.crm.dynamics.com" }, options: { connectionName: "Contoso Dev_2" }, error: "Connection failed" },
    ];
    const options = elements.get("connection-select").children;
    assert.equal(options[1].textContent, "Contoso Dev");
    assert.equal(options[2].textContent, "Contoso Dev_2 ⚠");
    assert.equal(options[2].title, "Connection failed");
});

test("connection dropdown disables connecting names and enables them on registry completion", () => {
    const { app, registry, elements } = setup(true, true);
    runInAction(() => { registry.all = [
        { slot: 0, connection: { url: "https://org.crm.dynamics.com" }, options: { connectionName: "Dev" }, status: "connecting" },
    ].map(entry => observable(entry)); });
    let option = elements.get("connection-select").children[1];
    assert.equal(option.textContent, "Dev (Connecting\u2026)");
    assert.equal(option.disabled, true);
    runInAction(() => { registry.all[0].status = "connected"; });
    option = elements.get("connection-select").children[1];
    assert.equal(option.textContent, "Dev");
    assert.equal(option.disabled, false);
});

test("startup publishes connecting names before engine startup and registration finish", async () => {
    const { app, client, registry, settingsApi, window } = setup();
    app.ready = false;
    window.toolboxAPI = { events: { on() {} } };
    settingsApi.loadSettings = async () => app.settings;
    app.applyTheme = async () => {};
    for (const method of ["createEditor", "bindToolbar", "bindSplitter"])
        app[method] = () => {};
    app.restoreSession = async () => false;
    app.openLaunchQuery = async () => false;
    app.addTab = () => {};
    registry.all = [];
    registry.refresh = async () => {
        if (!registry.all.length) runInAction(() => { registry.all.push({
            slot: 0, status: "connecting", connection: { url: "https://dev.example" }, options: { connectionName: "Dev" },
        }); });
        return [];
    };
    let finishStart;
    client.start = () => new Promise(resolve => { finishStart = resolve; });
    let finishRegistration;
    registry.register = () => new Promise(resolve => { finishRegistration = resolve; });
    const starting = app.start();
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(app.objectExplorer.snapshots.at(-1)[0].status, "connecting");
    assert.equal(finishRegistration, undefined, "Names appear even before the engine is ready");
    finishStart();
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(typeof finishRegistration, "function");
    assert.equal(app.objectExplorer.snapshots.at(-1)[0].status, "connecting");
    finishRegistration();
    await starting;
});

test("adding a connection publishes its name before waiting for registration", async () => {
    const { app, registry } = setup();
    registry.all = [];
    registry.refresh = async () => {
        runInAction(() => { registry.all = [{
            slot: 0, status: "connecting", connection: { url: "https://dev.example" }, options: { connectionName: "Dev" },
        }]; });
        return [0];
    };
    let finishRegistration;
    registry.register = () => new Promise(resolve => { finishRegistration = resolve; });
    const updating = app.onConnectionsChanged();
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(app.objectExplorer.snapshots.at(-1)[0].status, "connecting");
    assert.equal(typeof finishRegistration, "function");
    finishRegistration();
    await updating;
});

test("Object Explorer pin collapses to a side tab, opens as a flyout and pins back without losing width or tree", async () => {
    const { app, elements, document } = setup();
    const pane = elements.get("object-explorer");
    const pin = elements.get("explorer-pin");
    const tab = elements.get("explorer-tab");
    const splitter = elements.get("explorer-splitter");
    const tree = elements.get("explorer-tree");
    const item = new Element();
    tree.appendChild(item);
    pane.style.width = "320px";
    item.tabIndex = 0;
    await pin.events.click();
    assert.equal(pane.hidden, true);
    assert.equal(splitter.hidden, true);
    assert.equal(tab.hidden, false);
    assert.equal(document.activeElement, tab);
    assert.equal(pin.getAttribute("aria-label"), "Pin Object Explorer");
    tab.events.click();
    assert.equal(pane.hidden, false);
    assert.equal(pane.classes.has("auto-hide"), true);
    assert.equal(tab.hidden, false, "The side tab keeps its layout space while the flyout covers it");
    assert.equal(tab.getAttribute("aria-expanded"), "true");
    assert.equal(document.activeElement, item);
    const menuItem = new Element();
    menuItem.closest = () => new Element();
    document.events.focusin({ target: menuItem });
    assert.equal(pane.hidden, false, "Object Explorer context menu does not collapse the flyout");
    document.events.pointerdown({ target: new Element() });
    assert.equal(pane.hidden, true);
    assert.equal(tab.hidden, false, "The side tab returns when the flyout collapses");
    tab.events.click();
    document.events.keydown({ key: "Escape", preventDefault() {} });
    assert.equal(pane.hidden, true);
    assert.equal(tab.hidden, false);
    tab.events.click();
    document.events.focusin({ target: new Element() });
    assert.equal(pane.hidden, true);
    tab.events.click();
    await pin.events.click();
    assert.equal(pane.hidden, false);
    assert.equal(pane.classes.has("auto-hide"), false);
    assert.equal(splitter.hidden, false);
    assert.equal(tab.hidden, true);
    assert.equal(pin.getAttribute("aria-label"), "Unpin Object Explorer");
    document.events.pointerdown({ target: new Element() });
    assert.equal(pane.hidden, false, "Pinned pane remains docked");
    assert.equal(pane.style.width, "320px");
    assert.equal(tree.children[0], item);
});

test("pin state is saved with other user settings and an unpinned launch stays collapsed until opened", async () => {
    const { app, elements, savedSettings } = setup(false);
    const pane = elements.get("object-explorer");
    const tab = elements.get("explorer-tab");
    const pin = elements.get("explorer-pin");
    assert.equal(pane.hidden, true);
    assert.equal(tab.hidden, false);
    assert.equal(savedSettings.length, 0, "Restoring settings does not write them again");
    tab.events.click();
    assert.equal(pane.hidden, false);
    assert.equal(savedSettings.length, 0, "Opening the flyout does not change the pin preference");
    await pin.events.click();
    assert.deepEqual(savedSettings[0], { objectExplorerPinned: true, batchSize: 100, includeActualPlan: false });
    await pin.events.click();
    assert.deepEqual(savedSettings[1], { objectExplorerPinned: false, batchSize: 100, includeActualPlan: false });
});

test("pin setting save errors are notified and the pin is re-enabled", async () => {
    const { app, elements, settingsApi, window } = setup();
    const notifications = [];
    window.toolboxAPI = { utils: { showNotification: async (message) => notifications.push(message) } };
    settingsApi.saveSettings = async () => { throw new Error("Settings storage unavailable"); };
    await elements.get("explorer-pin").events.click();
    assert.equal(notifications[0].title, "Unable to save settings");
    assert.equal(notifications[0].body, "Settings storage unavailable");
    assert.equal(notifications[0].type, "error");
    assert.equal(elements.get("explorer-pin").disabled, false);
});

test("stored pin preference loads from the user settings API, with pinned as the default for older settings", async () => {
    let stored;
    let saved;
    const { loadSettings, saveSettings } = load("settings.ts", {}, {
        window: { toolboxAPI: { settings: {
            get: async (key) => { assert.equal(key, "settings"); return stored; },
            set: async (key, value) => { assert.equal(key, "settings"); saved = value; },
        } } },
    });
    assert.equal((await loadSettings()).objectExplorerPinned, true);
    stored = { batchSize: 250 };
    assert.equal((await loadSettings()).objectExplorerPinned, true);
    stored = { ...stored, objectExplorerPinned: false };
    const settings = await loadSettings();
    assert.equal(settings.objectExplorerPinned, false);
    assert.equal(settings.batchSize, 250);
    await saveSettings(settings);
    assert.equal(saved.objectExplorerPinned, false);
    stored = { objectExplorerPinned: "false" };
    assert.equal((await loadSettings()).objectExplorerPinned, true);
});

test("Object Explorer insertion replaces the current editor selection as a single undoable edit and restores focus", () => {
    const { app, createTab } = setup();
    createTab();
    const selection = { startLineNumber: 2, startColumn: 8, endLineNumber: 2, endColumn: 12 };
    const actions = [];
    app.editor = {
        getSelection: () => selection,
        pushUndoStop: () => actions.push("undo"),
        executeEdits: (source, edits) => {
            assert.equal(source, "object-explorer");
            assert.equal(edits[0].range, selection);
            assert.equal(edits[0].text, "dbo.account");
            assert.equal(edits[0].forceMoveMarkers, true);
            actions.push("edit");
        },
        focus: () => actions.push("focus"),
    };
    app.insertObjectName("dbo.account");
    assert.deepEqual(actions, ["undo", "edit", "undo", "focus"]);
    app.activeTab = null;
    app.insertObjectName("ignored");
    assert.equal(actions.length, 4);
});

test("one global status bar shows connection details and accurately ticks elapsed time and all result rows", async () => {
    const { app, createTab, elements, timers, setNow } = setup();
    const { tab, events } = createTab();
    await tab.connect(0);
    assert.equal(elements.get("status-domain").textContent, "contoso.crm.dynamics.com");
    assert.equal(elements.get("status-lock").textContent, "\uD83D\uDD12");
    assert.equal(elements.get("status-user").textContent, "test.user@contoso.com");
    assert.equal(elements.get("status-database").textContent, "contoso_2");
    assert.equal(elements.get("status-icon").className, "status-icon success");

    await tab.execute(null);
    assert.equal(timers.size, 1);
    events.resultSetAvailable({ resultSetSummary: summary(0, 0, 2) });
    events.resultSetAvailable({ resultSetSummary: summary(1, 0, 3) });
    events.resultSetUpdated({ resultSetSummary: summary(0, 0, 10) });
    events.resultSetUpdated({ resultSetSummary: summary(0, 0, 10) });
    assert.equal(elements.get("status-rows").textContent, "13 rows", "Updates replace rather than double-count rows");
    assert.equal(tab.grids.size, 2, "Result IDs are scoped to their batch");
    setNow(65000);
    timers.values().next().value();
    assert.equal(elements.get("status-elapsed").textContent, "00:01:04");
    events.queryComplete({ batchSummaries: [{ resultSetSummaries: [summary(1, 0, 7)] }] });
    assert.equal(elements.get("status-rows").textContent, "17 rows", "Completion summaries reconcile final totals");
    assert.equal(elements.get("status-text").textContent, "Query completed successfully");
    assert.equal(tab.messagesPane.children.length, 0, "Completion status is shown in the status bar rather than as a message");
    assert.equal(timers.size, 0);
    setNow(90000);
    assert.equal(elements.get("status-elapsed").textContent, "00:01:04", "Elapsed time freezes on completion");

    await tab.execute(null);
    assert.equal(elements.get("status-rows").textContent, "0 rows");
    assert.equal(elements.get("status-elapsed").textContent, "00:00:00");
    events.queryComplete({ batchSummaries: [] });
});

test("query errors, execution failures, cancellation and connection failures have distinct persistent statuses", async () => {
    const { createTab, client, elements } = setup();
    const { tab, events } = createTab();
    await tab.connect(0);
    await tab.execute(null);
    events.message({ message: { message: "SQL error", isError: true } });
    events.queryComplete({ batchSummaries: [] });
    assert.equal(elements.get("status-text").textContent, "Query completed with errors");
    assert.equal(elements.get("status-icon").className, "status-icon error");

    client.executeDocumentSelection = async () => { throw new Error("Execution rejected"); };
    await tab.execute(null);
    assert.equal(tab.running, false);
    assert.equal(elements.get("status-icon").className, "status-icon error");

    client.executeDocumentSelection = async () => {};
    await tab.execute(null);
    await tab.cancel();
    events.queryComplete({ batchSummaries: [] });
    assert.equal(elements.get("status-text").textContent, "Query cancelled");
    assert.equal(elements.get("status-icon").className, "status-icon warning");

    runInAction(() => { tab.connected = false; });
    client.associateConnection = async () => { throw new Error("Connection rejected"); };
    await assert.rejects(tab.connect(0), /Connection rejected/);
    assert.match(elements.get("status-text").textContent, /Connection failed/);
    assert.equal(elements.get("status-icon").className, "status-icon error");
    assert.equal(elements.get("status-domain").textContent, "");
    assert.equal(elements.get("status-user").textContent, "");
});

test("background tabs do not overwrite the active tab and switching restores its state", async () => {
    const { app, createTab, elements, timers, setNow, grids } = setup();
    const first = createTab();
    await first.tab.connect(0);
    await first.tab.execute(null);
    const second = createTab();
    await second.tab.connect(0);
    first.events.resultSetAvailable({ resultSetSummary: summary(0, 0, 42) });
    assert.equal(elements.get("status-rows").textContent, "0 rows");
    assert.equal(elements.get("status-text").textContent, "Connected");
    assert.equal(timers.size, 0);

    app.activeTab = first.tab;
    setNow(4000);
    timers.values().next().value();
    assert.equal(elements.get("status-rows").textContent, "42 rows");
    assert.equal(elements.get("status-elapsed").textContent, "00:00:03");
    grids[0].status("Copying…", false);
    assert.equal(elements.get("status-progress").textContent, "Copying…");
    grids[0].status("Copy failed: Fetch error", true);
    assert.match(elements.get("status-text").textContent, /Copy failed/);
    assert.equal(elements.get("status-icon").className, "status-icon error");
    first.events.queryComplete({ batchSummaries: [] });
    assert.equal(timers.size, 0);
});

test("insecure connections are not shown as secure and disconnect clears connection details", async () => {
    const { registry, client, createTab, elements } = setup();
    registry.get = () => ({ options: { url: "http://onprem.example.test/org", connectionName: "onprem" } });
    client.disconnect = async () => {};
    const { tab } = createTab();
    await tab.connect(0);
    assert.equal(elements.get("status-lock").textContent, "\uD83D\uDD13");
    assert.match(elements.get("status-server").title, /Unencrypted connection/);
    await tab.disconnect();
    assert.equal(elements.get("status-user").textContent, "");
    assert.equal(elements.get("status-database").textContent, "");
    assert.equal(elements.get("status-lock").textContent, "");
    assert.equal(elements.get("status-icon").className, "status-icon warning");
});

test("grid elements no longer contain their own status bars", () => {
    const source = fs.readFileSync(path.resolve(__dirname, "..", "src", "query", "resultsGrid.ts"), "utf8");
    assert.doesNotMatch(source, /grid-status|statusBar/);
    setup();
    assert.equal(document.querySelectorAll(".status-bar").length, 1);
});

function planSummary(id, rowCount = 0) {
    return { ...summary(0, id, rowCount), specialAction: { expectYukonXMLShowPlan: true } };
}

const samplePlan = { query: "SELECT name FROM account", root: { name: "SELECT", type: "result", properties: [{ name: "Node Type", value: "SelectNode", displayOrder: 0, dataType: 1 }], children: [], edges: [] } };

test("estimated plans are requested without running the query and are shown in the Execution Plan tab", async () => {
    const { createTab, executions, planViews, grids, elements } = setup();
    const { tab, events } = createTab();
    await tab.connect(0);
    const planButton = tab.resultsTabButtons.get("plan");
    assert.equal(planButton.hidden, true, "Execution Plan tab is hidden until there is a plan");

    await tab.execute(null, true);
    assert.deepEqual({ ...executions.at(-1) }, { includeEstimatedExecutionPlanXml: true, includeActualExecutionPlanXml: false });
    assert.equal(elements.get("status-text").textContent, "Generating estimated execution plan…");
    events.resultSetAvailable({ resultSetSummary: planSummary(0) });
    events.resultSetUpdated({ resultSetSummary: planSummary(0), executionPlans: [samplePlan] });
    events.resultSetComplete({ resultSetSummary: { ...planSummary(0), complete: true } });
    events.queryComplete({ batchSummaries: [] });

    assert.equal(grids.length, 0, "Plan result sets do not create a grid");
    assert.equal(elements.get("status-rows").textContent, "0 rows");
    assert.deepEqual(planViews[0].plans, [samplePlan]);
    assert.equal(planButton.hidden, false);
    assert.equal(tab.showingPlan, true);
    assert.equal(planButton.getAttribute("aria-pressed"), "true");
    assert.equal(elements.get("status-text").textContent, "Estimated execution plan generated");

    await tab.execute(null, true);
    assert.equal(planViews[0].plans.length, 0, "Previous plans are cleared");
    assert.equal(planButton.hidden, true);
    assert.equal(tab.showingPlan, false);
    events.queryComplete({ batchSummaries: [] });
});

test("actual plans are only requested when enabled and are shown alongside the results without hiding them", async () => {
    const { app, createTab, executions, planViews, grids, elements } = setup();
    const { tab, events } = createTab();
    await tab.connect(0);
    await tab.execute(null);
    assert.deepEqual({ ...executions.at(-1) }, { includeEstimatedExecutionPlanXml: false, includeActualExecutionPlanXml: false });
    events.queryComplete({ batchSummaries: [] });

    app.settings.includeActualPlan = true;
    await tab.execute(null);
    assert.deepEqual({ ...executions.at(-1) }, { includeEstimatedExecutionPlanXml: false, includeActualExecutionPlanXml: true });
    events.resultSetAvailable({ resultSetSummary: summary(0, 0, 5) });
    events.resultSetAvailable({ resultSetSummary: planSummary(1) });
    // Later updates for the plan result set are still recognised even without the special action
    events.resultSetUpdated({ resultSetSummary: summary(0, 1, 0), executionPlans: [samplePlan] });
    events.queryComplete({ batchSummaries: [] });

    assert.equal(grids.length, 1);
    assert.equal(elements.get("status-rows").textContent, "5 rows");
    assert.equal(planViews[0].plans.length, 1);
    assert.equal(tab.resultsTabButtons.get("plan").hidden, false);
    assert.equal(tab.showingPlan, false, "Results stay visible when there are grids");

    await tab.execute(null, true);
    assert.equal(executions.at(-1).includeActualExecutionPlanXml, false, "Estimated plans never execute the query");
    events.queryComplete({ batchSummaries: [] });
});

for (const mode of ["grid", "text"]) {
    for (const [name, estimated, hasResult, error, expected] of [
        ["actual plan without results", false, false, false, "messages"],
        ["actual plan with results", false, true, false, "results"],
        ["actual plan with results and error", false, true, true, "messages"],
        ["actual plan without results and error", false, false, true, "messages"],
        ["estimated plan", true, false, false, "plan"],
        ["estimated plan with error", true, false, true, "messages"],
    ]) {
        test(`${name} defaults to ${expected} in ${mode} mode`, async () => {
            const { app, createTab } = setup();
            app.settings.includeActualPlan = true;
            const { tab, events } = createTab();
            await tab.connect(0);
            tab.resultsMode = mode;
            await tab.execute(null, estimated);
            assert.equal(tab.resultsTabButtons.get("results").hidden, true, "Results tab is hidden until a result set arrives");
            assert.equal(tab.view, "messages");
            if (hasResult) events.resultSetAvailable({ resultSetSummary: summary(0, 0, 0) });
            const plan = planSummary(hasResult ? 1 : 0);
            events.resultSetAvailable({ resultSetSummary: plan });
            events.resultSetUpdated({ resultSetSummary: plan, executionPlans: [samplePlan] });
            if (error) events.message({ message: { message: "Query failed", isError: true } });
            if (!estimated && hasResult) tab.showResultsView("plan");
            events.queryComplete({ batchSummaries: [] });
            assert.equal(tab.view, expected);
            assert.equal(tab.resultsTabButtons.get("results").hidden, !hasResult);
            assert.equal(tab.resultsTabButtons.get("plan").hidden, false, "Actual plans remain available for manual selection");
        });
    }
}

test("the selected plan node is shown in the Properties panel only while the active tab shows its plan", async () => {
    const { app, createTab, planViews, elements } = setup();
    const panel = elements.get("properties-grid");
    assert.match(panel.textContent, /Select an execution plan node/);

    const { tab, events } = createTab();
    await tab.connect(0);
    await tab.execute(null, true);
    events.resultSetAvailable({ resultSetSummary: planSummary(0) });
    events.resultSetUpdated({ resultSetSummary: planSummary(0), executionPlans: [samplePlan] });
    events.queryComplete({ batchSummaries: [] });

    planViews[0].select({ ...samplePlan.root, name: "SELECT\r\naccount" });
    assert.equal(elements.get("properties-title").textContent, "SELECT");
    assert.equal(panel.querySelector(".property-name").textContent, samplePlan.root.properties[0].name);
    assert.equal(panel.querySelector(".property-value").textContent, samplePlan.root.properties[0].value);

    tab.resultsTabButtons.get("messages").events.click();
    assert.match(panel.textContent, /Select an execution plan node/);
    tab.resultsTabButtons.get("plan").events.click();
    assert.equal(elements.get("properties-title").textContent, "SELECT");

    const other = createTab();
    app.activeTab = tab;
    planViews[1].select(samplePlan.root);
    assert.equal(elements.get("properties-title").textContent, "SELECT", "Background tabs don't update the panel");
});

test("Properties pane pins like Object Explorer and saves its own setting", async () => {
    const { app, elements, savedSettings } = setup();
    app.settings = { ...app.settings, propertiesPinned: false };
    const pane = elements.get("properties");
    const tab = elements.get("properties-tab");
    const pin = elements.get("properties-pin");
    assert.equal(pane.hidden, true);
    assert.equal(tab.hidden, false);
    tab.events.click();
    assert.equal(pane.hidden, false);
    assert.equal(pane.classes.has("auto-hide"), true);
    await pin.events.click();
    assert.equal(pane.classes.has("auto-hide"), false);
    assert.deepEqual(savedSettings[0], { objectExplorerPinned: true, batchSize: 100, includeActualPlan: false, propertiesPinned: true });
    assert.equal(pin.getAttribute("aria-label"), "Unpin Properties");
});

test("context settings update declarative panes without recreating their contents or losing widths", () => {
    const { app, elements, savedSettings } = setup(false);
    const explorer = app.objectExplorer;
    const panel = elements.get("properties-grid");
    const pane = elements.get("object-explorer");
    const tree = elements.get("explorer-tree");
    pane.style.width = "320px";
    const item = document.createElement("div");
    item.tabIndex = 0;
    tree.appendChild(item);
    elements.get("explorer-tab").events.click();
    assert.equal(pane.hidden, false);
    assert.equal(document.activeElement, item);
    runInAction(() => { app.settings = { ...app.settings, includeActualPlan: true }; });
    assert.equal(pane.hidden, false, "Unrelated settings must not collapse a flyout");
    runInAction(() => { app.settings = { ...app.settings, objectExplorerPinned: true, propertiesPinned: true }; });
    assert.equal(pane.classList.contains("auto-hide"), false);
    assert.equal(elements.get("explorer-tab").hidden, true);
    assert.equal(elements.get("properties").hidden, false);
    runInAction(() => { app.settings = { ...app.settings, objectExplorerPinned: false }; });
    assert.equal(pane.hidden, true);
    assert.equal(pane.style.width, "320px");
    assert.equal(elements.get("explorer-tree"), tree);
    assert.equal(tree.firstChild, item);
    assert.equal(app.objectExplorer, explorer);
    assert.equal(elements.get("properties-grid"), panel);
    assert.equal(savedSettings.length, 0, "Rendering and applying settings must not persist them again");
    assert.equal("explorerPane" in app, false);
    assert.equal("propertiesPanel" in app, false);
});

test("declarative pane resize directions, limits and unmount cleanup preserve their controllers", () => {
    const { app, elements, window, document } = setup();
    const explorer = app.objectExplorer;
    const pane = elements.get("object-explorer");
    const properties = elements.get("properties");
    pane.getBoundingClientRect = properties.getBoundingClientRect = () => ({ width: 320 });
    Object.defineProperty(document.body, "clientWidth", { value: 1000, configurable: true });
    const move = x => flushSync(() => window.dispatchEvent(new window.MouseEvent("mousemove", { clientX: x })));
    const up = () => flushSync(() => window.dispatchEvent(new window.MouseEvent("mouseup")));
    elements.get("explorer-splitter").events.mousedown({ clientX: 100 });
    move(150);
    assert.equal(pane.style.width, "370px");
    move(-500);
    assert.equal(pane.style.width, "160px");
    move(1500);
    assert.equal(pane.style.width, "700px");
    up();
    move(0);
    assert.equal(pane.style.width, "700px");
    elements.get("properties-splitter").events.mousedown({ clientX: 100 });
    move(150);
    assert.equal(properties.style.width, "270px", "Right pane resizes in the opposite direction");
    assert.equal(document.body.classList.contains("resizing-pane"), true);
    flushSync(() => window.dispatchEvent(new window.Event("pagehide")));
    assert.equal(document.body.classList.contains("resizing-pane"), false);
    move(300);
    assert.equal(properties.style.width, "270px", "Unmount removes the pending mousemove handler");
    assert.equal(app.objectExplorer, explorer, "The app retains ownership of its controller");
    assert.equal(explorer.disposed, true);
    const snapshots = explorer.snapshots.length;
    runInAction(() => { app.connections.all = []; });
    assert.equal(explorer.snapshots.length, snapshots, "Unmount disposes explorer connection observation");
});

test("pane separators resize with the keyboard in physical directions and expose their values", () => {
    const { elements, document } = setup();
    Object.defineProperty(document.body, "clientWidth", { value: 1000, configurable: true });
    for (const [paneId, splitterId, direction] of [
        ["object-explorer", "explorer-splitter", 1],
        ["properties", "properties-splitter", -1],
    ]) {
        const pane = elements.get(paneId);
        const splitter = elements.get(splitterId);
        pane.style.width = "320px";
        pane.getBoundingClientRect = () => ({ width: parseFloat(pane.style.width) });
        flushSync(() => splitter.focus());
        assert.equal(document.activeElement, splitter);
        assert.equal(splitter.getAttribute("role"), "separator");
        assert.equal(splitter.getAttribute("aria-controls"), paneId);
        assert.equal(splitter.getAttribute("aria-valuenow"), "320");
        assert.equal(splitter.getAttribute("aria-valuemax"), "700");
        const key = value => {
            const event = new window.KeyboardEvent("keydown", { key: value, bubbles: true, cancelable: true });
            flushSync(() => splitter.dispatchEvent(event));
            return event;
        };
        assert.equal(key("ArrowRight").defaultPrevented, true);
        assert.equal(pane.style.width, `${320 + direction * 10}px`);
        assert.equal(splitter.getAttribute("aria-valuenow"), String(320 + direction * 10));
        key("ArrowLeft");
        assert.equal(pane.style.width, "320px");
        key("End");
        assert.equal(pane.style.width, "700px");
        assert.equal(splitter.getAttribute("aria-valuenow"), "700");
        key("Home");
        assert.equal(pane.style.width, "160px");
        assert.equal(splitter.getAttribute("aria-valuenow"), "160");
        assert.equal(key("Tab").defaultPrevented, false);
    }
});

test("pane separator maximum includes the pane's CSS width constraint", () => {
    const { elements, document } = setup();
    Object.defineProperty(document.body, "clientWidth", { value: 1000, configurable: true });
    const pane = elements.get("object-explorer");
    const splitter = elements.get("explorer-splitter");
    Object.defineProperty(pane.parentElement, "clientWidth", { value: 800, configurable: true });
    pane.style.width = "320px";
    pane.style.maxWidth = "60%";
    pane.getBoundingClientRect = () => ({ width: parseFloat(pane.style.width) });
    flushSync(() => splitter.focus());
    assert.equal(splitter.getAttribute("aria-valuemax"), "480");
    splitter.events.keydown({ key: "End" });
    assert.equal(pane.style.width, "480px");
    assert.equal(splitter.getAttribute("aria-valuenow"), "480");
});

test("restoring edited files normalizes all line ending forms for the saved baseline", async () => {
    const { app, window } = setup();
    window.toolboxAPI = { fileSystem: { readText: async () => "one\r\ntwo\rthree\nfour" } };
    const saved = [];
    const tab = { setFile: filename => saved.push(filename), markSaved: value => saved.push(value) };
    app.addTab = (query, slot) => { saved.push(query, slot); return tab; };
    const result = await app.restoreTab({ filename: "query.sql", query: "changed", connectionId: null, dirty: true });
    assert.equal(result, tab);
    assert.deepEqual(saved, ["changed", undefined, "query.sql", "one\ntwo\nthree\nfour"]);
});

test("pane controls wait for settings to load and observe the loaded pin preferences", () => {
    const { app, elements, savedSettings } = setup();
    runInAction(() => { app.settingsReady = false; });
    assert.equal(elements.get("explorer-pin").disabled, true);
    assert.equal(elements.get("properties-tab").disabled, true);
    runInAction(() => {
        app.settings = { ...app.settings, objectExplorerPinned: false, propertiesPinned: true };
        app.settingsReady = true;
    });
    assert.equal(elements.get("explorer-pin").disabled, false);
    assert.equal(elements.get("object-explorer").hidden, true);
    assert.equal(elements.get("explorer-tab").hidden, false);
    assert.equal(elements.get("properties").hidden, false);
    assert.equal(savedSettings.length, 0);
});

test("the Properties pin preference defaults to unpinned", async () => {
    let stored;
    const { loadSettings } = load("settings.ts", {}, {
        window: { toolboxAPI: { settings: { get: async () => stored, set: async () => {} } } },
    });
    assert.equal((await loadSettings()).propertiesPinned, false);
    stored = { propertiesPinned: true };
    assert.equal((await loadSettings()).propertiesPinned, true);
    stored = { propertiesPinned: "yes" };
    assert.equal((await loadSettings()).propertiesPinned, false);
});

test("Include Actual Plan is saved in user settings and applies to every query tab", async () => {
    const { app, createTab, elements, executions, savedSettings } = setup();
    app.bindToolbar();
    const button = elements.get("btn-actual-plan");
    assert.equal(button.getAttribute("aria-pressed"), "false");

    await button.events.click();
    assert.equal(button.getAttribute("aria-pressed"), "true");
    assert.deepEqual(savedSettings.at(-1), { objectExplorerPinned: true, batchSize: 100, includeActualPlan: true });

    const { tab } = createTab();
    await tab.connect(0);
    await tab.execute(null);
    assert.equal(executions.at(-1).includeActualExecutionPlanXml, true);

    await button.events.click();
    assert.equal(button.getAttribute("aria-pressed"), "false");
    assert.equal(savedSettings.at(-1).includeActualPlan, false);
});

test("query tabs track dirty state, saved content, undo-to-saved text, and file names", () => {
    const { app, createTab } = setup();
    const { tab } = createTab();

    assert.equal(tab.isDirty, false);
    tab.model.setValue("SELECT 1");
    assert.equal(tab.isDirty, true);
    tab.markSaved("SELECT 1");
    assert.equal(tab.isDirty, false);
    tab.model.setValue("SELECT 2");
    assert.equal(tab.isDirty, true);
    tab.model.setValue("SELECT 1");
    assert.equal(tab.isDirty, false);

    tab.setFile("C:\\queries\\accounts.sql");
    assert.equal(tab.title, "accounts.sql");
    assert.equal(tab.filePath, "C:\\queries\\accounts.sql");
});

test("FetchXML preview tabs use XML models, are read-only, and do not register SQL documents", () => {
    const { createTab, modelLanguages, listeners } = setup();
    const { tab, events } = createTab({ language: "xml", readOnly: true, isFetchXmlPreview: true });

    assert.equal(modelLanguages.at(-1), "xml");
    assert.equal(tab.readOnly, true);
    assert.equal(tab.isFetchXmlPreview, true);
    assert.equal(events, undefined);
    assert.equal(listeners.size, 0);
});

test("the Include Actual Plan preference defaults to off", async () => {
    let stored;
    const { loadSettings } = load("settings.ts", {}, {
        window: { toolboxAPI: { settings: { get: async () => stored, set: async () => {} } } },
    });
    assert.equal((await loadSettings()).includeActualPlan, false);
    stored = { includeActualPlan: true };
    assert.equal((await loadSettings()).includeActualPlan, true);
    stored = { includeActualPlan: 1 };
    assert.equal((await loadSettings()).includeActualPlan, false);
});

test("toolbar commands have the requested order, accessible icon buttons, split menus and credit link", () => {
    setup();
    const toolbar = document.querySelector(".toolbar");
    const commands = ["connection-select", "btn-new", "btn-open", "btn-save", "btn-run", "btn-cancel",
        "btn-estimated-plan", "btn-edit-fetchxml", "btn-convert", "btn-actual-plan", "btn-results-text",
        "btn-results-grid", "btn-format", "btn-settings"];
    const actual = Array.from(toolbar.querySelectorAll("[id]"), element => element.id).filter(id => commands.includes(id));
    assert.deepEqual(actual, commands);
    for (const id of ["btn-open", "btn-save", "btn-cancel", "btn-estimated-plan", "btn-edit-fetchxml",
        "btn-actual-plan", "btn-results-text", "btn-results-grid"]) {
        const button = toolbar.querySelector(`#${id}`);
        assert.ok(button.getAttribute("aria-label"));
        assert.ok(button.classList.contains("icon-only"));
        assert.equal(button.textContent.trim(), "");
    }
    for (const id of ["save-menu", "convert-menu", "format-menu"])
        assert.equal(toolbar.querySelector(`#${id}[role="menu"]`).hidden, true);
    assert.equal(toolbar.querySelector("a").href, "https://markcarrington.dev/sql-4-cds/");
    assert.equal(toolbar.querySelector("a").textContent, "SQL 4 CDS by Mark Carrington");
});

test("toolbar enables transformations only for suitable tabs and keeps FetchXML Studio in place", () => {
    const { app, createTab, elements } = setup();
    const { tab } = createTab();
    assert.equal(elements.get("btn-format").disabled, false);
    assert.equal(elements.get("btn-convert").disabled, true);
    assert.equal(elements.get("btn-display-names").disabled, true);
    assert.equal(elements.get("btn-edit-fetchxml").disabled, true);
    assert.notEqual(elements.get("btn-edit-fetchxml").hidden, true);
    runInAction(() => { tab.connected = true; });
    assert.equal(elements.get("btn-convert").disabled, false);
    assert.equal(elements.get("btn-display-names").disabled, false);
    runInAction(() => { tab.running = true; });
    assert.equal(elements.get("btn-convert").disabled, true);
    assert.equal(elements.get("btn-format").disabled, true);
    createTab({ language: "xml", readOnly: true, isFetchXmlPreview: true });
    assert.equal(elements.get("btn-edit-fetchxml").disabled, false);
    assert.equal(elements.get("btn-results-text").disabled, true);
    assert.equal(elements.get("btn-format").disabled, true);
    assert.equal(elements.get("btn-save-menu").disabled, true);
});

test("FetchXML Studio can edit the selected FetchXML plan node", () => {
    const { app, createTab, elements, planViews } = setup();
    createTab();
    const fetchXml = '<fetch><entity name="account" /></fetch>';
    planViews[0].select({ name: "FetchXML Scan", nodeType: "FetchXmlScan", properties: [{ name: "FetchXML", value: fetchXml }] });
    runInAction(() => { app.activeTab.view = "plan"; });
    assert.equal(app.fetchXmlForEditing, fetchXml);
    assert.equal(elements.get("btn-edit-fetchxml").disabled, false);
    planViews[0].select({ name: "Sort", nodeType: "Sort" });
    assert.equal(elements.get("btn-edit-fetchxml").disabled, true);
});

test("split menus support keyboard navigation, Escape and outside dismissal", () => {
    const { createTab, elements, document } = setup();
    createTab();
    const toggle = elements.get("btn-save-menu");
    const menu = document.getElementById("save-menu");
    assert.equal(menu.tabIndex, -1, "Menus must be programmatically focusable without adding a tab stop");
    const saveAs = elements.get("btn-save-as");
    toggle.events.keydown({ key: "ArrowDown", preventDefault() {} });
    assert.equal(menu.hidden, false);
    assert.equal(toggle.getAttribute("aria-expanded"), "true");
    assert.equal(document.activeElement, saveAs);
    flushSync(() => menu.focus());
    assert.equal(document.activeElement, menu);
    menu.events.keydown({ key: "Escape", preventDefault() {} });
    assert.equal(menu.hidden, true);
    assert.equal(document.activeElement, toggle);
    toggle.events.click();
    document.events.pointerdown({ target: new Element() });
    assert.equal(menu.hidden, true);
    assert.equal(toggle.getAttribute("aria-expanded"), "false");
});

test("received FetchXML uses the inherited connection and opens editable SQL without executing it", async () => {
    const { app, client, registry, window, executions, createTab } = setup();
    const { tab } = createTab();
    const fetchXml = '<fetch><entity name="account"><attribute name="name" /></entity></fetch>';
    window.toolboxAPI = { invocation: { getLaunchContext: async () => ({ fetchXml }) } };
    registry.all = [{ slot: 0 }, { slot: 1 }];
    const calls = [];
    registry.register = async (slot) => { calls.push(["register", slot]); };
    client.transformQuery = async (...args) => {
        calls.push(["transform", ...args]);
        return ["SELECT name FROM account"];
    };
    app.addTab = (...args) => { calls.push(["addTab", ...args]); };
    assert.equal(await app.openLaunchQuery(), true);
    assert.deepEqual(calls, [
        ["register", 0],
        ["transform", "pptb://connection/0", fetchXml, "sql"],
        ["addTab", "SELECT name FROM account", 0],
    ]);
    assert.equal(app.activeTab, tab, "Existing tabs are not modified by conversion");
    assert.equal(executions.length, 0);
});

test("standalone launches do not convert queries or require a connection", async () => {
    for (const context of [null, {}, { unrelated: "data" }]) {
        const { app, window } = setup();
        window.toolboxAPI = { invocation: { getLaunchContext: async () => context } };
        assert.equal(await app.openLaunchQuery(), false);
    }
});

test("MCP execution connects, requires approval, and returns results only after completion", async () => {
    for (const approved of [false, true]) {
        const { app, client, registry, window, createTab } = setup();
        const { tab, events } = createTab();
        const calls = [];
        const returned = [];
        window.toolboxAPI = { invocation: {
            getLaunchContext: async () => ({ sql: "SELECT name FROM account", execute: true, __pptb: { expectsResponse: true } }),
            returnData: async result => { returned.push(result); },
        } };
        registry.all = [{ slot: 0 }];
        registry.register = async () => {};
        app.addTab = (sql, slot, connect) => {
            assert.equal(sql, "SELECT name FROM account");
            assert.equal(slot, 0);
            assert.equal(connect, false);
            return tab;
        };
        app.confirmInvocation = async target => { assert.equal(target, tab); return approved; };
        app.saveSessionNow = async () => {};
        client.executeDocumentSelection = async (...args) => {
            calls.push(args);
            events.message({ message: { isError: false, message: "(1 row affected)" } });
            events.queryComplete({ batchSummaries: [] });
        };
        await app.openLaunchQuery();
        assert.equal(calls.length, approved ? 1 : 0);
        assert.equal(returned.length, 1);
        assert.equal(returned[0].status, approved ? "success" : "cancelled");
        if (approved) {
            assert.equal(calls[0][3], false, "MCP captures grid rows even if text mode is selected");
            assert.equal(calls[0][4], true, "MCP forces data modification confirmations");
            assert.equal(returned[0].messages[0].message, "(1 row affected)");
        }
    }
});

test("MCP query completion collects results, propagates confirmation and blocks concurrent reruns", async () => {
    const { client, createTab, app } = setup();
    const { tab, events } = createTab();
    tab.resultsMode = "text";
    await tab.connect(0);
    let requested;
    client.executeDocumentSelection = async (...args) => { requested = args; };
    client.subset = async () => ({ resultSubset: { rowCount: 1, rows: [[{ displayValue: "Contoso", isNull: false }]] } });
    let confirmation;
    app.confirm = params => { confirmation = params; };
    const execution = tab.executeForInvocation(4096);
    while (!requested) await new Promise(resolve => setImmediate(resolve));
    assert.equal(requested[3], false);
    assert.equal(requested[4], true);
    await assert.rejects(tab.execute(null), /MCP invocation/);
    events.confirmation({ ownerUri: tab.uri, msg: "Delete?" });
    assert.equal(confirmation.msg, "Delete?");
    events.queryComplete({ batchSummaries: [{
        resultSetSummaries: [{ batchId: 0, id: 0, rowCount: 1, complete: true, columnInfo: [{ columnName: "name" }] }],
    }] });
    const result = await execution;
    assert.equal(result.resultSets[0].rows[0][0], "Contoso");
    assert.equal(result.status, "success");
});

test("MCP two-way conversion returns SQL without executing, while one-way execution does not return data", async () => {
    for (const execute of [false, true]) {
        const { app, registry, client, window } = setup();
        registry.all = [{ slot: 0 }];
        registry.register = async () => {};
        const returned = [];
        window.toolboxAPI = { invocation: {
            getLaunchContext: async () => ({
                fetchXml: "<fetch />", execute, __pptb: { expectsResponse: !execute },
            }),
            returnData: async result => returned.push(result),
        } };
        client.transformQuery = async () => ["SELECT name FROM account"];
        let executed = false;
        app.addTab = () => ({
            connect: async () => {},
            executeForInvocation: async () => { executed = true; return { status: "success" }; },
        });
        app.saveSessionNow = async () => {};
        app.confirmInvocation = async () => true;
        assert.equal(await app.openLaunchQuery(), true);
        assert.equal(executed, execute);
        assert.equal(returned.length, execute ? 0 : 1);
        if (!execute) assert.equal(returned[0].sql[0], "SELECT name FROM account");
    }
});

test("MCP connection failures return explicit errors without attempting execution", async () => {
    const { app, registry, window } = setup();
    const returned = [];
    const notifications = [];
    window.toolboxAPI = {
        invocation: {
            getLaunchContext: async () => ({ sql: "DELETE FROM account", execute: true, __pptb: { expectsResponse: true } }),
            returnData: async result => returned.push(result),
        },
        utils: { showNotification: async notification => notifications.push(notification) },
    };
    registry.all = [{ slot: 0 }];
    registry.register = async () => { throw new Error("Connection failed"); };
    app.addTab = () => assert.fail("Must not open or execute on connection failure");
    assert.equal(await app.openLaunchQuery(), false);
    assert.equal(returned[0].status, "error");
    assert.match(returned[0].error, /Connection failed/);
    assert.equal(notifications.length, 1);
});

test("MCP execution resolves cancellation and rejects engine failure without hanging", async () => {
    for (const stop of [false, true]) {
        const { client, createTab } = setup();
        const { tab, events } = createTab();
        await tab.connect(0);
        let requested = false;
        client.executeDocumentSelection = async () => { requested = true; };
        const execution = tab.executeForInvocation(4096);
        while (!requested) await new Promise(resolve => setImmediate(resolve));
        if (stop) {
            tab.engineStopped("Worker stopped");
            await assert.rejects(execution, /Worker stopped/);
        } else {
            await tab.cancel();
            events.queryComplete({ batchSummaries: [] });
            assert.equal((await execution).status, "cancelled");
        }
    }
});

test("invalid incoming FetchXML and conversion failures are surfaced without opening SQL", async () => {
    for (const failure of ["invalid-type", "empty", "no-connection", "registration", "conversion", "launch"]) {
        const { app, client, registry, window } = setup();
        const notifications = [];
        window.toolboxAPI = {
            invocation: { getLaunchContext: async () => {
                if (failure === "launch") throw new Error("Cannot read launch context");
                return { fetchXml: failure === "invalid-type" ? 42 : failure === "empty" ? " " : "<fetch />" };
            } },
            utils: { showNotification: async (notification) => notifications.push(notification) },
        };
        registry.all = failure === "no-connection" ? [] : [{ slot: 0 }];
        registry.register = async () => {
            if (failure === "registration") throw new Error("Connection failed");
        };
        client.transformQuery = async () => { throw new Error("Invalid FetchXML"); };
        app.addTab = () => assert.fail("Conversion must not open a tab on failure");
        assert.equal(await app.openLaunchQuery(), false);
        assert.equal(notifications.length, 1, failure);
        assert.equal(notifications[0].title, "Unable to process incoming query");
    }
});

test("Save and Save As retain their distinct handlers", () => {
    const { app, createTab, elements } = setup();
    const { tab } = createTab();
    const calls = [];
    app.saveTab = (target, saveAs = false) => calls.push({ target, saveAs });
    app.bindToolbar();
    elements.get("btn-save").events.click();
    elements.get("btn-save-as").events.click();
    assert.equal(calls[0].target, tab);
    assert.equal(calls[0].saveAs, false);
    assert.equal(calls[1].saveAs, true);
});

test("format requests document formatting options, applies LSP edits with undo stops, and preserves concurrent edits", async () => {
    const { app, client, createTab } = setup();
    const { tab } = createTab();
    tab.model.setValue("select 1");
    const range = { isEmpty: () => false, selected: true };
    app.editor = { getSelection: () => range };
    let undoStops = 0;
    const edits = [];
    tab.model.pushStackElement = () => undoStops++;
    tab.model.pushEditOperations = (_selection, operations) => edits.push(operations);
    const calls = [];
    client.formatDocument = async (...args) => {
        calls.push(args);
        return [{ range: { start: { line: 0, character: 0 }, end: { line: 0, character: 8 } }, newText: "SELECT 1;" }];
    };
    await app.transformQuery("format");
    assert.equal(calls[0][0], tab.uri);
    assert.equal(calls[0][1].tabSize, 4);
    assert.equal(calls[0][1].insertSpaces, true);
    assert.equal(calls[0][1].addDisplayNames, false);
    assert.equal(undoStops, 2);
    assert.equal(edits[0][0].range.startLineNumber, 1);
    assert.equal(edits[0][0].range.startColumn, 1);
    assert.equal(edits[0][0].range.endColumn, 9);
    assert.equal(edits[0][0].text, "SELECT 1;");
    runInAction(() => { tab.connected = true; });
    await app.transformQuery("format", true);
    assert.equal(calls[1][1].addDisplayNames, true);

    const notifications = [];
    const state = setup();
    const second = state.createTab().tab;
    state.app.editor = { getSelection: () => null };
    state.window.toolboxAPI = { utils: { showNotification: async (notification) => notifications.push(notification) } };
    state.client.formatDocument = async () => {
        second.model.setValue("select 2");
        return [{ range: { start: { line: 0, character: 0 }, end: { line: 0, character: 0 } }, newText: "SELECT 1;" }];
    };
    await state.app.transformQuery("format");
    assert.equal(second.model.getValue(), "select 2");
    assert.match(notifications[0].body, /query changed/);
    assert.equal(state.app.transforming, false);
});

test("conversion remembers the selected target and opens read-only preview content", async () => {
    const { app, client, createTab, elements } = setup();
    const { tab } = createTab();
    runInAction(() => { tab.connected = true; });
    app.editor = { getSelection: () => null };
    const previews = [];
    app.openPreview = (...args) => previews.push(args);
    const calls = [];
    client.transformQuery = async (...args) => { calls.push(args); return ["let Source = 1 in Source"]; };
    app.convertTarget = "m";
    await app.transformQuery("convert");
    assert.equal(calls[0][2], "m");
    assert.deepEqual(previews[0], ["let Source = 1 in Source", "powerquery", "Power BI (M)"]);
    assert.equal(elements.get("btn-convert-m").getAttribute("aria-checked"), "true");
    assert.equal(elements.get("btn-convert").title, "Convert to Power BI (M)");
});

test("Power BI previews do not register SQL documents", () => {
    const { createTab, listeners } = setup();
    const { tab } = createTab({ language: "powerquery", readOnly: true });
    assert.equal(tab.readOnly, true);
    assert.equal(tab.isFetchXmlPreview, false);
    assert.equal(listeners.size, 0);
});

test("Results to Text is per-tab, remembered for new tabs and asks the language server for text results when the query is executed", async () => {
    const { app, client, createTab, grids, elements, savedSettings } = setup();
    const requests = [];
    client.executeDocumentSelection = async (_uri, _selection, _planOptions, resultsToText) => { requests.push(resultsToText); };
    const { tab, events } = createTab();
    app.setResultsMode("text");
    assert.equal(elements.get("btn-results-text").getAttribute("aria-pressed"), "true");
    await tab.connect(0);
    await tab.execute(null);
    events.message({ message: { message: "Name    Value\n------- -----\nContoso NULL ", isError: false, rowCount: 1 } });
    events.message({ message: { message: "Fabrikam 1   \nNorthwind 2  ", isError: false, rowCount: 2 } });
    events.queryComplete({ batchSummaries: [{ hasError: false, resultSetSummaries: [] }] });
    assert.equal(grids.length, 0);
    assert.equal(tab.messagesPane.hidden, false);
    assert.equal(JSON.stringify(tab.messagesPane.children.map((line) => line.textContent)),
        JSON.stringify(["Name    Value", "------- -----", "Contoso NULL ", "Fabrikam 1   ", "Northwind 2  "]),
        "Each line is shown separately so line numbers are correct");
    assert.equal(tab.totalRowCount, 3, "Rows sent as text count towards the row count");
    await tab.execute(null, true);
    assert.equal(tab.totalRowCount, 0);
    events.queryComplete({ batchSummaries: [{ hasError: false, resultSetSummaries: [] }] });
    assert.equal(savedSettings.at(-1).resultsToText, true, "The selected mode is saved in user settings");
    const textTab = createTab().tab;
    assert.equal(textTab.resultsMode, "text", "New tabs use the most recently selected mode");
    app.activeTab = tab;
    app.setResultsMode("grid");
    assert.equal(savedSettings.at(-1).resultsToText, false);
    assert.equal(textTab.resultsMode, "text", "Changing the mode only affects the active tab");
    await tab.execute(null);
    assert.deepEqual(requests, [true, false, false], "Estimated plans and grid mode never request text results");
    const second = createTab().tab;
    assert.equal(second.resultsMode, "grid");
});

test("the Results to Text preference defaults to off", async () => {
    let stored;
    const { loadSettings } = load("settings.ts", {}, {
        window: { toolboxAPI: { settings: { get: async () => stored, set: async () => {} } } },
    });
    assert.equal((await loadSettings()).resultsToText, false);
    stored = { resultsToText: true };
    assert.equal((await loadSettings()).resultsToText, true);
    stored = { resultsToText: "yes" };
    assert.equal((await loadSettings()).resultsToText, false);
});

test("each completed grid exports its own entire result set through the native Save As dialog", async () => {
    const { app, client, createTab, grids, window } = setup();
    const dialogs = [];
    const saved = [];
    window.toolboxAPI = {
        fileSystem: { saveFile: async (...args) => { dialogs.push(args); return "C:\\exports\\chosen.file"; } },
        utils: { showNotification: async () => { assert.fail("Unexpected export error"); } },
    };
    client.saveResults = async (...args) => saved.push(args);
    const { tab, events } = createTab();
    tab.title = "Accounts.sql";
    await tab.connect(0);
    await tab.execute(null);
    for (const id of [0, 1]) events.resultSetAvailable({ resultSetSummary: summary(2, id, 10000) });
    assert.equal(grids[0].exportEnabled, false);
    assert.equal(grids[1].exportEnabled, false);
    events.queryComplete({ batchSummaries: [{ hasError: false, resultSetSummaries: [] }] });
    assert.equal(grids[0].exportEnabled, true);
    assert.equal(grids[1].exportEnabled, true);
    const formats = [["Csv", "CSV", "csv"], ["Excel", "Excel", "xlsx"], ["Json", "JSON", "json"],
        ["Markdown", "Markdown", "md"], ["Xml", "XML", "xml"]];
    app.activeTab = null;
    for (const [format, label, extension] of formats) {
        await grids[1].onExport(format);
        assert.equal(dialogs.at(-1)[0], `Accounts-results-3-2.${extension}`);
        assert.equal(dialogs.at(-1)[1], "");
        assert.equal(dialogs.at(-1)[2][0].name, label);
        assert.equal(dialogs.at(-1)[2][0].extensions[0], extension);
        assert.deepEqual(saved.at(-1), [tab.uri, 2, 1, "C:\\exports\\chosen.file", format]);
    }
    await grids[0].onExport("Csv");
    assert.equal(saved.at(-1)[2], 0);
    assert.equal(tab.gridStatus, "Results exported to C:\\exports\\chosen.file");
    assert.equal(tab.gridStatusIsError, false);
});

test("export cancellation sends no LSP request and filename or worker errors are visible", async () => {
    const { client, createTab, grids, window } = setup();
    const notifications = [];
    let mode = "cancel";
    const saves = [];
    window.toolboxAPI = {
        fileSystem: { saveFile: async () => {
            if (mode === "dialog-error") throw new Error("Dialog failed");
            return mode === "cancel" ? null : "C:\\results.xlsx";
        } },
        utils: { showNotification: async (notification) => notifications.push(notification) },
    };
    client.saveResults = async (...args) => { saves.push(args); throw new Error("Disk full"); };
    const { tab, events } = createTab();
    events.resultSetAvailable({ resultSetSummary: summary(0, 0, 1) });
    await grids[0].onExport("Excel");
    assert.equal(saves.length, 0);
    assert.equal(notifications.length, 0);
    mode = "dialog-error";
    await grids[0].onExport("Excel");
    assert.match(tab.gridStatus, /Dialog failed/);
    assert.equal(tab.gridStatusIsError, true);
    assert.equal(notifications.at(-1).type, "error");
    mode = "worker-error";
    await grids[0].onExport("Excel");
    assert.match(tab.gridStatus, /Disk full/);
    assert.match(notifications.at(-1).body, /Disk full/);
});

test("exports never save replacement query results after the filename dialog or tab disposal", async () => {
    const { client, createTab, grids, window } = setup();
    const notifications = [];
    let choose;
    window.toolboxAPI = {
        fileSystem: { saveFile: () => new Promise(resolve => { choose = resolve; }) },
        utils: { showNotification: async (notification) => notifications.push(notification) },
    };
    client.saveResults = async () => assert.fail("Stale results must never be exported");
    const { tab, events } = createTab();
    events.resultSetAvailable({ resultSetSummary: summary(0, 0, 1) });
    const pending = grids[0].onExport("Json");
    await tab.clearResults();
    choose("C:\\results.json");
    await pending;
    assert.match(notifications[0].body, /query results changed/);
    await grids[0].onExport("Json");
    assert.match(notifications[1].body, /no longer available/);
});
