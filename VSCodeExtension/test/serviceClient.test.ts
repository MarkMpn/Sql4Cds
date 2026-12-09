import assert from "node:assert/strict";
import { createRequire } from "node:module";
import test from "node:test";
import vm from "node:vm";
import { buildSync } from "esbuild";

const script = buildSync({
  entryPoints: ["src/serviceClient.ts"], bundle: true, write: false, platform: "node",
  format: "cjs", external: ["vscode", "vscode-languageclient/node"]
}).outputFiles[0].text;

function fixture(failure?: Error, settings: Record<string, unknown> = {}, telemetryEnabled = true, telemetryLevel = "all") {
  const calls: string[] = [];
  const requests: { method: string; params: unknown }[] = [];
  const notifications = new Map<string, (params: { type: number; message: string }) => void>();
  const visible: { type: string; message: string }[] = [];
  const logged: { type: string; message: string }[] = [];
  let initialized = false;
  const State = { Stopped: 1, Running: 2, Starting: 3 };
  const nodeRequire = createRequire(__filename);
  class LanguageClient {
    outputChannel = { appendLine: (message: string) => logged.push({ type: "log", message }) };
    onNotification(method: string, handler: (params: { type: number; message: string }) => void): void {
      notifications.set(method, handler);
    }
    error(message: string): void { logged.push({ type: "error", message }); }
    warn(message: string): void { logged.push({ type: "warning", message }); }
    info(message: string): void { logged.push({ type: "info", message }); }
    state = State.Stopped;
    private starting: Promise<void> | undefined;
    start(): Promise<void> {
      if (this.starting) return this.starting;
      this.state = State.Starting;
      initialized = false;
      calls.push("initialize");
      this.starting = Promise.resolve().then(() => {
        initialized = true;
        this.state = State.Running;
        calls.push("initialized");
      });
      return this.starting;
    }
    async stop(): Promise<void> {
      this.starting = undefined;
      this.state = State.Stopped;
    }
    async sendRequest(method: string, params: unknown): Promise<unknown> {
      // Mirrors vscode-languageclient, which awaits start() before every request.
      await this.start();
      assert.equal(initialized, true);
      calls.push(method);
      requests.push({ method, params });
      if (failure) throw failure;
      return null;
    }
  }
  const module = { exports: {} as typeof import("../src/serviceClient") };
  vm.runInNewContext(script, {
    module, exports: module.exports,
    require: (name: string) => name === "vscode" ? {
      env: { isTelemetryEnabled: telemetryEnabled },
      workspace: { getConfiguration: (section?: string) => ({
        get: (key: string) => section === "telemetry" && key === "telemetryLevel" ? telemetryLevel : settings
      }) },
      window: {
        showErrorMessage: (message: string) => { visible.push({ type: "error", message }); },
        showWarningMessage: (message: string) => { visible.push({ type: "warning", message }); }
      }
    } : name === "vscode-languageclient/node" ? {
      LanguageClient, LogMessageNotification: { type: "window/logMessage" },
      MessageType: { Error: 1, Warning: 2, Info: 3, Log: 4 }, State
    } : nodeRequire(name)
  });
  const client = new module.exports.Sql4CdsLanguageClient("1.2.3", { command: "unused" }, { documentSelector: [] });
  const service: import("../src/serviceClient").Sql4CdsService = Object.create(module.exports.Sql4CdsService.prototype);
  Object.defineProperty(service, "client", { value: client, configurable: true });
  return { client, service, calls, requests, notifications, visible, logged, getServiceSettings: module.exports.getServiceSettings };
}

test("telemetry defaults on but respects explicit opt-out and every restrictive host level", () => {
  assert.equal(fixture().getServiceSettings().enableTelemetry, true);
  assert.equal(fixture(undefined, { enableTelemetry: false, includeDetailedErrorTelemetry: true }).getServiceSettings().enableTelemetry, false);
  assert.equal(fixture(undefined, { enableTelemetry: true }, false).getServiceSettings().enableTelemetry, false);
  for (const level of ["off", "crash", "error"]) {
    assert.equal(fixture(undefined, { enableTelemetry: true }, true, level).getServiceSettings().enableTelemetry, false);
  }
  const settings = { enableTelemetry: true, batchSize: 123, includeDetailedErrorTelemetry: true };
  const effective = fixture(undefined, settings, false).getServiceSettings();
  assert.equal(effective.batchSize, 123);
  assert.equal(effective.includeDetailedErrorTelemetry, true);
  assert.equal(settings.enableTelemetry, true, "Computing effective permissions must not overwrite saved preferences");
});

test("VS Code logs every server message and visibly notifies only warnings and errors", async () => {
  const { client, notifications, visible, logged } = fixture();
  await client.start();
  const receive = notifications.get("window/logMessage")!;
  for (const type of [1, 2, 3, 4]) receive({ type, message: `message ${type}` });
  assert.deepEqual(visible, [
    { type: "error", message: "message 1" }, { type: "warning", message: "message 2" }
  ]);
  assert.deepEqual(logged, [
    { type: "error", message: "message 1" }, { type: "warning", message: "message 2" },
    { type: "info", message: "message 3" }, { type: "log", message: "message 4" }
  ]);
});

test("VS Code requests capabilities after initialization on startup and restart", async () => {
  const { client, calls, requests } = fixture();
  await client.start();
  await client.start();
  await client.stop();
  await client.start();
  assert.deepEqual(calls, [
    "initialize", "initialized", "capabilities/list",
    "initialize", "initialized", "capabilities/list"
  ]);
  assert.equal(requests.length, 2);
  for (const request of requests) {
    assert.equal(request.method, "capabilities/list");
    assert.equal(JSON.stringify(request.params), JSON.stringify({ hostName: "VS Code", hostVersion: "1.2.3" }));
  }
});

test("VS Code capabilities request failures propagate from startup", async () => {
  const failure = new Error("Capabilities unavailable");
  await assert.rejects(fixture(failure).client.start(), error => error === failure);
});

test("Object Explorer script generation forwards its request and propagates errors", async () => {
  const { service, requests } = fixture();
  await service.generateObjectExplorerScript("session", "path", "SELECT");
  assert.equal(requests.at(-1)?.method, "objectexplorer/generateScript");
  assert.equal(JSON.stringify(requests.at(-1)?.params), JSON.stringify({ sessionId: "session", nodePath: "path", action: "SELECT" }));
  const failure = new Error("Script generation failed");
  await assert.rejects(fixture(failure).service.generateObjectExplorerScript("session", "path", "SELECT"), error => error === failure);
  Object.defineProperty(service, "client", { value: undefined });
  await assert.rejects(service.generateObjectExplorerScript("session", "path", "SELECT"), /service has not started/);
});
