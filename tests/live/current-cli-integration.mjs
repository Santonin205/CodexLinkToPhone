import assert from "node:assert/strict";
import fs from "node:fs/promises";
import path from "node:path";
import http from "node:http";
import net from "node:net";
import readline from "node:readline";
import { spawn, execFile } from "node:child_process";
import { promisify } from "node:util";
import { fileURLToPath } from "node:url";
import { WebSocket } from "../fixtures/phone-websocket.mjs";
import { reducePhoneState } from "../../public/state/phone-state.js";

// 使用真实 CLI、代理和手机桥，本机模型桩只提供可重复的 Responses 输出。
const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../..");
const run = path.join(root, "tests/build/current-cli", String(Date.now()));
const home = path.join(run, "codex-home"), registry = path.join(run, "instances");
await fs.mkdir(home, { recursive: true });
await fs.mkdir(registry);
const cli = process.env.CODEX_COMPAT_CLI || path.join(process.env.USERPROFILE, ".vscode/extensions/openai.chatgpt-26.1111.21308/bin/windows-x86_64/codex.exe");
const proxyExe = process.env.PROXY_TEST_EXE || path.join(root, "proxy/dist/codex-phone.exe");
const bridgeExe = process.env.BRIDGE_TEST_EXE || path.join(root, "server/dist/codex-phone-bridge.exe");
const execute = promisify(execFile), children = [], sockets = [];
const evidence = {};
let modelRequests = 0;
const api = http.createServer(async (req, res) => {
  for await (const chunk of req) { /* 消费请求，不落盘提示词。 */ }
  const id = ++modelRequests;
  const item = { id: "message-" + id, type: "message", role: "assistant", status: "completed", content: [{ type: "output_text", text: "本机验证回复 " + id, annotations: [] }] };
  const response = { id: "response-" + id, object: "response", status: "completed", model: "compat-model", output: [item], usage: { input_tokens: 10, output_tokens: 5, total_tokens: 15 } };
  res.writeHead(200, { "Content-Type": "text/event-stream" });
  for (const event of [{ type: "response.created", response: { ...response, status: "in_progress", output: [] } },
    { type: "response.output_item.added", output_index: 0, item: { ...item, content: [], status: "in_progress" } },
    { type: "response.output_text.delta", item_id: item.id, output_index: 0, content_index: 0, delta: item.content[0].text },
    { type: "response.output_item.done", output_index: 0, item }, { type: "response.completed", response }])
    res.write("event: " + event.type + "\ndata: " + JSON.stringify(event) + "\n\n");
  res.end();
});
await new Promise(resolve => api.listen(0, "127.0.0.1", resolve));
await fs.writeFile(path.join(home, "config.toml"), `model = "compat-model"
model_provider = "compat"
approval_policy = "never"
sandbox_mode = "read-only"
[model_providers.compat]
name = "本机兼容验证"
base_url = "http://127.0.0.1:${api.address().port}/v1"
wire_api = "responses"
requires_openai_auth = false
`);
const delay = ms => new Promise(resolve => setTimeout(resolve, ms));
async function wait(read, label, timeout = 30000) {
  const deadline = Date.now() + timeout;
  while (Date.now() < deadline) { const value = await read(); if (value) return value; await delay(30); }
  throw new Error("等待超时：" + label);
}
function start(exe, args, extra = {}) {
  const child = spawn(exe, args, { cwd: run, windowsHide: true, stdio: ["pipe", "pipe", "pipe"], env: { ...process.env, CODEX_HOME: home, CODEX_PHONE_REPO_ROOT: root, CODEX_PROXY_REGISTRY: registry, CODEX_PHONE_AUTO_START: "0", ...extra } });
  child.errors = ""; child.stderr.on("data", data => { child.errors += data; }); child.stdin.on("error", () => {}); children.push(child); return child;
}
const facts = { cli: (await execute(cli, ["--version"], { windowsHide: true })).stdout.trim(), isolatedHome: true, remoteModelRequests: false };
try {
  const proxy = start(proxyExe, ["app-server"], { CODEX_PHONE_REAL_CODEX_EXE: cli, CODEX_PROXY_LOG: path.join(run, "proxy.log") });
  const messages = []; evidence.upstream = messages; let nextId = 0;
  readline.createInterface({ input: proxy.stdout }).on("line", line => messages.push(JSON.parse(line)));
  async function ask(method, params) { const id = ++nextId; proxy.stdin.write(JSON.stringify({ id, method, params }) + "\n"); const value = await wait(() => messages.find(m => m.id === id), method); assert(!value.error, JSON.stringify(value.error)); return value.result; }
  const init = await ask("initialize", { clientInfo: { name: "codex-phone-current-cli", version: "26.1111.21308" }, capabilities: { experimentalApi: true, extensions: { "openai/form": { form: {} } }, mcpServerOpenaiFormElicitation: true, requestAttestation: false } });
  proxy.stdin.write(JSON.stringify({ method: "initialized" }) + "\n"); facts.userAgent = init.userAgent;
  const thread = (await ask("thread/start", { cwd: run, model: "compat-model", modelProvider: "compat", historyMode: "paginated", approvalPolicy: "never", sandbox: "read-only" })).thread;
  const turn = (await ask("turn/start", { threadId: thread.id, input: [{ type: "text", text: "桌面原始消息", text_elements: [] }] })).turn;
  await wait(() => messages.find(m => m.method === "turn/completed" && m.params.turn.id === turn.id), "桌面完成");
  const listener = net.createServer(); await new Promise(resolve => listener.listen(0, "127.0.0.1", resolve)); const port = listener.address().port; await new Promise(resolve => listener.close(resolve));
  const token = "current-cli-isolated-test";
  const config = path.join(run, "phone-mode.ini");
  await fs.writeFile(config, `[phone]\nmode=relay\nlocal_host=127.0.0.1\nlocal_port=${port}\ntoken=${token}\n[relay]\nserver=127.0.0.1\nagent_port=8789\npublic_port=8788\nsecret=current-cli-isolated-secret-0123456789\nreconnect_delay_ms=500\n`);
  const bridge = start(bridgeExe, [], { CODEX_PHONE_STATE_DIR: path.join(run, "phone-data"), CODEX_PHONE_MODE_CONFIG: config, CODEX_PHONE_RELAY_DISABLED: "1", HOST: "127.0.0.1", PORT: String(port), CODEX_CWD: run, CODEX_MODEL: "compat-model" });
  bridge.stdout.resume();
  await wait(async () => { try { return (await (await fetch(`http://127.0.0.1:${port}/api/health?token=${token}`)).json()).codex.status === "connected"; } catch { return false; } }, "桥接连接");
  const phone = new WebSocket(`ws://127.0.0.1:${port}/ws?token=${token}&streamProtocol=1`); sockets.push(phone);
  const frames = []; evidence.phone = frames; let state;
  phone.on("message", data => {
    const frame = JSON.parse(data); frames.push(frame);
    if (["state", "state:patch", "stream:append", "stream:complete"].includes(frame.type)) {
      const reduced = reducePhoneState(state, frame);
      assert.notEqual(reduced.status, "gap", "测试客户端不能漏掉状态增量");
      state = reduced.state; evidence.lastState = state;
    }
  });
  await new Promise((resolve, reject) => { phone.once("open", resolve); phone.once("error", reject); });
  const send = value => phone.send(JSON.stringify(value));
  send({ type: "thread:open", threadId: thread.id });
  await wait(() => state?.currentThreadId === thread.id && !state.busy && state.messages.some(m => m.text === "桌面原始消息"), "手机完整历史");
  const edited = { type: "message:edit", requestId: "edit-current-cli", threadId: thread.id, threadRevision: state.threadRevision, turnId: turn.id, text: "手机修改后的唯一消息", images: [] };
  send(edited); send(edited);
  const result = await wait(() => frames.find(f => f.requestId === edited.requestId && f.type === "message:edit:result"), "编辑回执");
  assert.equal(result.ok, true, JSON.stringify(result));
  await wait(() => !state.busy && state.messages.some(m => m.text === edited.text), "编辑后的状态");
  assert(!state.messages.some(m => m.text === "桌面原始消息"));
  assert.equal(state.messages.filter(m => m.role === "user" && m.text === edited.text).length, 1);
  const history = await ask("thread/turns/list", { threadId: thread.id, limit: 100, itemsView: "full", sortDirection: "asc" });
  assert.equal(history.data.length, 1); assert.notEqual(history.data[0].id, turn.id);
  facts.phoneEdit = { duplicateRequestDeduplicated: true, replacedTurnRemoved: true, retainedTurns: history.data.length };
  send({ type: "message:send", requestId: "send-current-cli", threadId: thread.id, threadRevision: state.threadRevision, text: "手机继续发送", images: [] });
  const sent = await wait(() => frames.find(f => f.requestId === "send-current-cli" && f.type === "message:send:result"), "发送回执");
  assert.equal(sent.ok, true, JSON.stringify(sent));
  await wait(() => !state.busy && state.messages.some(m => m.text === "手机继续发送"), "手机发送完成");
  const final = await ask("thread/turns/list", { threadId: thread.id, limit: 100, itemsView: "full", sortDirection: "asc" }); assert.equal(final.data.length, 2);
  facts.phoneSend = true;
  send({ type: "thread:new", requestId: "new-current-cli", options: { cwd: run, model: "compat-model" } });
  await wait(() => !state.currentThreadId && frames.some(f => f.requestId === "new-current-cli" && f.ok), "手机新建准备");
  send({ type: "message:send", requestId: "new-send-current-cli", threadId: state.currentThreadId, threadRevision: state.threadRevision, text: "手机新建会话首条消息", images: [] });
  const created = await wait(() => frames.find(f => f.requestId === "new-send-current-cli" && f.type === "message:send:result"), "新建发送回执");
  assert.equal(created.ok, true, JSON.stringify(created));
  await wait(() => state.currentThreadId && state.currentThreadId !== thread.id && !state.busy && state.messages.some(m => m.text === "手机新建会话首条消息"), "手机新建完成");
  const phoneThread = (await ask("thread/read", { threadId: state.currentThreadId })).thread;
  assert.equal(phoneThread.historyMode, "paginated");
  facts.phoneCreatedPaginatedThread = true; facts.modelRequests = modelRequests;
  await fs.writeFile(path.join(run, "result.json"), JSON.stringify(facts, null, 2)); console.log(JSON.stringify(facts, null, 2));
} finally {
  await fs.writeFile(path.join(run, "evidence.json"), JSON.stringify(evidence, null, 2));
  for (const socket of sockets) socket.terminate();
  for (const child of children.reverse()) { if (child.exitCode == null) { const stopped = new Promise(resolve => child.once("exit", resolve)); child.kill(); await stopped; } await fs.writeFile(path.join(run, child.pid + ".stderr.log"), child.errors); }
  await new Promise(resolve => api.close(resolve));
}
