using System.Text.Json.Nodes;

namespace CodexPhoneBridge;

internal sealed partial class BridgeRuntime
{
    private static JsonObject RequestMessage(string id = "req", string text = "hello") => J.O(("requestId", id), ("clientUserMessageId", "client"), ("threadId", "a"), ("text", text));
    private static JsonObject Accepted() => J.O(("threadId", "a"), ("turnId", "one"));
    private static TaskCompletionSource<JsonObject> Gate() => new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal static void RegisterPhoneTests()
    {
        T.Add("phone/cancel-new-request-before-queue-and-replay", async f => {
            var b = f.Bridge; f.Peer("one", "a"); var (phone, wire) = f.Phone("a");
            var payload = J.O(("requestId", "new"), ("threadId", ""), ("text", "queued"));
            var sending = b.Journal(payload, "", false, request => b.Submit(payload, "", phone, request, new(), phone.Revision));
            await b.HandlePhone(phone, J.O(("type", "turn:interrupt"), ("requestId", "stop"), ("submissionRequestId", "new"), ("threadId", ""), ("threadRevision", -1)));
            T.Is((await sending).B("cancelled"));
            int replayed = 0;
            T.Is((await b.Journal(payload, "", false, _ => { replayed++; return Task.FromResult(Accepted()); })).B("cancelled"));
            T.Equal(replayed, 0); T.Is(wire.Sent.Any(x => x.S("requestId") == "stop" && x.B("ok")));
        });
        T.Add("request-journal/new-thread-binding-preserves-original-request-identity", async f => {
            var b = f.Bridge; var payload = J.O(("requestId", "created"), ("threadId", ""), ("text", "create")); int calls = 0;
            Task<JsonObject> SubmitCreated(JsonObject _) { calls++; return Task.FromResult(Accepted()); }
            T.Is((await b.Journal(payload, "", false, SubmitCreated)).B("ok"));
            T.Is((await b.Journal(payload, "", false, SubmitCreated)).B("ok")); T.Equal(calls, 1);
            var other = payload.Obj(); other["threadId"] = "b";
            T.Equal((await b.Journal(other, "b", false, SubmitCreated)).S("code"), "request_id_conflict");
        });
        T.Add("phone/interrupt-accepted-new-thread-before-phone-receipt", async f => {
            var b = f.Bridge; var peer = f.Peer("one", "a"); var (phone, wire) = f.Phone("a");
            var payload = J.O(("requestId", "created-stop"), ("threadId", ""), ("text", "create"));
            await b.Journal(payload, "", false, _ => Task.FromResult(Accepted())); b.StartTurn("a", "one");
            peer.Handler = call => { T.Equal(call.S("method"), "turn/interrupt"); T.Equal(call.G("params").S("turnId"), "one"); return Task.FromResult<JsonNode>(new JsonObject()); };
            await b.HandlePhone(phone, J.O(("type", "turn:interrupt"), ("requestId", "stop"), ("submissionRequestId", "created-stop"), ("threadId", ""), ("threadRevision", -1)));
            T.Equal(peer.Calls.Count, 1); T.Is(wire.Sent.Any(x => x.S("requestId") == "stop" && x.B("ok")));
            b.StartTurn("a", "later");
            await b.HandlePhone(phone, J.O(("type", "turn:interrupt"), ("requestId", "stop-again"), ("submissionRequestId", "created-stop"), ("threadId", ""), ("threadRevision", -1)));
            T.Equal(peer.Calls.Count, 1); T.Equal(b.Runtime("a").Turn, "later");
        });
        T.Add("phone/interrupt-targets-accepted-turn-before-active-turn-notification", async f => {
            var b = f.Bridge; var peer = f.Peer("one", "a"); var (phone, wire) = f.Phone("a");
            var payload = J.O(("requestId", "accepted-before-event"), ("threadId", "a"), ("text", "new turn"));
            await b.Journal(payload, "a", false, _ => Task.FromResult(Accepted())); b.StartTurn("a", "previous");
            peer.Handler = call => { T.Equal(call.S("method"), "turn/interrupt"); T.Equal(call.G("params").S("turnId"), "one"); return Task.FromResult<JsonNode>(new JsonObject()); };
            await b.HandlePhone(phone, J.O(("type", "turn:interrupt"), ("requestId", "stop-accepted"),
                ("submissionRequestId", "accepted-before-event"), ("threadId", "a"), ("threadRevision", phone.Revision)));
            T.Equal(peer.Calls.Count, 1); T.Is(wire.Sent.Any(x => x.S("requestId") == "stop-accepted" && x.B("ok")));
            T.Equal(b.Runtime("a").Turn, "previous");
        });
        T.Add("submission/cancel-edit-before-and-after-rollback", async f => {
            var b = f.Bridge; var peer = f.Peer("one", "a"); var phone = f.Phone("a").Client; b.Router.Ready.Add("a");
            var payload = J.O(("requestId", "edit-stop"), ("threadId", "a"), ("turnId", "old"), ("text", "replacement"));
            var cancelled = J.O(("stopRequested", true));
            T.Is((await b.Edit(payload, "a", phone, cancelled, phone.Revision)).B("cancelled")); T.Equal(peer.Calls.Count, 0);
            var turns = new JsonArray(J.O(("id", "old"), ("status", "completed"), ("items", new JsonArray())));
            var request = J.O(("clientUserMessageId", "edit-user"));
            peer.Handler = call => Task.FromResult<JsonNode>(call.S("method") switch {
                "thread/read" => J.O(("thread", J.O(("id", "a"), ("historyMode", "paginated"), ("status", J.O(("type", "idle")))))),
                "thread/turns/list" => J.O(("data", turns)),
                "thread/revert" => AfterRollback(),
                "turn/start" => J.O(("turn", J.O(("id", "replacement")))),
                "turn/interrupt" => new JsonObject(),
                _ => throw new Exception(call.S("method"))
            });
            JsonObject AfterRollback() { request["stopRequested"] = true; return J.O(("thread", J.O(("id", "a")))); }
            var result = await b.Edit(payload, "a", phone, request, phone.Revision);
            T.Equal(result.S("turnId"), "replacement");
            T.Equal(peer.Calls.Count(x => x.S("method") == "turn/start"), 1); T.Equal(peer.Calls.Count(x => x.S("method") == "turn/interrupt"), 1);
            T.Is(b.Messages.ForThread("a").Any(m => m.S("role") == "user" && m.S("text") == "replacement"));
        });
        T.Add("phone/interrupt-bypasses-write-and-awaits-real-receipt", async f => {
            var b = f.Bridge; var peer = f.Peer("one", "a"); var (phone, wire) = f.Phone("a");
            b.StartTurn("a", "active");
            var writeGate = Gate(); var interruptGate = Gate();
            var writing = b.Enqueue("thread:a", () => writeGate.Task);
            peer.Handler = async call => { T.Equal(call.S("method"), "turn/interrupt"); T.Equal(call.G("params").S("turnId"), "active"); return await interruptGate.Task; };
            var stopping = b.HandlePhone(phone, J.O(("type", "turn:interrupt"), ("requestId", "stop"), ("expectedTurnId", "active"), ("threadId", "a"), ("threadRevision", phone.Revision)));
            await T.Until(() => peer.Calls.Count == 1);
            T.Is(b.Runtime("a").Busy && b.Runtime("a").Turn == "active");
            T.Is(!wire.Sent.Any(x => x.S("type") == "turn:interrupt:result"));
            interruptGate.SetResult(new()); await stopping;
            T.Is(wire.Sent.Any(x => x.S("type") == "turn:interrupt:result" && x.B("ok")));
            T.Is(b.Runtime("a").Busy, "停止回执不能替代轮次完成事件");
            b.FinishTurn("a", "active", recover: false); T.Is(!b.Runtime("a").Busy);
            writeGate.SetResult(new()); await writing;
        });
        T.Add("phone/interrupt-failure-preserves-active-turn", async f => {
            var b = f.Bridge; var peer = f.Peer("one", "a"); var (phone, wire) = f.Phone("a"); b.StartTurn("a", "active");
            peer.Handler = _ => throw new IOException("connection lost");
            await b.HandlePhone(phone, J.O(("type", "turn:interrupt"), ("requestId", "stop"), ("expectedTurnId", "active"), ("threadId", "a"), ("threadRevision", phone.Revision)));
            T.Is(b.Runtime("a").Busy && b.Runtime("a").Turn == "active");
            T.Is(!b.Messages.TurnCompleted("a", "active"));
            T.Is(wire.Sent.Any(x => x.S("type") == "error" && x.S("requestId") == "stop"));
        });
        T.Add("phone/interrupt-reconciles-upstream-missing-target-without-user-error", async f => {
            var b = f.Bridge; var peer = f.Peer("one", "a"); var (phone, wire) = f.Phone("a"); b.StartTurn("a", "stale-target");
            peer.Wire.OnSend = call => peer.Wire.Receive(J.O(("id", call.G("id")),
                ("error", J.O(("code", -32001), ("message", "turn not found: stale-target")))));
            await b.HandlePhone(phone, J.O(("type", "turn:interrupt"), ("requestId", "stop-stale"),
                ("expectedTurnId", "stale-target"), ("threadId", "a"), ("threadRevision", phone.Revision)));
            T.Is(b.Messages.TurnCompleted("a", "stale-target")); T.Is(!b.Runtime("a").Busy);
            T.Is(wire.Sent.Any(x => x.S("type") == "turn:interrupt:result" && x.S("requestId") == "stop-stale" && x.B("ok")));
        });
        T.Add("phone/interrupt-waits-for-start-identity", async f => {
            var b = f.Bridge; var peer = f.Peer("one", "a"); var phone = f.Phone("a").Client;
            var started = new TaskCompletionSource<JsonNode>(TaskCreationOptions.RunContinuationsAsynchronously); b.turnStarts["a"] = started.Task;
            peer.Handler = call => { T.Equal(call.S("method"), "turn/interrupt"); T.Equal(call.G("params").S("turnId"), "created"); return Task.FromResult<JsonNode>(new JsonObject()); };
            var stop = b.HandlePhone(phone, J.O(("type", "turn:interrupt"), ("requestId", "stop"), ("threadId", "a"), ("threadRevision", phone.Revision)));
            await Task.Yield(); T.Equal(peer.Calls.Count, 0);
            started.SetResult(J.O(("turn", J.O(("id", "created"))))); await stop; T.Equal(peer.Calls.Count, 1);
        });
        T.Add("phone/interrupt-resolves-active-turn-from-upstream", async f => {
            var b = f.Bridge; var peer = f.Peer("one", "a"); var (phone, wire) = f.Phone("a");
            b.Remember(J.O(("id", "a"), ("status", J.O(("type", "running")))));
            peer.Handler = call => Task.FromResult<JsonNode>(call.S("method") switch {
                "thread/read" => J.O(("thread", J.O(("id", "a"), ("status", J.O(("type", "active")))))),
                "thread/turns/list" => J.O(("data", new JsonArray { J.O(("id", "current"), ("status", "inProgress")) })),
                "turn/interrupt" => J.O(("turnId", call.G("params").S("turnId"))),
                _ => throw new Exception("Unexpected request " + call.S("method"))
            });
            await b.HandlePhone(phone, J.O(("type", "turn:interrupt"), ("requestId", "resolve-stop"), ("threadId", "a"), ("threadRevision", phone.Revision)));
            T.Equal(peer.Calls.Single(x => x.S("method") == "turn/interrupt").G("params").S("turnId"), "current");
            T.Is(wire.Sent.Any(x => x.S("requestId") == "resolve-stop" && x.B("ok")));
        });
        T.Add("phone/interrupt-waits-for-submission-receipt-identity", async f => {
            var b = f.Bridge; var peer = f.Peer("one", "a"); var (phone, wire) = f.Phone("a");
            var receipt = Gate(); var start = new TaskCompletionSource<JsonNode>(TaskCreationOptions.RunContinuationsAsynchronously); b.turnStarts["a"] = start.Task;
            var payload = RequestMessage("stop-race");
            var sending = b.Journal(payload, "a", false, _ => receipt.Task);
            await T.Until(() => b.requests["stop-race"].S("status") == "pending");
            peer.Handler = call => { T.Equal(call.S("method"), "turn/interrupt"); T.Equal(call.G("params").S("turnId"), "one"); return Task.FromResult<JsonNode>(new JsonObject()); };
            var stopping = b.HandlePhone(phone, J.O(("type", "turn:interrupt"), ("requestId", "stop"), ("submissionRequestId", "stop-race"), ("threadId", "a"), ("threadRevision", phone.Revision)));
            await T.Until(() => b.requests["stop-race"].B("stopRequested"));
            T.Equal(peer.Calls.Count, 0);
            start.SetResult(J.O(("turn", J.O(("id", "one"))))); await stopping;
            T.Equal(peer.Calls.Single(x => x.S("method") == "turn/interrupt").G("params").S("turnId"), "one");
            T.Is(b.requests["stop-race"].B("stopApplied")); T.Is(wire.Sent.Any(x => x.S("requestId") == "stop" && x.B("ok")));
            receipt.SetResult(Accepted()); await sending;
        });
        T.Add("phone/uncertain-submission-stop-does-not-mark-or-interrupt-an-unrelated-turn", async f => {
            var b = f.Bridge; var peer = f.Peer("one", "a"); var (phone, wire) = f.Phone("a");
            var payload = RequestMessage("uncertain-stop");
            var uncertain = await b.Journal(payload, "a", false, _ => throw new BridgeException("reply lost", "request_timeout", true));
            T.Is(uncertain.B("uncertain")); b.StartTurn("a", "unrelated");
            peer.Handler = call => Task.FromResult<JsonNode>(call.S("method") switch {
                "thread/read" => J.O(("thread", J.O(("id", "a"), ("status", J.O(("type", "idle")))))),
                "thread/turns/list" => J.O(("data", new JsonArray())),
                _ => throw new Exception("不应停止未核实的轮次：" + call.S("method"))
            });
            await b.HandlePhone(phone, J.O(("type", "turn:interrupt"), ("requestId", "stop-uncertain"),
                ("submissionRequestId", "uncertain-stop"), ("threadId", "a"), ("threadRevision", phone.Revision)));
            T.Is(b.requests["uncertain-stop"].B("stopRequested")); T.Is(!b.requests["uncertain-stop"].B("stopApplied"));
            T.Equal(peer.Calls.Count(x => x.S("method") == "turn/interrupt"), 0);
            T.Is(wire.Sent.Any(x => x.S("requestId") == "stop-uncertain" && !x.B("ok")));
        });
        T.Add("submission/retry-keeps-original-start-method-after-thread-becomes-active", async f => {
            var b = f.Bridge; var peer = f.Peer("one", "a"); var phone = f.Phone("a").Client; b.Router.Ready.Add("a");
            b.Remember(J.O(("id", "a"), ("status", J.O(("type", "idle")))));
            bool exposeActive = false; int starts = 0, steers = 0;
            peer.Handler = call => Task.FromResult<JsonNode>(call.S("method") switch {
                "thread/read" => J.O(("thread", J.O(("id", "a"), ("status", J.O(("type", exposeActive ? "active" : "idle")))))),
                "thread/turns/list" => J.O(("data", exposeActive ? new JsonArray(J.O(("id", "active"), ("status", "inProgress"), ("items", new JsonArray()))) : new JsonArray())),
                "turn/start" => Start(),
                "turn/steer" => Steer(),
                _ => throw new Exception("Unexpected request " + call.S("method"))
            });
            JsonNode Start() { starts++; if (starts == 1) throw new BridgeException("start reply lost", "request_timeout", true); return J.O(("turn", J.O(("id", "original")))); }
            JsonNode Steer() { steers++; return J.O(("turnId", "active")); }
            var payload = RequestMessage("stable-start");
            Task<JsonObject> Submit(JsonObject request) => b.Submit(payload, "a", phone, request, new(), phone.Revision);
            var first = await b.Journal(payload, "a", false, Submit);
            T.Is(!first.B("ok") && first.B("uncertain")); T.Equal(b.requests["stable-start"].S("submissionMethod"), "turn/start");
            exposeActive = true;
            T.Is((await b.Journal(payload, "a", false, Submit)).B("ok"));
            T.Equal(starts, 2); T.Equal(steers, 0);
            T.Equal(peer.Calls.Last(x => x.S("method") == "turn/start").G("params").S("clientUserMessageId"), b.requests["stable-start"].S("clientUserMessageId"));
        });
        T.Add("phone/stop-racing-start-dispatch-shares-one-exact-turn-interrupt", async f => {
            var b = f.Bridge; var peer = f.Peer("one", "a"); var (phone, wire) = f.Phone("a"); b.Router.Ready.Add("a");
            b.Remember(J.O(("id", "a"), ("status", J.O(("type", "idle")))));
            Task? stopping = null;
            peer.Handler = call => {
                if (call.S("method") == "turn/start")
                {
                    stopping = b.HandlePhone(phone, J.O(("type", "turn:interrupt"), ("requestId", "stop-race-dispatch"),
                        ("submissionRequestId", "dispatch-race"), ("threadId", "a"), ("threadRevision", phone.Revision)));
                    return Task.FromResult<JsonNode>(J.O(("turn", J.O(("id", "started")))));
                }
                if (call.S("method") == "turn/interrupt")
                {
                    T.Equal(call.G("params").S("turnId"), "started");
                    return Task.FromResult<JsonNode>(new JsonObject());
                }
                throw new Exception("Unexpected request " + call.S("method"));
            };
            var payload = J.Merge(RequestMessage("dispatch-race"), J.O(("threadRevision", phone.Revision)));
            var sent = await b.Journal(payload, "a", false, request => b.Submit(payload, "a", phone, request, new(), phone.Revision));
            T.Is(sent.B("ok")); T.Is(stopping is not null); await stopping!;
            T.Equal(peer.Calls.Count(x => x.S("method") == "turn/interrupt"), 1);
            T.Is(b.requests["dispatch-race"].B("stopApplied")); T.Is(wire.Sent.Any(x => x.S("requestId") == "stop-race-dispatch" && x.B("ok")));
        });
        T.Add("phone/interrupts-are-bound-to-independent-turn-identities", async f => {
            var b = f.Bridge; var peer = f.Peer("one", "a"); var phone = f.Phone("a").Client;
            b.StartTurn("a", "old"); var oldGate = Gate();
            peer.Handler = async call => call.G("params").S("turnId") == "old" ? await oldGate.Task : new JsonObject();
            var oldStop = b.HandlePhone(phone, J.O(("type", "turn:interrupt"), ("requestId", "stop-old"), ("expectedTurnId", "old"), ("threadId", "a"), ("threadRevision", phone.Revision)));
            await T.Until(() => peer.Calls.Count == 1);
            b.FinishTurn("a", "old", recover: false); b.StartTurn("a", "new");
            await b.HandlePhone(phone, J.O(("type", "turn:interrupt"), ("requestId", "stop-new"), ("expectedTurnId", "new"), ("threadId", "a"), ("threadRevision", phone.Revision)));
            T.Equal(peer.Calls.Count, 2); T.Equal(peer.Calls[1].G("params").S("turnId"), "new");
            oldGate.SetResult(new()); await oldStop;
            T.Equal(b.Runtime("a").Turn, "new");
        });
        T.Add("phone/cancel-queued-submission-before-model-start", async f => {
            var b = f.Bridge; var peer = f.Peer("one", "a"); var (phone, wire) = f.Phone("a"); b.Router.Ready.Add("a");
            b.Remember(J.O(("id", "a"), ("status", J.O(("type", "idle")))));
            peer.Handler = call => Task.FromResult<JsonNode>(call.S("method") switch {
                "thread/read" => J.O(("thread", J.O(("id", "a")))),
                "thread/turns/list" => J.O(("data", new JsonArray())),
                _ => throw new Exception("不应启动模型：" + call.S("method"))
            });
            var gate = Gate(); var writing = b.Enqueue("thread:a", () => gate.Task);
            var sending = b.HandlePhone(phone, J.Merge(RequestMessage(), J.O(("type", "message:send"), ("threadRevision", phone.Revision))));
            await T.Until(() => b.requests.TryGetValue("req", out var r) && r.S("status") == "pending");
            await b.HandlePhone(phone, J.O(("type", "turn:interrupt"), ("requestId", "stop"), ("submissionRequestId", "req"), ("threadId", "a"), ("threadRevision", phone.Revision)));
            gate.SetResult(new()); await writing; await sending;
            T.Is(wire.Sent.Any(x => x.S("requestId") == "req" && x.B("cancelled")));
            T.Is(!peer.Calls.Any(x => x.S("method") is "turn/start" or "turn/steer"));
        });
        foreach (string mode in new[] { "paginated", "legacy" })
        T.Add("submission/edit-lost-rollback-reply-" + mode, async f => {
            var b = f.Bridge; var peer = f.Peer("one", "a"); var phone = f.Phone("a").Client;
            b.Router.Ready.Add("a");
            var turns = new JsonArray(
                J.O(("id", "kept"), ("status", "completed"), ("items", new JsonArray())),
                J.O(("id", "edited"), ("status", "completed"), ("items", new JsonArray())));
            JsonObject Thread() => J.O(("id", "a"), ("historyMode", mode), ("status", J.O(("type", "idle"))), ("turns", turns));
            b.Messages.Upsert(T.Message("old", turn: "edited", role: "user"));
            int rollbacks = 0, starts = 0;
            peer.Handler = message => {
                string method = message.S("method");
                if (method == "thread/read") return Task.FromResult<JsonNode>(J.O(("thread", Thread())));
                if (method == "thread/turns/list") return Task.FromResult<JsonNode>(J.O(("data", turns)));
                if (method is "thread/revert" or "thread/rollback")
                {
                    T.Equal(method, "thread/revert");
                    T.Equal(message.G("params").S("beforeTurnId"), "edited");
                    rollbacks++; turns.RemoveAt(turns.Count - 1);
                    throw new BridgeException("回退成功但回执丢失", "timeout", true);
                }
                if (method == "turn/start") { starts++; return Task.FromResult<JsonNode>(J.O(("turn", J.O(("id", "replacement"))))); }
                throw new Exception("Unexpected request " + method);
            };
            var payload = J.O(("requestId", "edit-lost-reply"), ("turnId", "edited"), ("text", "修改后的文字"));
            Task<JsonObject> EditRequest(JsonObject request) => b.Edit(payload, "a", phone, request, phone.Revision);
            var first = await b.Journal(payload, "a", true, EditRequest);
            if (mode == "legacy")
            {
                T.Is(!first.B("ok") && !first.B("uncertain"));
                T.Is(first.S("message").Contains("migrate-rollouts"));
                T.Equal(rollbacks, 0); T.Equal(starts, 0); T.Equal(turns.Count, 2);
                T.Is(b.Messages.ForThread("a").Any(m => MessageOrder.Turn(m) == "edited"));
                return;
            }
            T.Is(!first.B("ok") && first.B("uncertain")); T.Equal(starts, 0);
            T.Is((await b.Journal(payload, "a", true, EditRequest)).B("ok"));
            T.Equal(rollbacks, 1); T.Equal(starts, 1); T.Equal(turns.Count, 1);
            T.Equal(turns[0].S("id"), "kept");
            T.Is(!b.Messages.ForThread("a").Any(m => MessageOrder.Turn(m) == "edited"));
        });
        T.Add("submission/accepted-content-precedes-events-and-survives-restart", async f => {
            var b = f.Bridge; var peer = f.Peer("one", "a"); var phone = f.Phone("a").Client;
            b.Router.Ready.Add("a");
            // A successful submission and an item notification are independent.
            // Other work can arrive first; history can still be empty on restart.
            peer.Handler = call => {
                string method = call.S("method");
                T.Is(method is "turn/start" or "turn/steer");
                b.HandleNotification("turn/started", J.O(("threadId", "a"), ("turn", J.O(("id", "one")))));
                b.HandleNotification("item/completed", J.O(("threadId", "a"), ("turnId", "one"), ("proxyEventSource", "test"), ("proxyEventSeq", method == "turn/start" ? 1 : 2),
                    ("item", J.O(("id", method), ("type", "agentMessage"), ("text", "work before receipt")))));
                return Task.FromResult<JsonNode>(J.O(("turn", J.O(("id", "one"))), ("turnId", "one")));
            };
            foreach (string cid in new[] { "initial", "steered" }) {
                var input = RequestMessage(cid, "same text"); input["clientUserMessageId"] = cid;
                var result = await b.Journal(input, "a", false, request => b.Submit(input, "a", phone, request, new(), 0));
                T.Is(result.B("ok"));
                T.Equal(b.Messages.ForThread("a").Count(m => m.S("role") == "user"), cid == "initial" ? 1 : 2);
            }
            T.Is(b.Messages.ForThread("a").Select(m => m.S("role")).SequenceEqual(new[] { "user", "assistant", "user", "assistant" }));
            foreach (var request in b.requests.Values) request["expiresAt"] = 1;
            b.PersistOperations();
            var restored = new BridgeRuntime(b.Config, f.Cancel.Token);
            try {
                T.Equal(restored.requests.Count, 0);
                T.Equal(restored.Messages.ForThread("a").Count(m => m.S("role") == "user"), 2);
                restored.Hydrate(T.Obj("{\"id\":\"a\",\"turns\":[{\"id\":\"one\",\"status\":\"completed\",\"items\":[]}]}"));
                T.Equal(restored.Messages.ForThread("a").Count(m => m.S("role") == "user"), 2);
                // Late history promotes the same identities; equal text is not deduplicated.
                var items = new JsonArray();
                foreach (string cid in new[] { "initial", "steered" }) items.Add(J.O(("id", "source-" + cid), ("type", "userMessage"), ("clientId", cid), ("content", new JsonArray(J.O(("type", "text"), ("text", "same text"))))));
                restored.Hydrate(J.O(("id", "a"), ("turns", new JsonArray(J.O(("id", "one"), ("status", "completed"), ("items", items))))));
                T.Equal(restored.Messages.ForThread("a").Count(m => m.S("role") == "user"), 2);
                T.Is(restored.Messages.ForThread("a").All(m => m.G("meta").S("submissionState") == ""));
                restored.Revert("a", "one");
                var afterRevert = new BridgeRuntime(b.Config, f.Cancel.Token);
                try { T.Equal(afterRevert.Messages.ForThread("a").Count, 0); } finally { afterRevert.Router.Close(); }
            } finally { restored.Router.Close(); }
        });
        T.Add("phone/native-permission-requests-do-not-create-phone-state-or-responses", async f => {
            var b = f.Bridge; var peer = f.Peer("one", "a"); var (phone, wire) = f.Phone("a");
            int id = 0;
            foreach (string method in new[] { "item/commandExecution/requestApproval", "item/fileChange/requestApproval", "item/permissions/requestApproval" })
            {
                b.ProxyEvent(peer.Connection, J.O(("type", "server-request"), ("request", J.O(("id", ++id), ("method", method), ("params", J.O(("threadId", "a")))))), false);
            }
            T.Is(b.State(phone).G("approvals") is null);
            await b.HandlePhone(phone, J.O(("type", "approval:resolve"), ("approvalId", "removed"), ("decision", "accept")));
            await T.Until(() => wire.Sent.Any(m => m.S("type") == "error"));
            T.Equal(peer.Wire.Sent.Count, 0);
        });
        T.Add("phone/new-thread-always-uses-no-approval-policy", async f => {
            var peer = f.Peer(); peer.Handler = _ => Task.FromResult<JsonNode>(T.Obj("{\"thread\":{\"id\":\"new-thread\"}}"));
            await f.Bridge.StartThread(J.O(("cwd", f.Directory), ("approvalPolicy", "on-request")));
            T.Equal(peer.Calls.Single().G("params").S("approvalPolicy"), "never");
        });
        T.Add("write-scheduler/serial-same-thread-independent-other-thread", async f => {
            var b = f.Bridge; var gate = Gate(); var calls = new List<string>();
            var first = b.Enqueue("thread:a", () => { calls.Add("first"); return gate.Task; });
            var second = b.Enqueue("thread:a", () => { calls.Add("second"); return Task.FromResult(new JsonObject()); });
            var other = b.Enqueue("thread:b", () => { calls.Add("other"); return Task.FromResult(new JsonObject()); });
            await other; T.Is(calls.Contains("first") && !calls.Contains("second")); gate.SetResult(new()); await Task.WhenAll(first, second); T.Equal(calls[^1], "second");
        });
        T.Add("write-scheduler/failure-does-not-poison-lane", async f => {
            var failed = f.Bridge.Enqueue("thread:a", () => throw new IOException("rejected"));
            var later = f.Bridge.Enqueue("thread:a", () => Task.FromResult(J.O(("ok", true)))); await T.Rejects(() => failed, "rejected"); T.Is((await later).B("ok")); await f.Bridge.WaitWrites(); T.Equal(f.Bridge.pendingWrites, 0);
        });
        T.Add("write-scheduler/new-thread-bind-and-independent-clients", async f => {
            var b = f.Bridge; var gate = Gate(); var p1 = f.Phone("").Client; var p2 = f.Phone("").Client; T.Is(p1.Lane != p2.Lane);
            var first = b.Enqueue(p1.Lane, () => { b.BindCreatedThread("a", p1.Lane); return gate.Task; }); await T.Until(() => b.writeLaneAliases.ContainsKey("thread:a"));
            bool secondRan = false; var second = b.Enqueue("thread:a", () => { secondRan = true; return Task.FromResult(new JsonObject()); });
            await b.Enqueue(p2.Lane, () => Task.FromResult(new JsonObject())); T.Is(!secondRan); gate.SetResult(new()); await Task.WhenAll(first, second); await Task.Yield();
            T.Is(!b.writeLaneAliases.ContainsKey("thread:a"), "Creation alias must be released after its lane drains");
        });
        T.Add("request-journal/concurrent-duplicates-and-accepted-cache", async f => {
            var b = f.Bridge; int count = 0; var gate = Gate(); Task<JsonObject> Submit(JsonObject _) { count++; return gate.Task; }
            var first = b.Journal(RequestMessage(), "a", false, Submit); var second = b.Journal(RequestMessage(), "a", false, Submit); T.Is(ReferenceEquals(first, second));
            await T.Until(() => count == 1); gate.SetResult(Accepted()); T.Same(await first, await second); T.Same(await b.Journal(RequestMessage(), "a", false, Submit), await first); T.Equal(count, 1);
        });
        T.Add("request-journal/payload-conflicts-and-client-id-validation", async f => {
            var b = f.Bridge; await b.Journal(RequestMessage(), "a", false, _ => Task.FromResult(Accepted()));
            var conflict = await b.Journal(RequestMessage(text: "changed"), "a", false, _ => throw new Exception("must not submit")); T.Equal(conflict.S("code"), "request_id_conflict");
            int n = 0; foreach (var cid in new[] { " client-ok ", "", "  ", new string('x', 201), "中文-id" }) {
                var m = RequestMessage("cid-" + n++); m["clientUserMessageId"] = cid;
                await b.Journal(m, "a", false, r => { string actual = r.S("clientUserMessageId"); T.Is(actual.Length is > 0 and <= 200 && actual.All(c => c >= ' ' && c <= '~')); if (cid.Contains("client-ok")) T.Equal(actual, "client-ok"); return Task.FromResult(Accepted()); });
            }
        });
        T.Add("request-journal/concurrent-uncertain-retries-share-read-and-submit", async f => {
            var b = f.Bridge; var peer = f.Peer("one", "a"); int submits = 0; var read = new TaskCompletionSource<JsonNode>();
            await b.Journal(RequestMessage(), "a", false, _ => throw new BridgeException("lost response", "timeout", true));
            peer.Handler = m => m.S("method") == "thread/read" ? read.Task : Task.FromResult<JsonNode>(J.O(("data", new JsonArray()))); Task<JsonObject> Submit(JsonObject _) { submits++; return Task.FromResult(Accepted()); }
            var one = b.Journal(RequestMessage(), "a", false, Submit); var two = b.Journal(RequestMessage(), "a", false, Submit);
            await T.Until(() => peer.Calls.Count > 0); T.Equal(peer.Calls.Count, 1); read.SetResult(T.Obj("{\"thread\":{\"id\":\"a\",\"turns\":[]}}"));
            T.Is((await one).B("ok")); T.Same(await one, await two); T.Equal(submits, 1);
        });
        T.Add("request-journal/upstream-acceptance-no-resubmit", async f => {
            var b = f.Bridge; var peer = f.Peer("one", "a"); await b.Journal(RequestMessage(), "a", false, _ => throw new BridgeException("lost", "timeout", true));
            var acceptedHistory = T.Obj("{\"thread\":{\"id\":\"a\",\"turns\":[{\"id\":\"one\",\"status\":\"completed\",\"items\":[{\"id\":\"user\",\"type\":\"userMessage\",\"clientId\":\"client\",\"content\":[{\"type\":\"text\",\"text\":\"hello\"}]}]}]}}");
            peer.Handler = m => Task.FromResult<JsonNode>(m.S("method") == "thread/read" ? J.O(("thread", J.O(("id", "a")))) : J.O(("data", acceptedHistory.G("thread").G("turns"))));
            var result = await b.Journal(RequestMessage(), "a", false, _ => throw new Exception("duplicate submission")); T.Is(result.B("ok")); T.Equal(result.S("turnId"), "one");
        });
        T.Add("request-journal/restart-accepted-and-pending-recovery", async f => {
            var b = f.Bridge; await b.Journal(RequestMessage("accepted"), "a", false, _ => Task.FromResult(Accepted()));
            var gate = Gate(); var pending = b.Journal(RequestMessage("pending"), "a", false, _ => gate.Task); await T.Until(() => b.requests["pending"].S("status") == "pending");
            var restored = new BridgeRuntime(b.Config, f.Cancel.Token); T.Equal(restored.requests["accepted"].S("status"), "accepted"); T.Equal(restored.requests["pending"].S("status"), "uncertain");
            T.Is((await restored.Journal(RequestMessage("accepted"), "a", false, _ => throw new Exception("resubmitted"))).B("ok")); gate.SetResult(Accepted()); await pending; restored.Router.Close();
        });
        T.Add("request-journal/recovery-replays-persisted-stop-for-bound-turn", async f => {
            var b = f.Bridge; await b.Journal(RequestMessage("stopped"), "a", false, _ => Task.FromResult(Accepted()));
            b.requests["stopped"]["stopRequested"] = true; b.PersistOperations();
            var restored = new BridgeRuntime(b.Config, f.Cancel.Token); var peer = f.Peer("one", "a");
            T.Set(restored.Router, "connections", new Dictionary<string, ProxyConnection> { ["one"] = peer.Connection });
            T.Call(restored.Router, "SetOwners", "one", new[] { "a" });
            peer.Connection.Event = (connection, message, replay) => restored.Router.Event(connection, message, replay);
            peer.Handler = call => { T.Equal(call.S("method"), "turn/interrupt"); T.Equal(call.G("params").S("turnId"), "one"); return Task.FromResult<JsonNode>(new JsonObject()); };
            var result = await restored.QuerySubmission("stopped");
            T.Is(result.B("ok")); T.Is(restored.requests["stopped"].B("stopApplied"));
            T.Equal(peer.Calls.Count(x => x.S("method") == "turn/interrupt"), 1); restored.Router.Close();
        });
        T.Add("request-journal/edit-checkpoint-and-definite-rejection", async f => {
            var b = f.Bridge; var result = await b.Journal(RequestMessage("edit"), "a", true, r => { r["editRollbackAttempted"] = true; r["editRollbackApplied"] = true; r["editRollbackTurnCount"] = 3; throw new IOException("resubmit failed"); });
            T.Is(!result.B("ok")); T.Equal(b.requests["edit"].S("status"), "uncertain"); T.Is(b.requests["edit"].B("editRollbackApplied")); T.Equal(b.requests["edit"].N("editRollbackTurnCount"), 3L);
            var restored = new BridgeRuntime(b.Config, f.Cancel.Token); T.Is(restored.requests["edit"].B("editRollbackApplied")); restored.Router.Close();
            await b.Journal(RequestMessage("rejected"), "a", false, _ => throw new BridgeException("rejected")); T.Is(!b.requests.ContainsKey("rejected"));
        });
        T.Add("phone-persistence/all-categories-and-invalid-title-isolation", async f => {
            var b = f.Bridge; b.Unread.Add("a"); b.PersistUnread(); b.Select(f.Phone().Client, "a", true); b.DiscardPlan("a", "old");
            b.pendingTitles["a"] = J.O(("threadId", "a"), ("prompt", "hello")); b.pendingTitles["invalid"] = J.O(("threadId", "invalid"));
            await b.Journal(RequestMessage(), "a", false, _ => Task.FromResult(Accepted()));
            var restored = new BridgeRuntime(b.Config, f.Cancel.Token); T.Is(restored.Unread.Contains("a")); T.Is(restored.selectionSaved); T.Equal(restored.selection, "a");
            T.Is(restored.Messages.DiscardedPlans.Contains(("a", "old"))); T.Is(restored.pendingTitles.ContainsKey("a")); T.Is(!restored.pendingTitles.ContainsKey("invalid")); T.Equal(restored.requests["req"].S("status"), "accepted"); restored.Router.Close();
        });
        T.Add("unread/completion-selected-background-and-explicit-clear", async f => {
            var b = f.Bridge; var phone = f.Phone("a", true).Client;
            b.StartTurn("a", "one"); b.FinishTurn("a", "one", recover: false); T.Is(!b.Unread.Contains("a"));
            phone.Background = true; b.StartTurn("a", "two"); b.FinishTurn("a", "two", recover: false); T.Is(b.Unread.Contains("a"));
            b.StartTurn("b", "one"); b.FinishTurn("b", "one", recover: false); T.Is(b.Unread.Contains("b"));
            await b.HandlePhone(phone, J.O(("type", "thread:read"), ("threadId", "a"))); T.Is(!b.Unread.Contains("a") && b.Unread.Contains("b"));
            await b.HandlePhone(phone, J.O(("type", "threads:mark-all-read"))); T.Equal(b.Unread.Count, 0); T.Equal(Persistence.Read(b.StatePath("state.json")).Arr("unreadThreads").Count(), 0);
        });
    }
}
