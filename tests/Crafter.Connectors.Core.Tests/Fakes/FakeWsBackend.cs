using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Crafter.Connectors.Core.Tests.Fakes
{
    /// <summary>One WebSocket upgrade request the fake backend saw.</summary>
    public sealed class RecordedUpgrade
    {
        public string Path { get; set; } = "";
        public string Query { get; set; } = "";
        public string? Authorization { get; set; }
        public string? UserAgent { get; set; }
        public string? SecWebSocketProtocol { get; set; }
    }

    /// <summary>
    /// In-process backend for WebSocket protocol 3 (backend game-connectors.md section 9) on Kestrel: bearer token at
    /// the upgrade, hello → welcome, resume acks, replay of unacked commands (same commandId) then pending ones,
    /// online-only push driven by player events, ack → response, ping → pong, requests to the connector, close codes.
    /// Shares its command queue with <see cref="FakeCrafterApi"/> like the real backend shares one queue between
    /// both transports.
    /// </summary>
    public sealed class FakeWsBackend : IAsyncDisposable
    {
        private readonly FakeCrafterApi _api;
        private readonly object _lock = new object();
        private readonly List<FakeWsSession> _sessions = new List<FakeWsSession>();
        private readonly List<RecordedUpgrade> _upgrades = new List<RecordedUpgrade>();
        private readonly ConcurrentQueue<int> _closeOnHello = new ConcurrentQueue<int>();
        private WebApplication? _app;
        private int _rejectHandshakes;
        private int _sessionNumber;

        public FakeWsBackend(FakeCrafterApi api)
        {
            _api = api;
        }

        public FakeCrafterApi Api => _api;

        /// <summary>ws://127.0.0.1:port/website/plugin/wss?protocol=3</summary>
        public string Url { get; private set; } = "";

        public int HeartbeatIntervalMs { get; set; } = 200;
        public int HeartbeatTimeoutMs { get; set; } = 1500;
        public int MaxBatch { get; set; } = 100;

        /// <summary>Capabilities the backend accepts (intersected with hello).</summary>
        public string[] AcceptedCapabilities { get; set; } =
            { "players", "player_online", "server_status", "console", "player_stats", "connectors", "store" };

        public bool AnswerPings { get; set; } = true;
        public bool AnswerAcks { get; set; } = true;

        /// <summary>False = acks are lost on the way (not applied, not answered).</summary>
        public bool ApplyAcks { get; set; } = true;
        public bool SendWelcome { get; set; } = true;

        /// <summary>When false, nothing is pushed automatically (tests call <see cref="FakeWsSession.PushPendingAsync"/>).</summary>
        public bool AutoPush { get; set; } = true;

        /// <summary>The next <paramref name="count"/> upgrades get HTTP 503 instead of 101.</summary>
        public void RejectHandshakes(int count) => Interlocked.Exchange(ref _rejectHandshakes, count);

        /// <summary>The next session is closed with <paramref name="code"/> right after its hello (before welcome).</summary>
        public void CloseOnHello(int code) => _closeOnHello.Enqueue(code);

        public IReadOnlyList<RecordedUpgrade> Upgrades
        {
            get { lock (_lock) return _upgrades.ToList(); }
        }

        public IReadOnlyList<FakeWsSession> Sessions
        {
            get { lock (_lock) return _sessions.ToList(); }
        }

        /// <summary>The newest session that reached welcome.</summary>
        public FakeWsSession? Current
        {
            get { lock (_lock) return _sessions.LastOrDefault(s => s.Welcomed); }
        }

        public async Task StartAsync()
        {
            var builder = WebApplication.CreateSlimBuilder();
            builder.Logging.ClearProviders();
            builder.WebHost.UseUrls("http://127.0.0.1:0");
            var app = builder.Build();
            app.UseWebSockets(new WebSocketOptions { KeepAliveInterval = TimeSpan.Zero });
            ((IApplicationBuilder)app).Run(HandleAsync);
            await app.StartAsync().ConfigureAwait(false);
            var address = app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.First();
            Url = "ws" + address.Substring(4) + "/website/plugin/wss?protocol=3";
            _app = app;
        }

        public async ValueTask DisposeAsync()
        {
            foreach (var session in Sessions) session.Abort();
            if (_app != null)
            {
                using (var stop = new CancellationTokenSource(TimeSpan.FromSeconds(2)))
                    await _app.StopAsync(stop.Token).ConfigureAwait(false);
                await _app.DisposeAsync().ConfigureAwait(false);
            }
        }

        private async Task HandleAsync(HttpContext context)
        {
            var upgrade = new RecordedUpgrade
            {
                Path = context.Request.Path,
                Query = context.Request.QueryString.Value ?? "",
                Authorization = context.Request.Headers.Authorization.FirstOrDefault(),
                UserAgent = context.Request.Headers.UserAgent.FirstOrDefault(),
                SecWebSocketProtocol = context.Request.Headers.SecWebSocketProtocol.FirstOrDefault(),
            };
            lock (_lock) _upgrades.Add(upgrade);
            if (!context.WebSockets.IsWebSocketRequest)
            {
                context.Response.StatusCode = 400;
                return;
            }
            if (Interlocked.Decrement(ref _rejectHandshakes) >= 0)
            {
                context.Response.StatusCode = 503; // proxy without WebSocket support
                return;
            }
            Interlocked.Exchange(ref _rejectHandshakes, 0);
            using var socket = await context.WebSockets.AcceptWebSocketAsync().ConfigureAwait(false);
            var session = new FakeWsSession(this, socket, "ws_" + Interlocked.Increment(ref _sessionNumber));
            lock (_lock) _sessions.Add(session);
            await session.RunAsync(upgrade).ConfigureAwait(false);
        }

        internal bool TryTakeCloseOnHello(out int code) => _closeOnHello.TryDequeue(out code);
    }

    public sealed class FakeWsSession
    {
        private readonly FakeWsBackend _backend;
        private readonly WebSocket _socket;
        private readonly SemaphoreSlim _sendLock = new SemaphoreSlim(1, 1);
        private readonly object _lock = new object();
        private readonly List<JsonObject> _received = new List<JsonObject>();
        private readonly ConcurrentDictionary<string, TaskCompletionSource<JsonObject>> _requests =
            new ConcurrentDictionary<string, TaskCompletionSource<JsonObject>>();
        private readonly HashSet<string> _online = new HashSet<string>(StringComparer.Ordinal);
        private readonly TaskCompletionSource<bool> _closed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _nextId;

        internal FakeWsSession(FakeWsBackend backend, WebSocket socket, string sessionId)
        {
            _backend = backend;
            _socket = socket;
            SessionId = sessionId;
        }

        public string SessionId { get; }
        public JsonObject? Hello { get; private set; }
        public bool Welcomed { get; private set; }
        public bool OnlineOnly { get; private set; }
        public WebSocketCloseStatus? ClientCloseStatus { get; private set; }
        public Task Closed => _closed.Task;

        public IReadOnlyList<JsonObject> Received
        {
            get { lock (_lock) return _received.Select(m => (JsonObject)m.DeepClone()).ToList(); }
        }

        public IReadOnlyList<JsonObject> ReceivedOf(string type, string? name = null) =>
            Received.Where(m => (string?)m["type"] == type && (name == null || (string?)m["name"] == name)).ToList();

        public IReadOnlyCollection<string> Online
        {
            get { lock (_lock) return _online.ToList(); }
        }

        private string NextId() => "s" + Interlocked.Increment(ref _nextId);

        public static JsonObject Message(string type, string id, JsonObject? data = null, string? re = null, string? name = null)
        {
            var message = new JsonObject
            {
                ["v"] = 3,
                ["type"] = type,
                ["id"] = id,
                ["ts"] = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
            };
            if (re != null) message["re"] = re;
            if (name != null) message["name"] = name;
            message["data"] = data ?? new JsonObject();
            return message;
        }

        public Task SendAsync(string type, JsonObject? data = null, string? re = null, string? name = null) =>
            SendRawAsync(Message(type, NextId(), data, re, name).ToJsonString());

        public async Task SendRawAsync(string text)
        {
            await _sendLock.WaitAsync().ConfigureAwait(false);
            try
            {
                if (_socket.State != WebSocketState.Open) return;
                await _socket.SendAsync(Encoding.UTF8.GetBytes(text), WebSocketMessageType.Text, true, CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception)
            {
                // client gone
            }
            finally
            {
                _sendLock.Release();
            }
        }

        /// <summary>Closes the socket from the backend side with a protocol close code.</summary>
        public async Task CloseAsync(int code, string reason = "")
        {
            await _sendLock.WaitAsync().ConfigureAwait(false);
            try
            {
                if (_socket.State == WebSocketState.Open)
                    await _socket.CloseOutputAsync((WebSocketCloseStatus)code, reason, CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception)
            {
                // client gone
            }
            finally
            {
                _sendLock.Release();
            }
        }

        public void Abort() => _socket.Abort();

        /// <summary>Sends a request to the connector and waits for its response data.</summary>
        public async Task<JsonObject> RequestAsync(string name, JsonObject? data = null, int timeoutMs = 5000)
        {
            var id = NextId();
            var done = new TaskCompletionSource<JsonObject>(TaskCreationOptions.RunContinuationsAsynchronously);
            _requests[id] = done;
            await SendRawAsync(Message("request", id, data, name: name).ToJsonString()).ConfigureAwait(false);
            var finished = await Task.WhenAny(done.Task, Task.Delay(timeoutMs)).ConfigureAwait(false);
            if (finished != done.Task) throw new TimeoutException("no response to " + name);
            return await done.Task.ConfigureAwait(false);
        }

        /// <summary>
        /// Pushes commands like the backend: <paramref name="replay"/> = first the ones pushed before and still unacked
        /// (same commandId), then pending ones in creation order; online-only sessions only get commands for online
        /// players and player-less commands.
        /// </summary>
        public async Task PushPendingAsync(bool replay = false)
        {
            var api = _backend.Api;
            var push = new List<FakeCommand>();
            lock (api.Sync)
            {
                if (replay) push.AddRange(api.Commands.Where(c => c.State == FakeCommandState.Claimed));
                foreach (var command in api.Commands)
                {
                    if (command.State != FakeCommandState.Pending) continue;
                    if (OnlineOnly && command.Player != null && !Online.Contains(command.Player)) continue;
                    push.Add(command);
                }
                foreach (var command in push)
                {
                    command.State = FakeCommandState.Claimed;
                    command.Attempts++;
                }
            }
            foreach (var command in push)
            {
                var data = JsonSerializer.SerializeToNode(FakeCrafterApi.Payload(command))!.AsObject();
                await SendAsync("command", data).ConfigureAwait(false);
            }
        }

        internal async Task RunAsync(RecordedUpgrade upgrade)
        {
            try
            {
                var api = _backend.Api;
                if (api.ValidToken == null || upgrade.Authorization != "Bearer " + api.ValidToken)
                {
                    await SendAsync("error", new JsonObject { ["code"] = "server_token_invalid", ["message"] = "Server token invalid" }).ConfigureAwait(false);
                    await CloseAsync(4001, "server_token_invalid").ConfigureAwait(false);
                    await DrainAsync().ConfigureAwait(false);
                    return;
                }

                var hello = await ReceiveAsync().ConfigureAwait(false);
                if (hello == null) return;
                Record(hello);
                if ((string?)hello["type"] != "hello")
                {
                    await CloseAsync(4000, "hello expected").ConfigureAwait(false);
                    await DrainAsync().ConfigureAwait(false);
                    return;
                }
                Hello = hello;
                if (_backend.TryTakeCloseOnHello(out var code))
                {
                    await CloseAsync(code, "test").ConfigureAwait(false);
                    await DrainAsync().ConfigureAwait(false);
                    return;
                }
                var data = hello["data"]!.AsObject();
                OnlineOnly = data["onlineOnly"]?.GetValue<bool>() == true;
                if (data["resume"] is JsonObject resume) api.ApplyAcks(resume);

                if (!_backend.SendWelcome)
                {
                    await DrainAsync().ConfigureAwait(false);
                    return;
                }
                var offered = (data["capabilities"] as JsonArray ?? new JsonArray()).Select(c => (string?)c).ToList();
                var accepted = new JsonArray();
                foreach (var cap in offered.Where(c => c != null && _backend.AcceptedCapabilities.Contains(c))) accepted.Add(cap);
                await SendAsync("welcome", new JsonObject
                {
                    ["protocol"] = 3,
                    ["sessionId"] = SessionId,
                    ["websiteId"] = "web_1",
                    ["serverId"] = "srv_1",
                    ["game"] = (string?)data["game"],
                    ["identityType"] = "steam64",
                    ["capabilities"] = accepted,
                    ["heartbeat"] = new JsonObject { ["intervalMs"] = _backend.HeartbeatIntervalMs, ["timeoutMs"] = _backend.HeartbeatTimeoutMs },
                    ["limits"] = new JsonObject
                    {
                        ["maxMessageBytes"] = 65536, ["maxBatch"] = _backend.MaxBatch, ["maxInflightCommands"] = 100,
                        ["ratePerSecond"] = 20, ["burst"] = 60, ["requestTimeoutMs"] = 10000,
                    },
                    ["settings"] = new JsonObject { ["allowedCommandPrefixes"] = new JsonArray() },
                }, re: (string?)hello["id"]).ConfigureAwait(false);
                Welcomed = true;
                if (_backend.AutoPush) await PushPendingAsync(replay: true).ConfigureAwait(false);

                while (true)
                {
                    var message = await ReceiveAsync().ConfigureAwait(false);
                    if (message == null) return;
                    Record(message);
                    await OnMessageAsync(message).ConfigureAwait(false);
                }
            }
            catch (Exception)
            {
                // connection dropped
            }
            finally
            {
                _closed.TrySetResult(true);
            }
        }

        private async Task OnMessageAsync(JsonObject message)
        {
            var type = (string?)message["type"];
            var id = (string?)message["id"];
            var data = message["data"] as JsonObject ?? new JsonObject();
            switch (type)
            {
                case "ping":
                    if (_backend.AnswerPings) await SendAsync("pong", re: id).ConfigureAwait(false);
                    break;
                case "ack":
                    if (!_backend.ApplyAcks) break;
                    var accepted = _backend.Api.ApplyAcks(data);
                    if (_backend.AnswerAcks)
                        await SendAsync("response", new JsonObject { ["ok"] = true, ["result"] = new JsonObject { ["accepted"] = accepted } }, re: id).ConfigureAwait(false);
                    if (_backend.AutoPush) await PushPendingAsync().ConfigureAwait(false);
                    break;
                case "event":
                    var name = (string?)message["name"];
                    lock (_lock)
                    {
                        if (name == "player.join") _online.Add((string?)data["identity"]?["value"] ?? "");
                        else if (name == "player.quit") _online.Remove((string?)data["identity"]?["value"] ?? "");
                        else if (name == "players.snapshot")
                        {
                            _online.Clear();
                            foreach (var player in data["players"] as JsonArray ?? new JsonArray())
                                _online.Add((string?)player?["identity"]?["value"] ?? "");
                        }
                    }
                    if (_backend.AutoPush && (name == "player.join" || name == "players.snapshot"))
                        await PushPendingAsync().ConfigureAwait(false);
                    break;
                case "response":
                    var re = (string?)message["re"];
                    if (re != null && _requests.TryRemove(re, out var waiting)) waiting.TrySetResult(data);
                    break;
            }
        }

        private void Record(JsonObject message)
        {
            lock (_lock) _received.Add(message);
        }

        private async Task<JsonObject?> ReceiveAsync()
        {
            var buffer = new byte[16384];
            using var stream = new MemoryStream();
            while (true)
            {
                var result = await _socket.ReceiveAsync(new ArraySegment<byte>(buffer), CancellationToken.None).ConfigureAwait(false);
                if (result.MessageType == WebSocketMessageType.Close)
                {
                    ClientCloseStatus = result.CloseStatus;
                    try
                    {
                        await _sendLock.WaitAsync().ConfigureAwait(false);
                        if (_socket.State == WebSocketState.CloseReceived)
                            await _socket.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, "", CancellationToken.None).ConfigureAwait(false);
                    }
                    catch (Exception)
                    {
                        // gone
                    }
                    finally
                    {
                        _sendLock.Release();
                    }
                    return null;
                }
                stream.Write(buffer, 0, result.Count);
                if (!result.EndOfMessage) continue;
                return JsonNode.Parse(Encoding.UTF8.GetString(stream.ToArray())) as JsonObject;
            }
        }

        /// <summary>Reads until the client answers the close (or goes away).</summary>
        private async Task DrainAsync()
        {
            try
            {
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                var buffer = new byte[1024];
                while (_socket.State == WebSocketState.Open || _socket.State == WebSocketState.CloseSent)
                {
                    var result = await _socket.ReceiveAsync(new ArraySegment<byte>(buffer), timeout.Token).ConfigureAwait(false);
                    if (result.MessageType == WebSocketMessageType.Close) return;
                }
            }
            catch (Exception)
            {
                // gone
            }
        }
    }
}
