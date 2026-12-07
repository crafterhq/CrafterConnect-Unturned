using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;

namespace Crafter.Connectors.Core
{
    public sealed partial class DeliveryService
    {
        private static readonly JsonSerializerOptions CommandJson = new JsonSerializerOptions
        {
            PropertyNameCaseInsensitive = true,
        };

        private static int _sessionCounter;
        private volatile WebSocketSession? _session;

        /// <summary>Test hook: the socket session in use (null between sessions).</summary>
        internal bool HasWelcomedSession => _session?.IsWelcomed == true;

        /// <summary>
        /// One WebSocket session (section 9): connect with the bearer token, hello → welcome, then commands, acks,
        /// heartbeat, events and requests until the socket closes. Returns how it ended.
        /// </summary>
        private async Task<SessionOutcome> RunSessionAsync(CancellationToken token, Action? onWelcome)
        {
            var settings = _settings();
            var url = _options.WebSocketUrl ?? settings.WebSocketUrl;
            // Game-thread facts first: hello must follow the upgrade within 10 s even on a hibernating server
            var info = await SafeServerInfoAsync().ConfigureAwait(false);

            var socket = new ClientWebSocket();
            try
            {
                socket.Options.SetRequestHeader("Authorization", "Bearer " + settings.ServerToken);
                try
                {
                    socket.Options.SetRequestHeader("User-Agent", UserAgent(_game));
                }
                catch (ArgumentException)
                {
                    // Some runtimes treat User-Agent as a restricted header; it is informational only
                }
                using (var connectCts = CancellationTokenSource.CreateLinkedTokenSource(token))
                {
                    connectCts.CancelAfter(_options.ConnectTimeout);
                    try
                    {
                        await socket.ConnectAsync(new Uri(url), connectCts.Token).ConfigureAwait(false);
                    }
                    catch (Exception error) when (!token.IsCancellationRequested)
                    {
                        // Refused, timeout, non-101 upgrade response, TLS or proxy: a failed handshake
                        var failure = connectCts.IsCancellationRequested
                            ? "connect timeout"
                            : "connect failed: " + error.GetType().Name;
                        if (settings.Debug) _game.LogInfo($"[Crafter] WebSocket {failure} ({error.Message}).");
                        return new SessionOutcome { Failure = failure };
                    }
                }

                var session = new WebSocketSession(this, socket, settings, info, Interlocked.Increment(ref _sessionCounter), token);
                _session = session;
                try
                {
                    return await session.RunAsync(onWelcome).ConfigureAwait(false);
                }
                finally
                {
                    if (ReferenceEquals(_session, session)) _session = null;
                    session.Dispose();
                    ReturnCarrier(session.Carrier);
                }
            }
            finally
            {
                socket.Dispose();
            }
        }

        private async Task<ServerInfo> SafeServerInfoAsync()
        {
            try
            {
                var info = await _game.GetServerInfoAsync().ConfigureAwait(false);
                _lastInfo = info;
                return info;
            }
            catch (Exception) when (_lastInfo != null)
            {
                return _lastInfo!;
            }
            catch (Exception)
            {
                return new ServerInfo();
            }
        }

        private async Task<IReadOnlyList<OnlinePlayer>> SafeOnlinePlayersAsync()
        {
            try
            {
                var online = await _game.GetOnlinePlayersAsync().ConfigureAwait(false);
                _lastOnline = online;
                return online;
            }
            catch (GameBusyException)
            {
                return _lastOnline;
            }
        }

        /// <summary>A request the connector cannot answer with a result (section 9.9 error codes).</summary>
        private sealed class RequestFailure : Exception
        {
            public string Code { get; }

            public RequestFailure(string code, string message) : base(message)
            {
                Code = code;
            }
        }

        private sealed class WebSocketSession : IDisposable
        {
            private const int MaxInboundBytes = 256 * 1024;
            private const int MaxOpenRequests = 16;
            private const int MaxConsoleLines = 200;
            private const int MaxConsoleBytes = 16 * 1024;

            private readonly DeliveryService _owner;
            private readonly ClientWebSocket _socket;
            private readonly ConnectorSettings _settings;
            private readonly ServerInfo _info;
            private readonly CancellationToken _stopToken;
            private readonly CancellationTokenSource _cts;
            private readonly MessageIds _ids = new MessageIds();
            private readonly SemaphoreSlim _sendLock = new SemaphoreSlim(1, 1);
            private readonly SemaphoreSlim _ackSignal = new SemaphoreSlim(0);
            private readonly Dictionary<string, (List<OutboxEntry> Batch, DateTime SentUtc)> _ackMessages =
                new Dictionary<string, (List<OutboxEntry>, DateTime)>(StringComparer.Ordinal);
            private readonly HashSet<string> _reported = new HashSet<string>(StringComparer.Ordinal);
            private readonly HashSet<string> _accepted = new HashSet<string>(StringComparer.Ordinal);

            private TimeSpan _interval;
            private TimeSpan _timeout;
            private int _maxMessageBytes = 65536;
            private int _maxBatch = 100;
            private double _rate = 20;
            private double _burst = 60;
            private double _tokens = 60;
            private DateTime _tokensAt = DateTime.UtcNow;
            private string _identityType = "steam64";
            private long _lastInboundTicks;
            private int _openRequests;
            private volatile bool _dead;
            private volatile bool _welcomed;
            private bool _disposed;

            public WebSocketSession(DeliveryService owner, ClientWebSocket socket, ConnectorSettings settings,
                ServerInfo info, int number, CancellationToken stopToken)
            {
                _owner = owner;
                _socket = socket;
                _settings = settings;
                _info = info;
                _stopToken = stopToken;
                _cts = CancellationTokenSource.CreateLinkedTokenSource(stopToken);
                _interval = owner._options.HeartbeatInterval;
                _timeout = owner._options.HeartbeatTimeout;
                Carrier = "ws" + number + ":";
            }

            /// <summary>Prefix of the outbox carrier ids of this session.</summary>
            public string Carrier { get; }

            public bool IsWelcomed => _welcomed;

            public string? SessionId { get; private set; }

            private IGameAdapter Game => _owner._game;

            public void Dispose()
            {
                if (_disposed) return;
                _disposed = true;
                try
                {
                    _cts.Cancel();
                }
                catch (ObjectDisposedException)
                {
                    // already gone
                }
                _cts.Dispose();
            }

            public void SignalAcks()
            {
                try
                {
                    _ackSignal.Release();
                }
                catch (ObjectDisposedException)
                {
                    // session ended
                }
            }

            public async Task<SessionOutcome> RunAsync(Action? onWelcome)
            {
                var outcome = new SessionOutcome();
                var token = _cts.Token;
                var resume = _owner.TakeOutbox(100, 100, Carrier + "resume");
                DateTime welcomedAt = DateTime.UtcNow;
                var background = new List<Task>();
                try
                {
                    await SendAsync(Hello(resume), token).ConfigureAwait(false);

                    // 1. Wait for welcome
                    Envelope? welcome = null;
                    using (var welcomeCts = CancellationTokenSource.CreateLinkedTokenSource(token))
                    {
                        welcomeCts.CancelAfter(_owner._options.WelcomeTimeout);
                        try
                        {
                            while (welcome == null)
                            {
                                var text = await ReceiveAsync(welcomeCts.Token).ConfigureAwait(false);
                                if (text == null)
                                {
                                    SetClose(outcome);
                                    return outcome;
                                }
                                var message = Envelope.Parse(text);
                                if (message == null) continue;
                                if (message.Type == MessageTypes.Welcome) welcome = message;
                                else if (message.Type == MessageTypes.Error) LogError(message);
                            }
                        }
                        catch (OperationCanceledException) when (!_stopToken.IsCancellationRequested)
                        {
                            outcome.Failure = "no welcome within " + (int)_owner._options.WelcomeTimeout.TotalSeconds + " s";
                            _socket.Abort();
                            return outcome;
                        }
                    }

                    // 2. Session established
                    ApplyWelcome(welcome);
                    _owner.ConfirmOutbox(resume);
                    welcomedAt = DateTime.UtcNow;
                    Touch();
                    _welcomed = true;
                    outcome.Welcomed = true;
                    onWelcome?.Invoke();
                    Game.LogInfo($"[Crafter] Connected over WebSocket (session {SessionId ?? "?"}).");

                    background.Add(Task.Run(() => PingLoopAsync(token)));
                    background.Add(Task.Run(() => AckLoopAsync(token)));
                    background.Add(Task.Run(() => WatchdogAsync(token)));
                    if (_accepted.Contains(Capabilities.Players))
                        await SendSnapshotAsync(await _owner.SafeOnlinePlayersAsync().ConfigureAwait(false), token).ConfigureAwait(false);
                    SignalAcks();
                    _owner.ReleaseHeld();

                    // 3. Receive until the socket closes
                    while (true)
                    {
                        var text = await ReceiveAsync(token).ConfigureAwait(false);
                        if (text == null)
                        {
                            SetClose(outcome);
                            break;
                        }
                        Touch();
                        Dispatch(text);
                    }
                }
                catch (MessageTooBigException)
                {
                    outcome.CloseCode = CloseCodes.TooBig;
                    outcome.Failure = "inbound message above 256 KiB";
                }
                catch (Exception error) when (!_stopToken.IsCancellationRequested
                                              && (error is WebSocketException || error is OperationCanceledException
                                                  || error is IOException || error is ObjectDisposedException))
                {
                    outcome.Failure = _dead
                        ? $"no message for {(int)_timeout.TotalSeconds} s"
                        : "connection lost";
                }
                catch (OperationCanceledException)
                {
                    // stopping
                }
                finally
                {
                    if (_welcomed) outcome.Uptime = DateTime.UtcNow - welcomedAt;
                    _welcomed = false;
                    if (_stopToken.IsCancellationRequested) await CloseQuietlyAsync(WebSocketCloseStatus.NormalClosure, "shutdown").ConfigureAwait(false);
                    try
                    {
                        _cts.Cancel();
                    }
                    catch (ObjectDisposedException)
                    {
                        // already gone
                    }
                    try
                    {
                        await Task.WhenAll(background).ConfigureAwait(false);
                    }
                    catch (Exception)
                    {
                        // background loops end with the session
                    }
                }
                return outcome;
            }

            private void SetClose(SessionOutcome outcome)
            {
                outcome.CloseCode = _socket.CloseStatus.HasValue ? (int)_socket.CloseStatus.Value : (int?)null;
                outcome.CloseReason = _socket.CloseStatusDescription;
                if (outcome.CloseCode == null) outcome.Failure = "closed without a close frame";
            }

            private void Touch() => Interlocked.Exchange(ref _lastInboundTicks, DateTime.UtcNow.Ticks);

            #region Messages out

            private Envelope NewMessage(string type, JsonObject? data = null, string? re = null, string? name = null) =>
                new Envelope
                {
                    Type = type,
                    Id = _ids.Next(),
                    Ts = Envelope.Now(),
                    Re = re,
                    Name = name,
                    Data = data ?? new JsonObject(),
                };

            private Envelope Hello(List<OutboxEntry> resume)
            {
                var caps = new JsonArray();
                foreach (var cap in _owner.SupportedCapabilities()) caps.Add(cap);
                var acks = new JsonArray();
                var nacks = new JsonArray();
                foreach (var entry in resume)
                {
                    if (entry.IsNack) nacks.Add(new JsonObject { ["commandId"] = entry.CommandId, ["reason"] = entry.Status });
                    else acks.Add(new JsonObject { ["commandId"] = entry.CommandId, ["status"] = entry.Status });
                }
                var data = new JsonObject
                {
                    ["protocol"] = new JsonObject { ["min"] = 3, ["max"] = 3 },
                    ["game"] = Game.Game,
                    ["platform"] = Game.Platform,
                    ["pluginVersion"] = Game.PluginVersion,
                    ["gameVersion"] = _info.GameVersion,
                    ["maxPlayers"] = _info.MaxPlayers,
                    ["capabilities"] = caps,
                    ["onlineOnly"] = _settings.OnlineOnly,
                    ["resume"] = new JsonObject { ["acks"] = acks, ["nacks"] = nacks },
                };
                return NewMessage(MessageTypes.Hello, data);
            }

            private void ApplyWelcome(Envelope welcome)
            {
                var data = welcome.Data;
                SessionId = Json.Str(data["sessionId"]);
                _identityType = Json.Str(data["identityType"]) ?? _identityType;
                if (data["capabilities"] is JsonArray accepted)
                {
                    foreach (var item in accepted)
                    {
                        var cap = Json.Str(item);
                        if (cap != null) _accepted.Add(cap);
                    }
                }
                if (data["heartbeat"] is JsonObject heartbeat)
                {
                    var interval = Json.Long(heartbeat["intervalMs"]);
                    var timeout = Json.Long(heartbeat["timeoutMs"]);
                    if (interval > 0) _interval = TimeSpan.FromMilliseconds(interval.Value);
                    if (timeout > 0) _timeout = TimeSpan.FromMilliseconds(timeout.Value);
                }
                if (data["limits"] is JsonObject limits)
                {
                    _maxMessageBytes = (int)(Json.Long(limits["maxMessageBytes"]) ?? _maxMessageBytes);
                    _maxBatch = (int)Math.Max(1, Json.Long(limits["maxBatch"]) ?? _maxBatch);
                    _rate = Math.Max(1, Json.Long(limits["ratePerSecond"]) ?? (long)_rate);
                    _burst = Math.Max(1, Json.Long(limits["burst"]) ?? (long)_burst);
                    _tokens = _burst;
                }
            }

            /// <summary>Sends one message; false when it could not be sent (socket gone or message too large).</summary>
            private async Task<bool> SendAsync(Envelope message, CancellationToken token)
            {
                var bytes = Encoding.UTF8.GetBytes(message.Serialize());
                if (bytes.Length > _maxMessageBytes)
                {
                    Game.LogWarning($"[Crafter] Not sending a {message.Type} message of {bytes.Length} bytes (limit {_maxMessageBytes}).");
                    return false;
                }
                await _sendLock.WaitAsync(token).ConfigureAwait(false);
                try
                {
                    await TakeRateTokenAsync(token).ConfigureAwait(false);
                    await _socket.SendAsync(new ArraySegment<byte>(bytes), WebSocketMessageType.Text, true, token).ConfigureAwait(false);
                    return true;
                }
                finally
                {
                    _sendLock.Release();
                }
            }

            /// <summary>Fire-and-forget send; a broken socket is noticed by the receive loop.</summary>
            private void Post(Envelope message)
            {
                _ = PostAsync(message);
            }

            private async Task PostAsync(Envelope message)
            {
                try
                {
                    await SendAsync(message, _cts.Token).ConfigureAwait(false);
                }
                catch (Exception)
                {
                    // socket closing
                }
            }

            /// <summary>Token bucket from welcome.limits (20/s, burst 60): stay under the backend's inbound limit.</summary>
            private async Task TakeRateTokenAsync(CancellationToken token)
            {
                while (true)
                {
                    var now = DateTime.UtcNow;
                    _tokens = Math.Min(_burst, _tokens + (now - _tokensAt).TotalSeconds * _rate);
                    _tokensAt = now;
                    if (_tokens >= 1)
                    {
                        _tokens -= 1;
                        return;
                    }
                    await Task.Delay(TimeSpan.FromSeconds((1 - _tokens) / _rate), token).ConfigureAwait(false);
                }
            }

            /// <summary>Normal close (1000) when the plugin unloads.</summary>
            public async Task CloseForShutdownAsync()
            {
                if (!await _sendLock.WaitAsync(TimeSpan.FromSeconds(1)).ConfigureAwait(false)) return;
                try
                {
                    await CloseQuietlyAsync(WebSocketCloseStatus.NormalClosure, "shutdown").ConfigureAwait(false);
                }
                finally
                {
                    _sendLock.Release();
                }
            }

            private async Task CloseQuietlyAsync(WebSocketCloseStatus status, string reason)
            {
                if (_socket.State != WebSocketState.Open && _socket.State != WebSocketState.CloseReceived) return;
                try
                {
                    using (var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2)))
                        await _socket.CloseOutputAsync(status, reason, cts.Token).ConfigureAwait(false);
                }
                catch (Exception)
                {
                    _socket.Abort();
                }
            }

            #endregion

            #region Messages in

            private sealed class MessageTooBigException : Exception
            {
            }

            /// <summary>One text message, or null when the backend closed the socket.</summary>
            private async Task<string?> ReceiveAsync(CancellationToken token)
            {
                var buffer = new byte[8192];
                using (var message = new MemoryStream())
                {
                    while (true)
                    {
                        var result = await _socket.ReceiveAsync(new ArraySegment<byte>(buffer), token).ConfigureAwait(false);
                        if (result.MessageType == WebSocketMessageType.Close)
                        {
                            await CloseQuietlyAsync(WebSocketCloseStatus.NormalClosure, "").ConfigureAwait(false);
                            return null;
                        }
                        message.Write(buffer, 0, result.Count);
                        if (message.Length > MaxInboundBytes)
                        {
                            await CloseQuietlyAsync(WebSocketCloseStatus.MessageTooBig, "message too big").ConfigureAwait(false);
                            throw new MessageTooBigException();
                        }
                        if (!result.EndOfMessage) continue;
                        if (result.MessageType != WebSocketMessageType.Text) return ""; // binary frames are not used
                        return Encoding.UTF8.GetString(message.GetBuffer(), 0, (int)message.Length);
                    }
                }
            }

            private void Dispatch(string text)
            {
                var message = Envelope.Parse(text);
                if (message == null || message.V != Envelope.Version)
                {
                    Debug("Ignored a message that is not a protocol 3 envelope.");
                    return;
                }
                switch (message.Type)
                {
                    case MessageTypes.Command:
                        OnCommand(message);
                        break;
                    case MessageTypes.Ping:
                        Post(NewMessage(MessageTypes.Pong, re: message.Id));
                        break;
                    case MessageTypes.Pong:
                        break;
                    case MessageTypes.Response:
                        OnResponse(message);
                        break;
                    case MessageTypes.Request:
                        _ = HandleRequestAsync(message);
                        break;
                    case MessageTypes.Event:
                        // connectors.config / settings.updated: this connector declares neither capability
                        Debug($"Ignored event {message.Name ?? "?"}.");
                        break;
                    case MessageTypes.Error:
                        LogError(message);
                        break;
                    default:
                        Debug($"Ignored message type {message.Type}.");
                        break;
                }
            }

            private void OnCommand(Envelope message)
            {
                PendingCommand? command;
                try
                {
                    command = JsonSerializer.Deserialize<PendingCommand>(message.Data.ToJsonString(), CommandJson);
                }
                catch (JsonException)
                {
                    command = null;
                }
                if (command == null || string.IsNullOrEmpty(command.CommandId))
                {
                    Debug("Ignored a command without commandId.");
                    return;
                }
                _owner.EnqueuePush(command);
            }

            private void OnResponse(Envelope message)
            {
                if (message.Re == null) return;
                (List<OutboxEntry> Batch, DateTime SentUtc) sent;
                lock (_ackMessages)
                {
                    if (!_ackMessages.TryGetValue(message.Re, out sent)) return;
                    _ackMessages.Remove(message.Re);
                }
                if (Json.Bool(message.Data["ok"]) == true)
                {
                    _owner.ConfirmOutbox(sent.Batch);
                }
                else
                {
                    // Kept and sent again (acks are idempotent)
                    _owner.ReturnToOutbox(sent.Batch);
                    Debug("An ack batch was not accepted; it is sent again.");
                    SignalAcks();
                }
            }

            private void LogError(Envelope message)
            {
                var code = Json.Str(message.Data["code"]) ?? "?";
                if (code == "server_token_invalid") return; // close 4001 follows and is logged once
                Game.LogWarning($"[Crafter] The backend rejected a message ({code}).");
            }

            private void Debug(string line)
            {
                if (_settings.Debug) Game.LogInfo("[Crafter] " + line);
            }

            #endregion

            #region Loops

            private async Task PingLoopAsync(CancellationToken token)
            {
                try
                {
                    while (!token.IsCancellationRequested)
                    {
                        await Task.Delay(_interval, token).ConfigureAwait(false);
                        var online = await _owner.SafeOnlinePlayersAsync().ConfigureAwait(false);
                        await SendAsync(NewMessage(MessageTypes.Ping, new JsonObject
                        {
                            ["online"] = online.Count,
                            ["maxPlayers"] = (_owner._lastInfo ?? _info).MaxPlayers,
                        }), token).ConfigureAwait(false);
                        // Missed a join / quit (map change, hook not available): send the full list again
                        if (_accepted.Contains(Capabilities.Players) && !SameAsReported(online))
                            await SendSnapshotAsync(online, token).ConfigureAwait(false);
                    }
                }
                catch (Exception)
                {
                    // session ending
                }
            }

            private async Task WatchdogAsync(CancellationToken token)
            {
                try
                {
                    while (!token.IsCancellationRequested)
                    {
                        var step = TimeSpan.FromTicks(Math.Max(TimeSpan.FromMilliseconds(20).Ticks,
                            Math.Min(TimeSpan.FromSeconds(1).Ticks, _timeout.Ticks / 5)));
                        await Task.Delay(step, token).ConfigureAwait(false);
                        var silent = DateTime.UtcNow - new DateTime(Interlocked.Read(ref _lastInboundTicks), DateTimeKind.Utc);
                        if (silent <= _timeout) continue;
                        _dead = true;
                        Game.LogWarning($"[Crafter] No message from the backend for {(int)_timeout.TotalSeconds} s; reconnecting.");
                        _socket.Abort();
                        return;
                    }
                }
                catch (OperationCanceledException)
                {
                    // session ending
                }
            }

            private async Task AckLoopAsync(CancellationToken token)
            {
                var responseTimeout = _owner._options.AckResponseTimeout;
                try
                {
                    while (!token.IsCancellationRequested)
                    {
                        await _ackSignal.WaitAsync(responseTimeout, token).ConfigureAwait(false);
                        ExpireAckMessages(responseTimeout);
                        // Acks that are ready within the window go in one message
                        await Task.Delay(_owner._options.AckBatchDelay, token).ConfigureAwait(false);
                        while (!token.IsCancellationRequested)
                        {
                            var id = _ids.Next();
                            var batch = _owner.TakeOutbox(_maxBatch, _maxBatch, Carrier + id);
                            if (batch.Count == 0) break;
                            var acks = new JsonArray();
                            var nacks = new JsonArray();
                            foreach (var entry in batch)
                            {
                                if (entry.IsNack) nacks.Add(new JsonObject { ["commandId"] = entry.CommandId, ["reason"] = entry.Status });
                                else acks.Add(new JsonObject { ["commandId"] = entry.CommandId, ["status"] = entry.Status });
                            }
                            lock (_ackMessages) _ackMessages[id] = (batch, DateTime.UtcNow);
                            var message = new Envelope
                            {
                                Type = MessageTypes.Ack,
                                Id = id,
                                Ts = Envelope.Now(),
                                Data = new JsonObject { ["acks"] = acks, ["nacks"] = nacks },
                            };
                            if (await SendAsync(message, token).ConfigureAwait(false)) continue;
                            lock (_ackMessages) _ackMessages.Remove(id);
                            _owner.ReturnToOutbox(batch);
                            break;
                        }
                    }
                }
                catch (Exception)
                {
                    // session ending: unconfirmed acks go back to the outbox (ReturnCarrier)
                }
            }

            /// <summary>Ack messages without a response in time go back to the outbox and are sent again.</summary>
            private void ExpireAckMessages(TimeSpan timeout)
            {
                List<List<OutboxEntry>> expired;
                lock (_ackMessages)
                {
                    var now = DateTime.UtcNow;
                    var ids = _ackMessages.Where(p => now - p.Value.SentUtc > timeout).Select(p => p.Key).ToList();
                    expired = ids.Select(id => _ackMessages[id].Batch).ToList();
                    foreach (var id in ids) _ackMessages.Remove(id);
                }
                foreach (var batch in expired) _owner.ReturnToOutbox(batch);
                if (expired.Count > 0) SignalAcks();
            }

            #endregion

            #region Players

            private JsonObject PlayerJson(OnlinePlayer player) => new JsonObject
            {
                ["identity"] = new JsonObject
                {
                    ["type"] = !string.IsNullOrEmpty(player.SteamId64) ? _identityType : "game_account",
                    ["value"] = IdentityOf(player),
                },
                ["name"] = player.Name,
            };

            public void SendPlayerEvent(string name, OnlinePlayer player)
            {
                if (!_welcomed || !_accepted.Contains(Capabilities.Players)) return;
                var id = IdentityOf(player);
                if (string.IsNullOrEmpty(id)) return;
                lock (_reported)
                {
                    if (name == "player.join") _reported.Add(id!);
                    else _reported.Remove(id!);
                }
                Post(NewMessage(MessageTypes.Event, PlayerJson(player), name: name));
            }

            private bool SameAsReported(IReadOnlyList<OnlinePlayer> online)
            {
                var ids = new HashSet<string>(online.Select(IdentityOf).Where(id => !string.IsNullOrEmpty(id)).Select(id => id!), StringComparer.Ordinal);
                lock (_reported) return ids.SetEquals(_reported);
            }

            /// <summary>players.snapshot (max 1000 players and within the message size limit).</summary>
            private async Task SendSnapshotAsync(IReadOnlyList<OnlinePlayer> online, CancellationToken token)
            {
                var players = online.Where(p => !string.IsNullOrEmpty(IdentityOf(p))).Take(1000).ToList();
                lock (_reported)
                {
                    _reported.Clear();
                    foreach (var player in players) _reported.Add(IdentityOf(player)!);
                }
                var count = players.Count;
                while (true)
                {
                    var list = new JsonArray();
                    foreach (var player in players.Take(count)) list.Add(PlayerJson(player));
                    var message = NewMessage(MessageTypes.Event, new JsonObject
                    {
                        ["players"] = list,
                        ["maxPlayers"] = (_owner._lastInfo ?? _info).MaxPlayers,
                    }, name: "players.snapshot");
                    if (count == 0 || Encoding.UTF8.GetByteCount(message.Serialize()) <= _maxMessageBytes)
                    {
                        await SendAsync(message, token).ConfigureAwait(false);
                        return;
                    }
                    count /= 2;
                }
            }

            #endregion

            #region Requests (backend → connector)

            private static readonly Dictionary<string, string> MethodCapabilities = new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["player.online"] = Capabilities.PlayerOnline,
                ["players.list"] = Capabilities.Players,
                ["server.status"] = Capabilities.ServerStatus,
                ["console.exec"] = Capabilities.Console,
            };

            private async Task HandleRequestAsync(Envelope request)
            {
                JsonObject data;
                try
                {
                    data = await AnswerAsync(request).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    return; // session ending: the backend times the request out
                }
                Post(NewMessage(MessageTypes.Response, data, re: request.Id));
            }

            private async Task<JsonObject> AnswerAsync(Envelope request)
            {
                JsonObject data;
                if (Interlocked.Increment(ref _openRequests) > MaxOpenRequests)
                {
                    Interlocked.Decrement(ref _openRequests);
                    return Failure("busy", "Too many open requests");
                }
                try
                {
                    try
                    {
                        var work = ExecuteRequestAsync(request.Name ?? "", request.Data);
                        var finished = await Task.WhenAny(work, Task.Delay(_owner._options.RequestHandlerTimeout, _cts.Token)).ConfigureAwait(false);
                        if (finished != work)
                        {
                            data = Failure("timeout", "The game server did not answer in time");
                            _ = work.ContinueWith(t => t.Exception, TaskContinuationOptions.OnlyOnFaulted);
                        }
                        else
                        {
                            data = new JsonObject { ["ok"] = true, ["result"] = await work.ConfigureAwait(false) };
                        }
                    }
                    catch (RequestFailure failure)
                    {
                        data = Failure(failure.Code, failure.Message);
                    }
                    catch (GameBusyException)
                    {
                        data = Failure("busy", "The game thread is not available right now");
                    }
                    catch (Exception error) when (!(error is OperationCanceledException))
                    {
                        data = Failure("failed", error.GetType().Name);
                    }
                }
                finally
                {
                    Interlocked.Decrement(ref _openRequests);
                }
                return data;
            }

            private static JsonObject Failure(string code, string message) => new JsonObject
            {
                ["ok"] = false,
                ["error"] = new JsonObject { ["code"] = code, ["message"] = message },
            };

            private async Task<JsonObject> ExecuteRequestAsync(string name, JsonObject data)
            {
                if (!MethodCapabilities.TryGetValue(name, out var capability)
                    || !_owner.SupportedCapabilities().Contains(capability))
                    throw new RequestFailure("unknown_method", name + " is not supported");
                if (!_accepted.Contains(capability))
                    throw new RequestFailure("capability_missing", capability + " was not accepted for this session");

                switch (name)
                {
                    case "player.online":
                    {
                        var id = Json.Str((data["identity"] as JsonObject)?["value"]);
                        if (string.IsNullOrEmpty(id)) throw new RequestFailure("invalid_params", "identity.value is required");
                        var online = await Game.GetOnlinePlayersAsync().ConfigureAwait(false);
                        var player = FindOnline(id, online);
                        var result = new JsonObject { ["online"] = player != null };
                        if (player != null) result["name"] = player.Name;
                        return result;
                    }
                    case "players.list":
                    {
                        var online = await Game.GetOnlinePlayersAsync().ConfigureAwait(false);
                        var list = new JsonArray();
                        foreach (var player in online.Where(p => !string.IsNullOrEmpty(IdentityOf(p))).Take(1000))
                            list.Add(PlayerJson(player));
                        return new JsonObject { ["players"] = list, ["maxPlayers"] = (_owner._lastInfo ?? _info).MaxPlayers };
                    }
                    case "server.status":
                    {
                        ServerStatus status;
                        if (Game is IServerStatusProvider provider)
                        {
                            status = await provider.GetServerStatusAsync().ConfigureAwait(false);
                        }
                        else
                        {
                            var online = await Game.GetOnlinePlayersAsync().ConfigureAwait(false);
                            var info = await _owner.SafeServerInfoAsync().ConfigureAwait(false);
                            status = new ServerStatus { Online = online.Count, MaxPlayers = info.MaxPlayers, GameVersion = info.GameVersion };
                        }
                        var result = new JsonObject { ["online"] = status.Online, ["maxPlayers"] = status.MaxPlayers };
                        if (status.GameVersion != null) result["gameVersion"] = status.GameVersion;
                        if (status.Map != null) result["map"] = status.Map;
                        if (status.UptimeSeconds != null) result["uptimeSeconds"] = status.UptimeSeconds.Value;
                        if (status.Tps != null) result["tps"] = Math.Round(status.Tps.Value, 1);
                        return result;
                    }
                    case "console.exec":
                    {
                        var command = Json.Str(data["command"]);
                        if (!CommandTemplate.IsSafeConsoleInput(command))
                            throw new RequestFailure("invalid_params", "command must be one line without control characters");
                        var output = await ((IConsoleProvider)Game).RunConsoleAsync(command!.Trim()).ConfigureAwait(false);
                        Game.LogInfo("[Crafter] Ran a console command from the Crafter panel.");
                        return ConsoleResult(output.Lines);
                    }
                    default:
                        throw new RequestFailure("unknown_method", name + " is not supported");
                }
            }

            /// <summary>At most 200 lines and 16 KiB of output.</summary>
            internal static JsonObject ConsoleResult(IReadOnlyList<string> lines)
            {
                var output = new JsonArray();
                var bytes = 0;
                var truncated = false;
                foreach (var line in lines)
                {
                    var size = Encoding.UTF8.GetByteCount(line ?? "");
                    if (output.Count >= MaxConsoleLines || bytes + size > MaxConsoleBytes)
                    {
                        truncated = true;
                        break;
                    }
                    output.Add(line ?? "");
                    bytes += size;
                }
                return new JsonObject { ["output"] = output, ["truncated"] = truncated };
            }

            #endregion
        }
    }
}
