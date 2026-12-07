using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;

namespace Crafter.Connectors.Core
{
    /// <summary>
    /// The game thread did not run the work in time (for example a hibernating CS2 server). Not a delivery failure:
    /// the command is not acked and is tried again later.
    /// </summary>
    public sealed class GameBusyException : Exception
    {
        public GameBusyException() : base("The game thread is not available right now") { }
    }

    /// <summary>What a game platform provides to the shared delivery loop.</summary>
    public interface IGameAdapter
    {
        /// <summary>Catalog game id (rust, cs2, unturned, …).</summary>
        string Game { get; }

        /// <summary>Catalog platform id (counterstrikesharp, openmod, …).</summary>
        string Platform { get; }

        string PluginVersion { get; }

        /// <summary>Folder for the executed-command journal and the saved token.</summary>
        string DataDirectory { get; }

        /// <summary>Players online now; implementations switch to the game thread when needed.</summary>
        Task<IReadOnlyList<OnlinePlayer>> GetOnlinePlayersAsync();

        /// <summary>Runs one console command on the game thread; throws when the game rejects it.</summary>
        Task ExecuteAsync(string command);

        Task<ServerInfo> GetServerInfoAsync();

        /// <summary>Stores a new token (and server id) so it survives restarts.</summary>
        void SaveToken(string serverToken, string serverId);

        void LogInfo(string message);
        void LogWarning(string message);
        void LogError(string message);
    }

    /// <summary>Transport currently used by <see cref="DeliveryService"/>.</summary>
    public enum TransportMode
    {
        Stopped,
        WebSocket,
        Http,
    }

    /// <summary>
    /// The protocol loop shared by C# connectors (backend docs/architecture/game-connectors.md): WebSocket protocol 3
    /// (section 9) as the primary transport with automatic fallback to HTTP long-poll (sections 4.3–4.5), commands with
    /// {variables}, ack / nack through an outbox, and a local journal plus an in-flight set so a command runs at most
    /// once whichever transport delivers it.
    /// </summary>
    public sealed partial class DeliveryService : IDisposable
    {
        private static readonly TimeSpan HeartbeatEvery = TimeSpan.FromSeconds(30);
        private static readonly TimeSpan MaxBackoff = TimeSpan.FromMinutes(5);
        private const int MaxHeld = 1000;
        private const int MaxHttpPlayerEvents = 200;

        private readonly IGameAdapter _game;
        private readonly Func<ConnectorSettings> _settings;
        private readonly CrafterApiClient _api;
        private readonly ExecutedJournal _journal;
        private readonly TransportOptions _options;
        private readonly ReconnectPolicy _policy;

        // Acks and nacks wait here until a transport confirmed them (HTTP 200 or a response with ok: true)
        private readonly List<OutboxEntry> _outbox = new List<OutboxEntry>();
        private readonly object _ackLock = new object();

        // Commands being executed, queued for execution or held for an offline player: never started twice
        private readonly HashSet<string> _inFlight = new HashSet<string>(StringComparer.Ordinal);
        private readonly List<PendingCommand> _held = new List<PendingCommand>();
        private readonly object _workLock = new object();
        private readonly ConcurrentQueue<WorkItem> _work = new ConcurrentQueue<WorkItem>();
        private readonly SemaphoreSlim _workSignal = new SemaphoreSlim(0);

        private readonly List<KeyValuePair<string, object>> _httpPlayerEvents = new List<KeyValuePair<string, object>>();

        private CancellationTokenSource? _cts;
        private Task? _loop;
        private Task? _worker;
        private DateTime _lastHeartbeat = DateTime.MinValue;
        private bool _helloSent;
        private TimeSpan _backoff = TimeSpan.Zero;
        private volatile bool _revoked;
        private int _revokedLogged;
        private volatile bool _httpStopRequested;
        private volatile bool _stopping;
        private volatile TransportMode _mode = TransportMode.Stopped;
        private DateTime _nextProbeUtc = DateTime.MaxValue;
        private volatile IReadOnlyList<OnlinePlayer> _lastOnline = Array.Empty<OnlinePlayer>();
        private ServerInfo? _lastInfo;

        public DeliveryService(IGameAdapter game, Func<ConnectorSettings> settings)
            : this(game, settings, null, null)
        {
        }

        /// <summary>Sends API requests through <paramref name="handler"/> (tests pass a fake API); null = the default.</summary>
        public DeliveryService(IGameAdapter game, Func<ConnectorSettings> settings, HttpMessageHandler? handler)
            : this(game, settings, handler, null)
        {
        }

        /// <summary>Full constructor: <paramref name="options"/> null = protocol defaults.</summary>
        public DeliveryService(
            IGameAdapter game, Func<ConnectorSettings> settings, HttpMessageHandler? handler, TransportOptions? options)
        {
            _game = game;
            _settings = settings;
            _options = options ?? new TransportOptions();
            _policy = new ReconnectPolicy(_options);
            _api = new CrafterApiClient(settings, UserAgent(game), handler);
            _journal = new ExecutedJournal(game.DataDirectory);
        }

        public static string UserAgent(IGameAdapter game) =>
            $"CrafterConnector/{game.PluginVersion} ({game.Game}; {game.Platform})";

        /// <summary>HTTP retry delay after a failed cycle: 5 s, doubling, at most 5 min (protocol section 4.5).</summary>
        public static TimeSpan NextBackoff(TimeSpan current) =>
            current <= TimeSpan.Zero
                ? TimeSpan.FromSeconds(5)
                : TimeSpan.FromTicks(Math.Min(current.Ticks * 2, MaxBackoff.Ticks));

        public bool IsRunning => _loop != null && !_loop.IsCompleted;

        /// <summary>The transport in use right now.</summary>
        public TransportMode Mode => IsRunning ? _mode : TransportMode.Stopped;

        /// <summary>True after a 401 / close 4001 until the connect command runs again.</summary>
        public bool Revoked => _revoked;

        /// <summary>One line for the status command: transport and session, never the token.</summary>
        public string TransportStatus
        {
            get
            {
                if (_revoked) return "stopped (token revoked)";
                switch (Mode)
                {
                    case TransportMode.WebSocket:
                        var session = _session;
                        return session != null && session.IsWelcomed
                            ? $"websocket (session {session.SessionId ?? "?"})"
                            : "websocket (connecting)";
                    case TransportMode.Http:
                        if (!_settings().UseWebSocket) return "http long-poll (transport: http)";
                        var probe = _nextProbeUtc - DateTime.UtcNow;
                        return probe > TimeSpan.Zero && probe < TimeSpan.FromDays(1)
                            ? $"http long-poll (WebSocket retry in {(int)Math.Ceiling(probe.TotalMinutes)} min)"
                            : "http long-poll (trying WebSocket)";
                    default:
                        return "stopped";
                }
            }
        }

        /// <summary>First 8 characters of the token, the only part that may be logged.</summary>
        public static string TokenPrefix(string? token) =>
            string.IsNullOrEmpty(token) ? "(none)" : token!.Substring(0, Math.Min(8, token.Length)) + "…";

        public void Start()
        {
            Stop();
            var settings = _settings();
            if (string.IsNullOrWhiteSpace(settings.ServerToken))
            {
                _game.LogWarning("[Crafter] Not linked yet. Create a link code in the Crafter panel and run the connect command.");
                return;
            }
            _revoked = false;
            _revokedLogged = 0;
            _helloSent = false;
            _policy.Reset();
            _cts = new CancellationTokenSource();
            var token = _cts.Token;
            _worker = Task.Run(() => WorkerAsync(token));
            _loop = Task.Run(() => RunAsync(token));
            _game.LogInfo($"[Crafter] Delivery started (token {TokenPrefix(settings.ServerToken)}, transport {(settings.UseWebSocket ? "websocket with http fallback" : "http long-poll")}, online-only {settings.OnlineOnly}).");
        }

        public void Stop()
        {
            var cts = _cts;
            _cts = null;
            if (cts == null) return;
            _stopping = true;
            try
            {
                // Say goodbye (close 1000) so the backend does not wait for the heartbeat timeout
                _session?.CloseForShutdownAsync().Wait(TimeSpan.FromSeconds(2));
            }
            catch (AggregateException)
            {
                // best effort
            }
            cts.Cancel();
            try
            {
                _loop?.Wait(TimeSpan.FromSeconds(5));
                _worker?.Wait(TimeSpan.FromSeconds(2));
            }
            catch (AggregateException)
            {
                // cancelled
            }
            cts.Dispose();
            _loop = null;
            _worker = null;
            _mode = TransportMode.Stopped;
            _stopping = false;
            lock (_workLock)
            {
                // Not acked, so the backend hands these out again; a new start must be able to run them
                _inFlight.Clear();
                _held.Clear();
            }
            while (_work.TryDequeue(out _))
            {
            }
        }

        public void Dispose()
        {
            Stop();
            _api.Dispose();
        }

        /// <summary>Registers this server with a link code and starts delivering.</summary>
        public async Task<ConnectResult> ConnectAsync(string code)
        {
            var info = await _game.GetServerInfoAsync().ConfigureAwait(false);
            var result = await _api
                .ConnectAsync(code.Trim(), _game.Game, _game.Platform, _game.PluginVersion, info, CancellationToken.None)
                .ConfigureAwait(false);
            _game.SaveToken(result.ServerToken, result.ServerId);
            _game.LogInfo($"[Crafter] Linked to store \"{result.StoreName ?? "?"}\" (token {TokenPrefix(result.ServerToken)}).");
            Start();
            return result;
        }

        /// <summary>
        /// Call from the game's player-connected hook (any thread). Sends <c>player.join</c> on the WebSocket (or a
        /// <c>player_join</c> event over HTTP) and runs commands held for this player.
        /// </summary>
        public void NotifyPlayerJoined(OnlinePlayer player)
        {
            if (player == null || !IsRunning) return;
            var id = IdentityOf(player);
            if (string.IsNullOrEmpty(id)) return;
            var current = _lastOnline.Where(p => IdentityOf(p) != id).ToList();
            current.Add(player);
            _lastOnline = current;
            var session = _session;
            if (session != null && session.IsWelcomed) session.SendPlayerEvent("player.join", player);
            else if (_mode == TransportMode.Http) QueueHttpPlayerEvent("player_join", player);
            ReleaseHeld();
        }

        /// <summary>Call from the game's player-disconnected hook (any thread).</summary>
        public void NotifyPlayerLeft(OnlinePlayer player)
        {
            if (player == null || !IsRunning) return;
            var id = IdentityOf(player);
            if (string.IsNullOrEmpty(id)) return;
            _lastOnline = _lastOnline.Where(p => IdentityOf(p) != id).ToList();
            var session = _session;
            if (session != null && session.IsWelcomed) session.SendPlayerEvent("player.quit", player);
            else if (_mode == TransportMode.Http) QueueHttpPlayerEvent("player_left", player);
        }

        /// <summary>Capabilities this connector implements (section 9.10); only these are sent in <c>hello</c>.</summary>
        public IReadOnlyList<string> SupportedCapabilities()
        {
            var list = new List<string> { Capabilities.Players, Capabilities.PlayerOnline, Capabilities.ServerStatus };
            if (_game is IConsoleProvider console && console.ConsoleEnabled) list.Add(Capabilities.Console);
            return list;
        }

        #region Supervisor

        private async Task RunAsync(CancellationToken token)
        {
            var wsAllowed = _settings().UseWebSocket;
            _mode = wsAllowed ? TransportMode.WebSocket : TransportMode.Http;
            _nextProbeUtc = DateTime.MaxValue;
            Task? http = null;
            try
            {
                while (!token.IsCancellationRequested && !_revoked)
                {
                    SessionOutcome outcome;
                    if (_mode == TransportMode.Http)
                    {
                        if (http == null || http.IsCompleted)
                        {
                            _httpStopRequested = false;
                            http = Task.Run(() => RunHttpLoopAsync(token));
                        }
                        else
                        {
                            // Still finishing its last long poll after a switch: keep it
                            _httpStopRequested = false;
                        }
                        if (!wsAllowed)
                        {
                            await http.ConfigureAwait(false);
                            return;
                        }
                        var wait = _nextProbeUtc - DateTime.UtcNow;
                        if (wait > TimeSpan.Zero)
                        {
                            var delay = Task.Delay(wait > TimeSpan.FromDays(1) ? TimeSpan.FromDays(1) : wait, token);
                            await Task.WhenAny(http, delay).ConfigureAwait(false);
                            continue; // re-check: stopped, revoked, HTTP loop ended or probe due
                        }
                        // Probe: on welcome the HTTP loop finishes its current long poll and stops
                        outcome = await RunSessionAsync(token, () =>
                        {
                            _mode = TransportMode.WebSocket;
                            _httpStopRequested = true;
                            _game.LogInfo("[Crafter] WebSocket is back; leaving HTTP long-poll mode.");
                        }).ConfigureAwait(false);
                        if (!outcome.Welcomed)
                        {
                            if (outcome.EffectiveCode == CloseCodes.TokenInvalid)
                            {
                                Revoke();
                                return;
                            }
                            _nextProbeUtc = DateTime.UtcNow + (outcome.EffectiveCode == CloseCodes.ProtocolUnsupported
                                ? _options.ProtocolUnsupportedRetry
                                : _options.FallbackProbeInterval);
                            if (_settings().Debug)
                                _game.LogInfo($"[Crafter] WebSocket probe failed ({outcome.Failure ?? "close " + outcome.EffectiveCode}); staying on HTTP.");
                            continue;
                        }
                        _policy.Reset();
                    }
                    else
                    {
                        outcome = await RunSessionAsync(token, null).ConfigureAwait(false);
                    }
                    if (token.IsCancellationRequested || _stopping) return;

                    var decision = _policy.Decide(outcome);
                    if (decision.Warning != null) _game.LogWarning(decision.Warning);
                    switch (decision.Action)
                    {
                        case ReconnectAction.Stop:
                            Revoke();
                            return;
                        case ReconnectAction.FallbackToHttp:
                            _mode = TransportMode.Http;
                            _nextProbeUtc = DateTime.UtcNow + decision.Delay;
                            continue;
                    }
                    if (_settings().Debug || outcome.Welcomed)
                        _game.LogInfo($"[Crafter] WebSocket closed ({outcome.Failure ?? "code " + outcome.EffectiveCode}); reconnecting in {Math.Max(1, (int)Math.Round(decision.Delay.TotalSeconds))}s.");
                    await Task.Delay(decision.Delay, token).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
                // stopping
            }
            finally
            {
                _httpStopRequested = true;
            }
        }

        /// <summary>Token revoked (401 or close 4001): stop every transport and log one line.</summary>
        private void Revoke()
        {
            _revoked = true;
            _httpStopRequested = true;
            if (Interlocked.Exchange(ref _revokedLogged, 1) == 0)
                _game.LogError("[Crafter] The server token was revoked (server removed or reconnected). Run the connect command with a new link code.");
            try
            {
                _cts?.Cancel();
            }
            catch (ObjectDisposedException)
            {
                // already stopped
            }
        }

        #endregion

        #region HTTP long-poll

        private async Task RunHttpLoopAsync(CancellationToken token)
        {
            _helloSent = false;
            _backoff = TimeSpan.Zero;
            while (!token.IsCancellationRequested && !_revoked && !_httpStopRequested)
            {
                var delay = TimeSpan.Zero;
                try
                {
                    await CycleAsync(token).ConfigureAwait(false);
                    _backoff = TimeSpan.Zero;
                    delay = TimeSpan.FromMilliseconds(_api.LastNextPollMs);
                }
                catch (OperationCanceledException) when (token.IsCancellationRequested)
                {
                    return;
                }
                catch (TokenRevokedException)
                {
                    Revoke();
                    return;
                }
                catch (Exception error) when (error is RateLimitedException || error is HttpRequestException || error is TaskCanceledException)
                {
                    _backoff = NextBackoff(_backoff);
                    var floor = TimeSpan.FromSeconds(_settings().EffectivePollSeconds);
                    delay = _backoff > floor ? _backoff : floor;
                    _game.LogWarning($"[Crafter] API unreachable ({error.GetType().Name}); retrying in {(int)delay.TotalSeconds}s.");
                }
                catch (GameBusyException)
                {
                    // Acks collected before the game thread stalled are sent on the next cycle
                    delay = TimeSpan.FromSeconds(_settings().EffectivePollSeconds);
                    if (_settings().Debug) _game.LogInfo("[Crafter] Game thread busy; trying again next cycle.");
                }
                catch (Exception error)
                {
                    delay = TimeSpan.FromSeconds(_settings().EffectivePollSeconds);
                    _game.LogError($"[Crafter] Delivery cycle failed: {error.GetType().Name}: {error.Message}");
                }
                if (delay <= TimeSpan.Zero) continue;
                try
                {
                    await Task.Delay(delay, token).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    return;
                }
            }
        }

        /// <summary>
        /// One HTTP cycle: events, pending acks, long poll, run, ack. Public so tests can drive it step by step.
        /// </summary>
        public async Task CycleAsync(CancellationToken token)
        {
            var settings = _settings();
            var online = await _game.GetOnlinePlayersAsync().ConfigureAwait(false);
            _lastOnline = online;

            List<KeyValuePair<string, object>> playerEvents;
            lock (_httpPlayerEvents) playerEvents = _httpPlayerEvents.Take(48).ToList();
            if (!_helloSent || DateTime.UtcNow - _lastHeartbeat >= HeartbeatEvery || playerEvents.Count > 0)
            {
                var info = await _game.GetServerInfoAsync().ConfigureAwait(false);
                _lastInfo = info;
                var events = new List<KeyValuePair<string, object>>();
                var beat = !_helloSent || DateTime.UtcNow - _lastHeartbeat >= HeartbeatEvery;
                if (!_helloSent)
                {
                    events.Add(new KeyValuePair<string, object>("hello", new Dictionary<string, object?>
                    {
                        ["platform"] = _game.Platform,
                        ["version"] = _game.PluginVersion,
                        ["protocol"] = 2,
                        ["gameVersion"] = info.GameVersion,
                        ["capabilities"] = Array.Empty<string>(),
                    }));
                }
                if (beat)
                {
                    events.Add(new KeyValuePair<string, object>("heartbeat", new Dictionary<string, object>
                    {
                        ["online"] = online.Count,
                        ["maxPlayers"] = info.MaxPlayers,
                    }));
                }
                events.AddRange(playerEvents);
                await _api.SendEventsAsync(events, token).ConfigureAwait(false);
                lock (_httpPlayerEvents) _httpPlayerEvents.RemoveRange(0, Math.Min(playerEvents.Count, _httpPlayerEvents.Count));
                _helloSent = true;
                if (beat) _lastHeartbeat = DateTime.UtcNow;
            }

            // Acks from the previous cycle (or a closed WebSocket) that could not be sent go first
            await FlushAcksOverHttpAsync(token).ConfigureAwait(false);

            IReadOnlyCollection<string>? filter = null;
            if (settings.OnlineOnly)
                filter = online.Select(IdentityOf).Where(id => !string.IsNullOrEmpty(id)).Select(id => id!).ToList();
            var commands = await _api.PollAsync(filter, token, _options.LongPollWaitSeconds).ConfigureAwait(false);
            if (commands.Count == 0) return;
            if (settings.Debug) _game.LogInfo($"[Crafter] {commands.Count} command(s) received.");

            // The long poll may have waited: use the players online now
            if (_options.LongPollWaitSeconds > 0)
            {
                online = await _game.GetOnlinePlayersAsync().ConfigureAwait(false);
                _lastOnline = online;
            }
            foreach (var command in commands)
            {
                token.ThrowIfCancellationRequested();
                await HandleAsync(command, online, settings, hold: false).ConfigureAwait(false);
            }
            await FlushAcksOverHttpAsync(token).ConfigureAwait(false);
        }

        private void QueueHttpPlayerEvent(string name, OnlinePlayer player)
        {
            lock (_httpPlayerEvents)
            {
                if (_httpPlayerEvents.Count >= MaxHttpPlayerEvents) _httpPlayerEvents.RemoveAt(0);
                _httpPlayerEvents.Add(new KeyValuePair<string, object>(name, new Dictionary<string, object?>
                {
                    ["steamId"] = player.SteamId64,
                    ["username"] = player.Name,
                }));
            }
        }

        private async Task FlushAcksOverHttpAsync(CancellationToken token)
        {
            var batch = TakeOutbox(200, 200, "http");
            if (batch.Count == 0) return;
            try
            {
                await _api.SendAcksAsync(
                    batch.Where(e => !e.IsNack).Select(e => new Ack { CommandId = e.CommandId, Status = e.Status }).ToList(),
                    batch.Where(e => e.IsNack).Select(e => new Nack { CommandId = e.CommandId, Reason = e.Status }).ToList(),
                    token).ConfigureAwait(false);
            }
            catch
            {
                ReturnToOutbox(batch);
                throw;
            }
            ConfirmOutbox(batch);
        }

        #endregion

        #region Outbox

        private sealed class OutboxEntry
        {
            public string CommandId = "";
            public bool IsNack;

            /// <summary>Ack status (executed / queued) or nack reason.</summary>
            public string Status = "";

            /// <summary>Which send carries it right now (null = waiting).</summary>
            public string? SentIn;
        }

        private void Ack(string commandId) => AddToOutbox(commandId, false, "executed");

        private void Nack(string commandId, string reason) => AddToOutbox(commandId, true, reason);

        private void AddToOutbox(string commandId, bool isNack, string status)
        {
            lock (_ackLock) _outbox.Add(new OutboxEntry { CommandId = commandId, IsNack = isNack, Status = status });
            _session?.SignalAcks();
        }

        /// <summary>Marks up to <paramref name="maxAcks"/> + <paramref name="maxNacks"/> waiting entries as sent in <paramref name="carrier"/>.</summary>
        private List<OutboxEntry> TakeOutbox(int maxAcks, int maxNacks, string carrier)
        {
            var taken = new List<OutboxEntry>();
            lock (_ackLock)
            {
                int acks = 0, nacks = 0;
                foreach (var entry in _outbox)
                {
                    if (entry.SentIn != null) continue;
                    if (entry.IsNack ? nacks >= maxNacks : acks >= maxAcks) continue;
                    if (entry.IsNack) nacks++;
                    else acks++;
                    entry.SentIn = carrier;
                    taken.Add(entry);
                }
            }
            return taken;
        }

        private void ConfirmOutbox(IReadOnlyCollection<OutboxEntry> batch)
        {
            lock (_ackLock)
            {
                foreach (var entry in batch) _outbox.Remove(entry);
            }
        }

        private void ReturnToOutbox(IEnumerable<OutboxEntry> batch)
        {
            lock (_ackLock)
            {
                foreach (var entry in batch) entry.SentIn = null;
            }
        }

        /// <summary>Puts back everything a closed WebSocket session was carrying.</summary>
        private void ReturnCarrier(string carrierPrefix)
        {
            lock (_ackLock)
            {
                foreach (var entry in _outbox)
                {
                    if (entry.SentIn != null && entry.SentIn.StartsWith(carrierPrefix, StringComparison.Ordinal))
                        entry.SentIn = null;
                }
            }
        }

        /// <summary>Acks + nacks not confirmed yet (tests and status).</summary>
        public int OutboxCount
        {
            get { lock (_ackLock) return _outbox.Count; }
        }

        #endregion

        #region Command handling

        private sealed class WorkItem
        {
            public PendingCommand Command = new PendingCommand();

            /// <summary>Already in the in-flight set (held or busy retry).</summary>
            public bool Claimed;
        }

        /// <summary>The identity sent in players= / events: SteamID64 on Steam games, otherwise the in-game name.</summary>
        internal static string? IdentityOf(OnlinePlayer player) =>
            !string.IsNullOrEmpty(player.SteamId64) ? player.SteamId64 : player.Name;

        private static OnlinePlayer? FindOnline(string? id, IReadOnlyList<OnlinePlayer> online)
        {
            if (string.IsNullOrEmpty(id)) return null;
            return online.FirstOrDefault(p => p.SteamId64 == id)
                ?? online.FirstOrDefault(p => string.Equals(p.Name, id, StringComparison.OrdinalIgnoreCase));
        }

        private static OnlinePlayer? FindOnline(PendingCommand command, IReadOnlyList<OnlinePlayer> online) =>
            FindOnline(command.Identity?.Value ?? command.Player, online);

        /// <summary>
        /// Dedupe step of section 9.5: connector actions are nacked, journaled ids are acked again, ids already in
        /// flight are ignored. Returns true when the caller now owns the command (it is in the in-flight set).
        /// </summary>
        private bool Claim(PendingCommand command)
        {
            if (string.IsNullOrEmpty(command.CommandId)) return false;
            if (command.Connector != null)
            {
                Nack(command.CommandId, NackReasons.ConnectorUnsupported);
                return false;
            }
            if (_journal.Contains(command.CommandId))
            {
                // Ran before but the ack was lost: ack again, never run twice
                Ack(command.CommandId);
                return false;
            }
            lock (_workLock)
            {
                if (!_inFlight.Add(command.CommandId))
                {
                    if (_settings().Debug) _game.LogInfo($"[Crafter] {command.CommandId} is already being handled; duplicate ignored.");
                    return false;
                }
            }
            return true;
        }

        private void Release(string commandId)
        {
            lock (_workLock) _inFlight.Remove(commandId);
        }

        /// <summary>HTTP path: claim, run, release.</summary>
        private async Task HandleAsync(PendingCommand command, IReadOnlyList<OnlinePlayer> online, ConnectorSettings settings, bool hold)
        {
            if (!Claim(command)) return;
            var keep = false;
            try
            {
                keep = await RunClaimedAsync(command, online, settings, hold).ConfigureAwait(false);
            }
            finally
            {
                if (!keep) Release(command.CommandId);
            }
        }

        /// <summary>
        /// Runs a claimed command. Returns true when it stays in flight (held for an offline player). Throws
        /// <see cref="GameBusyException"/> when the game thread is not available.
        /// </summary>
        private async Task<bool> RunClaimedAsync(PendingCommand command, IReadOnlyList<OnlinePlayer> online, ConnectorSettings settings, bool hold)
        {
            if (command.Identity?.Type == "steam64" && !CommandTemplate.IsValidSteamId64(command.Identity.Value))
            {
                Nack(command.CommandId, NackReasons.PlayerIdentityInvalid);
                return false;
            }

            var player = FindOnline(command, online);
            var hasPlayer = !string.IsNullOrEmpty(command.Identity?.Value ?? command.Player);
            var needsOnline = hasPlayer && (command.RequireOnline == true || settings.OnlineOnly
                || CommandTemplate.Uses(command.Command, CommandTemplate.OnlineVariables));
            if (needsOnline && player == null)
            {
                // Not an error: no ack. HTTP: the backend hands it out again after the ack timeout. WebSocket: held
                // here and run when the player joins (redeliveries of it are ignored as in flight).
                if (settings.Debug) _game.LogInfo($"[Crafter] {command.CommandId} waits for the player to come online.");
                if (!hold) return false;
                lock (_workLock)
                {
                    if (_held.Count >= MaxHeld)
                    {
                        _inFlight.Remove(_held[0].CommandId);
                        _held.RemoveAt(0);
                    }
                    _held.Add(command);
                }
                return true;
            }

            var rendered = CommandTemplate.Render(command.Command, CommandTemplate.Values(command, player), out var failure);
            if (rendered == null)
            {
                Nack(command.CommandId, failure ?? NackReasons.UnsafeVariable);
                _game.LogWarning($"[Crafter] {command.CommandId} rejected ({failure}).");
                return false;
            }

            try
            {
                await _game.ExecuteAsync(rendered).ConfigureAwait(false);
            }
            catch (GameBusyException)
            {
                throw;
            }
            catch (Exception error)
            {
                Nack(command.CommandId, NackReasons.CommandFailed);
                _game.LogWarning($"[Crafter] {command.CommandId} failed: {error.GetType().Name}.");
                return false;
            }
            _journal.Add(command.CommandId);
            Ack(command.CommandId);
            _game.LogInfo($"[Crafter] Delivered {command.CommandId}.");
            if (settings.EffectiveCommandDelayMs > 0)
                await Task.Delay(settings.EffectiveCommandDelayMs).ConfigureAwait(false);
            return false;
        }

        /// <summary>Queues a pushed command for the worker (never runs game work on the socket thread).</summary>
        private void EnqueuePush(PendingCommand command)
        {
            _work.Enqueue(new WorkItem { Command = command });
            _workSignal.Release();
        }

        /// <summary>Moves held commands back to the worker; it checks again whether their player is online.</summary>
        private void ReleaseHeld()
        {
            List<PendingCommand> held;
            lock (_workLock)
            {
                if (_held.Count == 0) return;
                held = _held.ToList();
                _held.Clear();
            }
            foreach (var command in held) _work.Enqueue(new WorkItem { Command = command, Claimed = true });
            _workSignal.Release();
        }

        /// <summary>Commands held for offline players (tests and status).</summary>
        public int HeldCount
        {
            get { lock (_workLock) return _held.Count; }
        }

        /// <summary>Runs pushed commands one at a time, off the socket thread, marshalled by the adapter.</summary>
        private async Task WorkerAsync(CancellationToken token)
        {
            try
            {
                while (!token.IsCancellationRequested)
                {
                    await _workSignal.WaitAsync(token).ConfigureAwait(false);
                    while (_work.TryDequeue(out var item))
                    {
                        if (token.IsCancellationRequested) return;
                        await RunWorkItemAsync(item, token).ConfigureAwait(false);
                    }
                }
            }
            catch (OperationCanceledException)
            {
                // stopping
            }
        }

        private async Task RunWorkItemAsync(WorkItem item, CancellationToken token)
        {
            var command = item.Command;
            if (!item.Claimed && !Claim(command)) return;
            var keep = false;
            try
            {
                var online = await _game.GetOnlinePlayersAsync().ConfigureAwait(false);
                _lastOnline = online;
                keep = await RunClaimedAsync(command, online, _settings(), hold: true).ConfigureAwait(false);
            }
            catch (GameBusyException)
            {
                // Hibernating / map change: try again shortly; stays in flight so redeliveries are ignored
                keep = true;
                if (_settings().Debug) _game.LogInfo($"[Crafter] Game thread busy; {command.CommandId} is tried again shortly.");
                _ = RetryLaterAsync(command, token);
            }
            catch (Exception error)
            {
                _game.LogError($"[Crafter] {command.CommandId} could not be handled: {error.GetType().Name}: {error.Message}");
            }
            finally
            {
                if (!keep) Release(command.CommandId);
            }
        }

        private async Task RetryLaterAsync(PendingCommand command, CancellationToken token)
        {
            try
            {
                await Task.Delay(_options.BusyRetryDelay, token).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                Release(command.CommandId);
                return;
            }
            _work.Enqueue(new WorkItem { Command = command, Claimed = true });
            _workSignal.Release();
        }

        #endregion
    }
}
