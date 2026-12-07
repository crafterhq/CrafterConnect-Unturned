using System;
using System.Diagnostics;
using System.Linq;
using System.Net.WebSockets;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading.Tasks;
using Crafter.Connectors.Core.Tests.Fakes;
using Xunit;

namespace Crafter.Connectors.Core.Tests
{
    /// <summary>
    /// WebSocket protocol 3 and the HTTP fallback against an in-process fake backend (backend game-connectors.md
    /// sections 9 and 10): handshake, push + ack, resume, duplicates, heartbeat, close codes, fallback and return,
    /// online-only events, requests.
    /// </summary>
    public sealed class WebSocketTransportTests : IAsyncLifetime
    {
        private const string Alice = "76561198000000001";
        private const string Bob = "76561198000000002";
        private const string Carol = "76561198000000003";

        private readonly FakeCrafterApi _api = new FakeCrafterApi();
        private readonly FakeGame _game = new FakeGame();
        private readonly FakeWsBackend _backend;
        private readonly ConnectorSettings _settings = new ConnectorSettings
        {
            ApiUrl = FakeCrafterApi.BaseUrl,
            ServerToken = FakeCrafterApi.IssuedToken,
            CommandDelayMs = 0,
        };
        private TransportOptions _options = new TransportOptions();
        private DeliveryService? _service;

        public WebSocketTransportTests()
        {
            _backend = new FakeWsBackend(_api);
        }

        public async Task InitializeAsync()
        {
            await _backend.StartAsync();
            _options = new TransportOptions
            {
                WebSocketUrl = _backend.Url,
                ConnectTimeout = TimeSpan.FromSeconds(3),
                WelcomeTimeout = TimeSpan.FromSeconds(1),
                BackoffBase = TimeSpan.FromMilliseconds(20),
                BackoffMax = TimeSpan.FromMilliseconds(100),
                FallbackProbeInterval = TimeSpan.FromMilliseconds(500),
                ProtocolUnsupportedRetry = TimeSpan.FromMilliseconds(500),
                StoreUnavailableDelay = TimeSpan.FromMilliseconds(100),
                RateLimitedDelay = TimeSpan.FromMilliseconds(100),
                ReplacedDelay = TimeSpan.FromMilliseconds(100),
                TooManySessionsDelay = TimeSpan.FromMilliseconds(100),
                ConflictDelay = TimeSpan.FromMilliseconds(50),
                AckBatchDelay = TimeSpan.FromMilliseconds(50),
                AckResponseTimeout = TimeSpan.FromMilliseconds(600),
                BusyRetryDelay = TimeSpan.FromMilliseconds(100),
                RequestHandlerTimeout = TimeSpan.FromSeconds(3),
                Jitter = () => 1.0,
            };
        }

        public async Task DisposeAsync()
        {
            _service?.Dispose();
            await _backend.DisposeAsync();
            _api.Dispose();
            _game.Dispose();
        }

        private DeliveryService Start()
        {
            _service?.Dispose();
            _service = new DeliveryService(_game, () => _settings, _api, _options);
            _service.Start();
            return _service;
        }

        private static async Task WaitUntil(Func<bool> condition, int timeoutMs = 10000)
        {
            var clock = Stopwatch.StartNew();
            while (!condition())
            {
                if (clock.ElapsedMilliseconds > timeoutMs) throw new TimeoutException("condition not met in time");
                await Task.Delay(20);
            }
        }

        private async Task<FakeWsSession> Welcomed(int count = 1)
        {
            await WaitUntil(() => _backend.Sessions.Count(s => s.Welcomed) >= count && _service!.HasWelcomedSession);
            return _backend.Sessions.Where(s => s.Welcomed).ElementAt(count - 1);
        }

        private void AssertTokenNeverLogged()
        {
            Assert.DoesNotContain(_game.Logs, line => line.Contains(FakeCrafterApi.IssuedToken));
        }

        private static JsonObject Data(JsonObject message) => message["data"]!.AsObject();

        #region Handshake

        [Fact]
        public async Task Connects_with_the_bearer_header_and_says_hello_first()
        {
            _game.Join(Alice, "Alice");
            Start();
            var session = await Welcomed();

            var upgrade = Assert.Single(_backend.Upgrades);
            Assert.Equal("/website/plugin/wss", upgrade.Path);
            Assert.Equal("?protocol=3", upgrade.Query);
            Assert.Equal("Bearer " + FakeCrafterApi.IssuedToken, upgrade.Authorization);
            Assert.Null(upgrade.SecWebSocketProtocol);
            Assert.StartsWith("CrafterConnector/1.0.0", upgrade.UserAgent);

            var first = session.Received[0];
            Assert.Equal("hello", (string?)first["type"]);
            Assert.Equal(3, (int)first["v"]!);
            Assert.False(string.IsNullOrEmpty((string?)first["id"]));
            Assert.True((long)first["ts"]! > 0);
            var hello = Data(first);
            Assert.Equal(3, (int)hello["protocol"]!["min"]!);
            Assert.Equal(3, (int)hello["protocol"]!["max"]!);
            Assert.Equal("cs2", (string?)hello["game"]);
            Assert.Equal("counterstrikesharp", (string?)hello["platform"]);
            Assert.Equal("1.0.0", (string?)hello["pluginVersion"]);
            Assert.Equal("1.40.0.0", (string?)hello["gameVersion"]);
            Assert.Equal(32, (int)hello["maxPlayers"]!);
            Assert.True((bool)hello["onlineOnly"]!);
            Assert.Equal(new[] { "players", "player_online", "server_status" },
                hello["capabilities"]!.AsArray().Select(c => (string?)c).ToArray());
            Assert.Empty(hello["resume"]!["acks"]!.AsArray());
            Assert.Empty(hello["resume"]!["nacks"]!.AsArray());

            Assert.Equal(TransportMode.WebSocket, _service!.Mode);
            Assert.Equal("websocket (session ws_1)", _service.TransportStatus);
            Assert.Equal(0, _api.RequestCount); // nothing over HTTP
            Assert.Contains(_game.Logs, l => l.Contains("Connected over WebSocket (session ws_1)"));
            AssertTokenNeverLogged();
        }

        [Fact]
        public async Task Sends_a_players_snapshot_after_welcome()
        {
            _game.Join(Alice, "Alice");
            _game.Join(Bob, "Bob");
            Start();
            var session = await Welcomed();

            await WaitUntil(() => session.ReceivedOf("event", "players.snapshot").Count == 1);
            var snapshot = Data(session.ReceivedOf("event", "players.snapshot")[0]);
            var players = snapshot["players"]!.AsArray();
            Assert.Equal(new[] { Alice, Bob }, players.Select(p => (string?)p!["identity"]!["value"]).ToArray());
            Assert.All(players, p => Assert.Equal("steam64", (string?)p!["identity"]!["type"]));
            Assert.Equal("Alice", (string?)players[0]!["name"]);
            Assert.Equal(32, (int)snapshot["maxPlayers"]!);
            await WaitUntil(() => session.Online.Count == 2);
        }

        [Fact]
        public async Task Transport_http_never_opens_a_web_socket()
        {
            _settings.Transport = ConnectorSettings.TransportHttp;
            _api.Enqueue("cmd_1", "say hi");
            Start();

            await WaitUntil(() => _api.Get("cmd_1").State == FakeCommandState.Executed);
            Assert.Empty(_backend.Upgrades);
            Assert.Equal(TransportMode.Http, _service!.Mode);
            Assert.Equal("25", _api.RequestsTo("/plugin/v2/commands")[0].QueryValue("wait"));
        }

        #endregion

        #region Commands and acks

        [Fact]
        public async Task Pushed_commands_run_in_order_and_are_acked_in_one_batch()
        {
            _settings.OnlineOnly = false;
            _options.AckBatchDelay = TimeSpan.FromMilliseconds(400);
            _game.Join(Alice, "Alice");
            _api.Enqueue("cmd_1", "css_addvip {steamid64} 30", Alice);
            _api.Enqueue("cmd_2", "say thanks {username}", Alice);
            _api.Enqueue("cmd_3", "say purchase received");
            Start();
            var session = await Welcomed();

            await WaitUntil(() => new[] { "cmd_1", "cmd_2", "cmd_3" }.All(id => _api.Get(id).State == FakeCommandState.Executed));
            Assert.Equal(new[] { $"css_addvip {Alice} 30", "say thanks Alice", "say purchase received" }, _game.Executed);
            var ack = Assert.Single(session.ReceivedOf("ack"));
            Assert.Equal(new[] { "cmd_1", "cmd_2", "cmd_3" },
                Data(ack)["acks"]!.AsArray().Select(a => (string?)a!["commandId"]).ToArray());
            Assert.All(Data(ack)["acks"]!.AsArray(), a => Assert.Equal("executed", (string?)a!["status"]));
            Assert.Empty(Data(ack)["nacks"]!.AsArray());
            await WaitUntil(() => _service!.OutboxCount == 0);
        }

        [Fact]
        public async Task Commands_queued_while_connected_are_pushed_and_nacks_use_the_ack_message()
        {
            _settings.OnlineOnly = false;
            Start();
            var session = await Welcomed();

            _api.Enqueue("cmd_bad", "give {steamid64}", "PlayerOne", identityType: "game_account");
            _api.Enqueue("cmd_bridge", "noop", connector: new { type = "discord" });
            await session.PushPendingAsync();

            await WaitUntil(() => _api.NackLog.Count == 2);
            Assert.Contains(("cmd_bad", NackReasons.UnknownVariable), _api.NackLog);
            Assert.Contains(("cmd_bridge", NackReasons.ConnectorUnsupported), _api.NackLog);
            Assert.Empty(_game.Executed);
            Assert.Contains(session.ReceivedOf("ack"), m => Data(m)["nacks"]!.AsArray().Count > 0);
            await WaitUntil(() => _service!.OutboxCount == 0);
        }

        [Fact]
        public async Task An_ack_stays_in_the_outbox_until_the_response_and_goes_into_the_next_hello()
        {
            _backend.AnswerAcks = false;
            _api.Enqueue("cmd_1", "say purchase received");
            Start();
            var first = await Welcomed();

            await WaitUntil(() => first.ReceivedOf("ack").Count >= 1);
            await Task.Delay(200);
            Assert.Equal(1, _service!.OutboxCount);

            _backend.AnswerAcks = true;
            await first.CloseAsync(1001, "restarting");
            var second = await Welcomed(2);

            var resume = Data(second.Received[0])["resume"]!["acks"]!.AsArray();
            Assert.Contains(resume, a => (string?)a!["commandId"] == "cmd_1" && (string?)a["status"] == "executed");
            await WaitUntil(() => _service.OutboxCount == 0);
            Assert.Single(_game.Executed);
        }

        [Fact]
        public async Task An_ack_without_a_response_is_sent_again()
        {
            _backend.AnswerAcks = false;
            _api.Enqueue("cmd_1", "say purchase received");
            Start();
            var session = await Welcomed();

            await WaitUntil(() => session.ReceivedOf("ack").Count >= 2);
            _backend.AnswerAcks = true;
            await WaitUntil(() => _service!.OutboxCount == 0);
            Assert.Single(_game.Executed);
        }

        [Fact]
        public async Task A_replayed_command_after_a_restart_is_acked_again_but_never_run_twice()
        {
            _backend.ApplyAcks = false; // the ack is lost on the way
            _api.Enqueue("cmd_1", "say purchase received");
            Start();
            await Welcomed();
            await WaitUntil(() => _game.Executed.Count == 1);

            // The server restarts before the ack got through (in-memory outbox lost); the backend replays cmd_1
            _service!.Dispose();
            _service = null;
            _backend.ApplyAcks = true;
            Start();
            var second = await Welcomed(2);

            await WaitUntil(() => _api.Get("cmd_1").State == FakeCommandState.Executed);
            Assert.Single(_game.Executed);
            Assert.Equal(2, _api.Get("cmd_1").Attempts);
            await WaitUntil(() => second.ReceivedOf("ack").Count >= 1);
        }

        [Fact]
        public async Task A_command_pushed_twice_while_it_waits_is_held_once_and_acked_once()
        {
            _settings.OnlineOnly = false;
            _api.Enqueue("cmd_1", "kit {player_name}", Bob, requireOnline: true);
            Start();
            var session = await Welcomed();
            await WaitUntil(() => _service!.HeldCount == 1);

            // Redelivery of the same commandId (ack timeout) while it is held
            var payload = JsonSerializer.SerializeToNode(FakeCrafterApi.Payload(_api.Get("cmd_1")))!.AsObject();
            await session.SendAsync("command", payload);
            await Task.Delay(300);
            Assert.Equal(1, _service!.HeldCount);
            Assert.Empty(_game.Executed);
            Assert.Empty(_api.AckLog);

            var bob = _game.Join(Bob, "Bob");
            _service.NotifyPlayerJoined(bob);

            await WaitUntil(() => _api.Get("cmd_1").State == FakeCommandState.Executed);
            Assert.Equal(new[] { "kit Bob" }, _game.Executed);
            Assert.Equal(("cmd_1", "executed"), Assert.Single(_api.AckLog));
            Assert.Equal(0, _service.HeldCount);
        }

        [Fact]
        public async Task A_busy_game_thread_retries_the_pushed_command_without_acking()
        {
            _game.OnExecute = _ => throw new GameBusyException();
            _api.Enqueue("cmd_1", "say purchase received");
            Start();
            await Welcomed();

            await Task.Delay(400);
            Assert.Empty(_game.Executed);
            Assert.Empty(_api.AckLog);
            Assert.Empty(_api.NackLog);

            _game.OnExecute = null;
            await WaitUntil(() => _api.Get("cmd_1").State == FakeCommandState.Executed);
            Assert.Single(_game.Executed);
        }

        #endregion

        #region Heartbeat

        [Fact]
        public async Task Pings_every_interval_with_player_counts_and_answers_backend_pings()
        {
            _game.Join(Alice, "Alice");
            Start();
            var session = await Welcomed();

            await WaitUntil(() => session.ReceivedOf("ping").Count >= 2);
            var ping = Data(session.ReceivedOf("ping")[0]);
            Assert.Equal(1, (int)ping["online"]!);
            Assert.Equal(32, (int)ping["maxPlayers"]!);
            var ids = session.ReceivedOf("ping").Select(p => (string?)p["id"]).ToList();
            Assert.Equal(ids.Count, ids.Distinct().Count());

            await session.SendRawAsync(FakeWsSession.Message("ping", "s_ping_1").ToJsonString());
            await WaitUntil(() => session.ReceivedOf("pong").Any(p => (string?)p["re"] == "s_ping_1"));
        }

        [Fact]
        public async Task A_silent_backend_is_treated_as_dead_and_the_connector_reconnects()
        {
            _backend.AnswerPings = false;
            _backend.HeartbeatTimeoutMs = 600;
            Start();
            await Welcomed();

            await WaitUntil(() => _backend.Sessions.Count(s => s.Welcomed) >= 2);
            Assert.Contains(_game.Logs, l => l.StartsWith("WARN") && l.Contains("No message from the backend"));
            Assert.Equal(TransportMode.WebSocket, _service!.Mode);
        }

        #endregion

        #region Close codes

        [Fact]
        public async Task Close_4001_stops_every_transport_after_one_error_line()
        {
            Start();
            var session = await Welcomed();

            await session.CloseAsync(CloseCodes.TokenInvalid, "server_token_invalid");
            await WaitUntil(() => !_service!.IsRunning);
            var upgrades = _backend.Upgrades.Count;
            await Task.Delay(400);

            Assert.True(_service!.Revoked);
            Assert.Equal(upgrades, _backend.Upgrades.Count);
            Assert.Equal(0, _api.RequestCount);
            Assert.Single(_game.Logs, l => l.StartsWith("ERROR") && l.Contains("revoked"));
            Assert.Equal("stopped (token revoked)", _service.TransportStatus);
        }

        [Fact]
        public async Task An_invalid_token_at_the_upgrade_stops_without_http()
        {
            _api.ValidToken = "cct_new_token_after_reconnect";
            Start();

            await WaitUntil(() => !_service!.IsRunning);
            await Task.Delay(300);
            Assert.Single(_backend.Upgrades);
            Assert.Equal(0, _api.RequestCount);
            Assert.Single(_game.Logs, l => l.StartsWith("ERROR") && l.Contains("revoked"));
            AssertTokenNeverLogged();
        }

        [Fact]
        public async Task Close_4004_switches_to_http_long_poll_and_comes_back_after_the_retry_delay()
        {
            _backend.CloseOnHello(CloseCodes.ProtocolUnsupported);
            _api.Enqueue("cmd_1", "say purchase received");
            Start();

            await WaitUntil(() => _api.Get("cmd_1").State == FakeCommandState.Executed);
            Assert.Contains(_game.Logs, l => l.StartsWith("WARN") && l.Contains("protocol 3"));
            Assert.Contains("hello", _api.EventNames());
            Assert.Equal("25", _api.RequestsTo("/plugin/v2/commands")[0].QueryValue("wait"));

            await Welcomed();
            Assert.Equal(TransportMode.WebSocket, _service!.Mode);
        }

        [Fact]
        public async Task Close_4009_logs_the_two_processes_warning_and_reconnects()
        {
            Start();
            var session = await Welcomed();

            await session.CloseAsync(CloseCodes.Replaced, "replaced");
            await Welcomed(2);

            Assert.Contains(_game.Logs, l => l.StartsWith("WARN") && l.Contains("same server token"));
        }

        [Theory]
        [InlineData(CloseCodes.StoreUnavailable)]
        [InlineData(CloseCodes.TooManySessions)]
        [InlineData(CloseCodes.HelloTimeout)]
        public async Task Application_close_codes_before_welcome_keep_the_web_socket_mode(int code)
        {
            for (var i = 0; i < 4; i++) _backend.CloseOnHello(code);
            Start();

            await Welcomed();
            Assert.Equal(5, _backend.Upgrades.Count);
            Assert.Equal(0, _api.RequestCount); // no HTTP fallback for these
        }

        [Theory]
        [InlineData(1000)]
        [InlineData(1001)]
        [InlineData(1011)]
        [InlineData(CloseCodes.HeartbeatTimeout)]
        [InlineData(CloseCodes.Conflict)]
        public async Task Other_close_codes_reconnect_with_backoff(int code)
        {
            Start();
            var session = await Welcomed();

            await session.CloseAsync(code, "test");
            await Welcomed(2);
            Assert.Equal(TransportMode.WebSocket, _service!.Mode);
        }

        [Fact]
        public async Task Stop_closes_the_socket_normally()
        {
            Start();
            var session = await Welcomed();

            _service!.Stop();

            await Task.WhenAny(session.Closed, Task.Delay(5000));
            Assert.Equal(WebSocketCloseStatus.NormalClosure, session.ClientCloseStatus);
            Assert.False(_service.IsRunning);
        }

        #endregion

        #region HTTP fallback

        [Fact]
        public async Task Three_failed_handshakes_switch_to_http_and_a_probe_switches_back()
        {
            _backend.RejectHandshakes(3);
            _api.Enqueue("cmd_1", "say purchase received");
            Start();

            await WaitUntil(() => _api.Get("cmd_1").State == FakeCommandState.Executed);
            Assert.Equal(3, _backend.Upgrades.Count);
            Assert.Contains(_game.Logs, l => l.StartsWith("WARN") && l.Contains("HTTP long-poll"));
            Assert.Contains(("cmd_1", "executed"), _api.AckLog);

            // The probe after the interval reaches welcome: the HTTP loop finishes its poll and stops
            await Welcomed();
            Assert.Contains(_game.Logs, l => l.Contains("WebSocket is back"));
            await Task.Delay(300);
            var polls = _api.RequestsTo("/plugin/v2/commands").Count;
            await Task.Delay(500);
            Assert.Equal(polls, _api.RequestsTo("/plugin/v2/commands").Count);
            Assert.Equal(TransportMode.WebSocket, _service!.Mode);

            // New commands now come over the socket
            var session = _backend.Current!;
            _api.Enqueue("cmd_2", "say second");
            await session.PushPendingAsync();
            await WaitUntil(() => _api.Get("cmd_2").State == FakeCommandState.Executed);
            Assert.Single(_game.Executed, c => c == "say purchase received");
        }

        [Fact]
        public async Task A_failed_probe_keeps_http_and_tries_again_later()
        {
            _backend.RejectHandshakes(4);
            Start();

            await WaitUntil(() => _service!.Mode == TransportMode.Http);
            await WaitUntil(() => _backend.Upgrades.Count >= 4); // the first probe fails
            Assert.Equal(TransportMode.Http, _service!.Mode);
            Assert.StartsWith("http long-poll", _service.TransportStatus);

            await Welcomed(); // the next probe succeeds
            Assert.Equal(5, _backend.Upgrades.Count);
        }

        [Fact]
        public async Task Acks_left_by_a_closed_socket_are_sent_over_http_in_fallback_mode()
        {
            _backend.AnswerAcks = false;
            _api.Enqueue("cmd_1", "say purchase received");
            Start();
            var session = await Welcomed();
            await WaitUntil(() => session.ReceivedOf("ack").Count >= 1);
            _backend.ApplyAcks = false;

            // The WebSocket goes away for good: the next 3 handshakes fail and HTTP takes over
            _backend.RejectHandshakes(1000);
            await session.CloseAsync(1001);

            await WaitUntil(() => _api.RequestsTo("/plugin/v2/acks").Count >= 1);
            await WaitUntil(() => _service!.OutboxCount == 0);
            Assert.Single(_game.Executed);
        }

        #endregion

        #region Online-only and player events

        [Fact]
        public async Task Online_only_push_follows_join_and_quit_events()
        {
            _game.Join(Alice, "Alice");
            _api.Enqueue("cmd_bob", "css_addvip {steamid64} 30", Bob);
            Start();
            var session = await Welcomed();
            await WaitUntil(() => session.ReceivedOf("event", "players.snapshot").Count == 1);
            await Task.Delay(200);
            Assert.Empty(_game.Executed);

            var bob = _game.Join(Bob, "Bob");
            _service!.NotifyPlayerJoined(bob);
            await WaitUntil(() => _api.Get("cmd_bob").State == FakeCommandState.Executed);
            var join = Data(Assert.Single(session.ReceivedOf("event", "player.join")));
            Assert.Equal(Bob, (string?)join["identity"]!["value"]);
            Assert.Equal("steam64", (string?)join["identity"]!["type"]);
            Assert.Equal("Bob", (string?)join["name"]);

            _game.Leave(Bob);
            _service.NotifyPlayerLeft(bob);
            await WaitUntil(() => session.ReceivedOf("event", "player.quit").Count == 1);
            await WaitUntil(() => !session.Online.Contains(Bob));
        }

        [Fact]
        public async Task A_missed_join_is_corrected_by_a_snapshot_with_the_next_ping()
        {
            _game.Join(Alice, "Alice");
            Start();
            var session = await Welcomed();
            await WaitUntil(() => session.ReceivedOf("event", "players.snapshot").Count == 1);

            _game.Join(Carol, "Carol"); // no hook call (map change)

            await WaitUntil(() => session.ReceivedOf("event", "players.snapshot").Count >= 2);
            await WaitUntil(() => session.Online.Contains(Carol));
        }

        [Fact]
        public async Task Offline_mode_says_so_in_hello()
        {
            _settings.OnlineOnly = false;
            Start();
            var session = await Welcomed();

            Assert.False((bool)Data(session.Received[0])["onlineOnly"]!);
            Assert.False(session.OnlineOnly);
        }

        #endregion

        #region Requests

        [Fact]
        public async Task Answers_player_and_status_requests()
        {
            _game.Join(Alice, "Alice");
            Start();
            var session = await Welcomed();

            var online = await session.RequestAsync("player.online", new JsonObject
            {
                ["identity"] = new JsonObject { ["type"] = "steam64", ["value"] = Alice },
            });
            Assert.True((bool)online["ok"]!);
            Assert.True((bool)online["result"]!["online"]!);
            Assert.Equal("Alice", (string?)online["result"]!["name"]);

            var offline = await session.RequestAsync("player.online", new JsonObject
            {
                ["identity"] = new JsonObject { ["type"] = "steam64", ["value"] = Bob },
            });
            Assert.False((bool)offline["result"]!["online"]!);

            var list = await session.RequestAsync("players.list");
            Assert.Equal(Alice, (string?)list["result"]!["players"]![0]!["identity"]!["value"]);
            Assert.Equal(32, (int)list["result"]!["maxPlayers"]!);

            var status = await session.RequestAsync("server.status");
            Assert.Equal(1, (int)status["result"]!["online"]!);
            Assert.Equal(32, (int)status["result"]!["maxPlayers"]!);
            Assert.Equal("1.40.0.0", (string?)status["result"]!["gameVersion"]);

            var responses = session.ReceivedOf("response");
            Assert.All(responses, r => Assert.StartsWith("s", (string?)r["re"]));
        }

        [Fact]
        public async Task Unknown_methods_and_bad_params_get_error_codes()
        {
            Start();
            var session = await Welcomed();

            var unknown = await session.RequestAsync("store.chest");
            Assert.False((bool)unknown["ok"]!);
            Assert.Equal("unknown_method", (string?)unknown["error"]!["code"]);

            var console = await session.RequestAsync("console.exec", new JsonObject { ["command"] = "status" });
            Assert.Equal("unknown_method", (string?)console["error"]!["code"]); // not declared

            var invalid = await session.RequestAsync("player.online");
            Assert.Equal("invalid_params", (string?)invalid["error"]!["code"]);
        }

        [Fact]
        public async Task A_capability_the_backend_did_not_accept_is_reported_missing()
        {
            _backend.AcceptedCapabilities = new[] { "players", "player_online" };
            Start();
            var session = await Welcomed();

            var status = await session.RequestAsync("server.status");
            Assert.Equal("capability_missing", (string?)status["error"]!["code"]);
        }

        [Fact]
        public async Task A_busy_game_thread_answers_busy()
        {
            Start();
            var session = await Welcomed();
            _game.Busy = true;

            var status = await session.RequestAsync("players.list");
            Assert.Equal("busy", (string?)status["error"]!["code"]);
            _game.Busy = false;
        }

        [Fact]
        public async Task Console_is_opt_in_and_follows_the_input_rules()
        {
            _game.ConsoleEnabled = true;
            Start();
            var session = await Welcomed();
            Assert.Contains("console", Data(session.Received[0])["capabilities"]!.AsArray().Select(c => (string?)c));

            var ran = await session.RequestAsync("console.exec", new JsonObject { ["command"] = "status" });
            Assert.True((bool)ran["ok"]!);
            Assert.Equal("ran status", (string?)ran["result"]!["output"]![0]);
            Assert.False((bool)ran["result"]!["truncated"]!);

            var twoLines = await session.RequestAsync("console.exec", new JsonObject { ["command"] = "status\nquit" });
            Assert.Equal("invalid_params", (string?)twoLines["error"]!["code"]);
            Assert.Equal(new[] { "status" }, _game.ConsoleCommands);

            _game.ConsoleLines = _ => Enumerable.Range(0, 300).Select(i => "line " + i).ToList();
            var big = await session.RequestAsync("console.exec", new JsonObject { ["command"] = "find ." });
            Assert.Equal(200, big["result"]!["output"]!.AsArray().Count);
            Assert.True((bool)big["result"]!["truncated"]!);
        }

        [Fact]
        public async Task Unknown_types_events_and_garbage_are_ignored_and_the_socket_stays_open()
        {
            Start();
            var session = await Welcomed();

            await session.SendRawAsync("not json");
            await session.SendRawAsync("{\"v\":3,\"type\":\"mystery\",\"id\":\"s_x\",\"ts\":1}");
            await session.SendRawAsync("{\"v\":3,\"type\":\"event\",\"id\":\"s_y\",\"ts\":1,\"name\":\"connectors.config\",\"data\":{}}");
            await session.SendRawAsync("{\"v\":3,\"type\":\"error\",\"id\":\"s_z\",\"ts\":1,\"data\":{\"code\":\"rate_limited\"}}");

            var list = await session.RequestAsync("players.list");
            Assert.True((bool)list["ok"]!);
            Assert.Single(_backend.Upgrades);
        }

        #endregion
    }
}
