using System;
using System.Diagnostics;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using Crafter.Connectors.Core.Tests.Fakes;
using Xunit;

namespace Crafter.Connectors.Core.Tests
{
    /// <summary>The shared delivery loop against the fake protocol API (backend game-connectors.md sections 4-5).</summary>
    public sealed class DeliveryServiceTests : IDisposable
    {
        private const string Alice = "76561198000000001";
        private const string Bob = "76561198000000002";

        private readonly FakeCrafterApi _api = new FakeCrafterApi();
        private readonly FakeGame _game = new FakeGame();
        private readonly ConnectorSettings _settings = new ConnectorSettings
        {
            ApiUrl = FakeCrafterApi.BaseUrl,
            ServerToken = FakeCrafterApi.IssuedToken,
            CommandDelayMs = 0,
        };
        private DeliveryService _service;

        public DeliveryServiceTests()
        {
            _service = NewService();
        }

        public void Dispose()
        {
            _service.Dispose();
            _api.Dispose();
            _game.Dispose();
        }

        private DeliveryService NewService() => new DeliveryService(_game, () => _settings, _api);

        private Task Cycle() => _service.CycleAsync(CancellationToken.None);

        private static async Task WaitUntil(Func<bool> condition, int timeoutMs = 10000)
        {
            var clock = Stopwatch.StartNew();
            while (!condition())
            {
                if (clock.ElapsedMilliseconds > timeoutMs) throw new TimeoutException("condition not met in time");
                await Task.Delay(20);
            }
        }

        private void AssertTokenNeverLogged()
        {
            Assert.DoesNotContain(_game.Logs, line => line.Contains(FakeCrafterApi.IssuedToken));
        }

        [Fact]
        public async Task First_cycle_says_hello_with_a_heartbeat_and_later_cycles_do_not_repeat_it()
        {
            _game.Join(Alice, "Alice");
            await Cycle();
            await Cycle();

            Assert.Equal(new[] { "hello", "heartbeat" }, _api.EventNames());
            var hello = _api.Events[0].Data!;
            Assert.Equal("counterstrikesharp", (string?)hello["platform"]);
            Assert.Equal("1.0.0", (string?)hello["version"]);
            Assert.Equal(2, (int?)hello["protocol"]);
            Assert.Equal("1.40.0.0", (string?)hello["gameVersion"]);
            Assert.Empty(hello["capabilities"]!.AsArray());
            var heartbeat = _api.Events[1].Data!;
            Assert.Equal(1, (int?)heartbeat["online"]);
            Assert.Equal(32, (int?)heartbeat["maxPlayers"]);
            Assert.Equal(2, _api.RequestsTo("/plugin/v2/commands").Count);
        }

        [Fact]
        public async Task Delivers_to_an_online_player_and_acks_it()
        {
            _settings.Debug = true;
            _game.Join(Alice, "Alice");
            _api.Enqueue("cmd_1", "css_addvip {steamid64} 30", Alice);

            await Cycle();

            Assert.Equal(new[] { $"css_addvip {Alice} 30" }, _game.Executed);
            Assert.Equal(FakeCommandState.Executed, _api.Get("cmd_1").State);
            Assert.Equal(("cmd_1", "executed"), Assert.Single(_api.AckLog));
            Assert.Empty(_api.NackLog);
            Assert.Equal(Alice, _api.RequestsTo("/plugin/v2/commands")[0].QueryValue("players"));
            Assert.Contains(_game.Logs, l => l.Contains("1 command(s) received"));
            Assert.Contains(_game.Logs, l => l.Contains("Delivered cmd_1"));
            AssertTokenNeverLogged();
        }

        [Fact]
        public async Task Runs_commands_in_creation_order()
        {
            _game.Join(Alice, "Alice");
            _api.Enqueue("cmd_1", "first {steamid64}", Alice);
            _api.Enqueue("cmd_2", "second");
            _api.Enqueue("cmd_3", "third {username}", Alice);

            await Cycle();

            Assert.Equal(new[] { $"first {Alice}", "second", "third Alice" }, _game.Executed);
            Assert.Equal(new[] { "cmd_1", "cmd_2", "cmd_3" }, _api.AckLog.Select(a => a.CommandId));
        }

        [Fact]
        public async Task Online_only_mode_queues_purchases_until_the_player_joins()
        {
            _api.Enqueue("cmd_vip", "css_addvip {steamid64} 30", Alice);
            _api.Enqueue("cmd_say", "say thanks for the support");

            await Cycle();

            // Nobody online: players= present but empty, only the player-less command comes back
            Assert.Equal("", _api.RequestsTo("/plugin/v2/commands")[0].QueryValue("players"));
            Assert.Equal(new[] { "say thanks for the support" }, _game.Executed);
            Assert.Equal(FakeCommandState.Pending, _api.Get("cmd_vip").State);
            Assert.Equal(0, _api.Get("cmd_vip").Attempts);

            _game.Join(Bob, "Bob");
            await Cycle();
            Assert.Single(_game.Executed);

            _game.Join(Alice, "Alice");
            await Cycle();
            Assert.Equal($"css_addvip {Alice} 30", _game.Executed.Last());
            Assert.Equal(FakeCommandState.Executed, _api.Get("cmd_vip").State);
            Assert.Equal($"{Bob},{Alice}", _api.RequestsTo("/plugin/v2/commands")[2].QueryValue("players"));
        }

        [Fact]
        public async Task Offline_delivery_runs_commands_for_absent_players_when_online_only_is_off()
        {
            _settings.OnlineOnly = false;
            _api.Enqueue("cmd_1", "oxide.usergroup add {steamid64} vip # {username}", Alice);

            await Cycle();

            Assert.Null(_api.RequestsTo("/plugin/v2/commands")[0].QueryValue("players"));
            Assert.Equal(new[] { $"oxide.usergroup add {Alice} vip # {Alice}" }, _game.Executed);
            Assert.Equal(FakeCommandState.Executed, _api.Get("cmd_1").State);
        }

        [Fact]
        public async Task Require_online_is_held_without_an_ack_and_redelivered_with_the_same_id()
        {
            _settings.OnlineOnly = false;
            _api.Enqueue("cmd_1", "kit give {steamid64} starter", Alice, requireOnline: true);

            await Cycle();

            Assert.Empty(_game.Executed);
            Assert.Equal(FakeCommandState.Claimed, _api.Get("cmd_1").State);
            Assert.Empty(_api.AckLog);
            Assert.Empty(_api.NackLog);

            _game.Join(Alice, "Alice");
            _api.ExpireClaims(); // ack timeout
            await Cycle();

            Assert.Equal(new[] { $"kit give {Alice} starter" }, _game.Executed);
            Assert.Equal(2, _api.Get("cmd_1").Attempts);
            Assert.Equal(FakeCommandState.Executed, _api.Get("cmd_1").State);
        }

        [Fact]
        public async Task A_player_name_variable_waits_for_the_player_even_in_offline_mode()
        {
            _settings.OnlineOnly = false;
            _api.Enqueue("cmd_1", "say welcome {player_name}", Alice);

            await Cycle();
            Assert.Empty(_game.Executed);
            Assert.Empty(_api.AckLog);

            _game.Join(Alice, "Alice");
            _api.ExpireClaims();
            await Cycle();
            Assert.Equal(new[] { "say welcome Alice" }, _game.Executed);
        }

        [Fact]
        public async Task A_lost_ack_is_kept_and_sent_before_the_next_poll()
        {
            _game.Join(Alice, "Alice");
            _api.Enqueue("cmd_1", "css_addvip {steamid64} 30", Alice);
            _api.Inject("/plugin/v2/acks", HttpStatusCode.ServiceUnavailable);

            await Assert.ThrowsAsync<HttpRequestException>(Cycle);
            Assert.Single(_game.Executed);
            Assert.Equal(FakeCommandState.Claimed, _api.Get("cmd_1").State);

            var before = _api.RequestCount;
            await Cycle();

            var paths = _api.Paths().Skip(before).ToList();
            Assert.Equal(new[] { "/plugin/v2/acks", "/plugin/v2/commands" }, paths);
            Assert.Equal(FakeCommandState.Executed, _api.Get("cmd_1").State);
            Assert.Single(_game.Executed);
        }

        [Fact]
        public async Task A_redelivered_command_that_already_ran_is_acked_again_but_never_run_twice()
        {
            _game.Join(Alice, "Alice");
            _api.Enqueue("cmd_1", "css_addvip {steamid64} 30", Alice);
            _api.InjectNetworkError("/plugin/v2/acks");

            await Assert.ThrowsAsync<HttpRequestException>(Cycle);
            Assert.Single(_game.Executed);

            // The server restarts before the ack got through (in-memory acks are lost) and the backend redelivers
            _service.Dispose();
            _service = NewService();
            _api.ExpireClaims();
            await Cycle();

            Assert.Single(_game.Executed);
            Assert.Equal(2, _api.Get("cmd_1").Attempts);
            Assert.Equal(FakeCommandState.Executed, _api.Get("cmd_1").State);
            Assert.Equal(("cmd_1", "executed"), Assert.Single(_api.AckLog));
        }

        [Fact]
        public async Task Repeated_acks_are_harmless()
        {
            _game.Join(Alice, "Alice");
            _api.Enqueue("cmd_1", "css_addvip {steamid64} 30", Alice);
            await Cycle();
            _api.Get("cmd_1").State = FakeCommandState.Pending; // the backend hands it out once more
            await Cycle();

            Assert.Single(_game.Executed);
            Assert.Equal(2, _api.AckLog.Count);
            Assert.Equal(FakeCommandState.Executed, _api.Get("cmd_1").State);
        }

        [Fact]
        public async Task An_invalid_steam_id_is_nacked_without_running()
        {
            _settings.OnlineOnly = false;
            _api.Enqueue("cmd_1", "css_addvip {steamid64} 30", "12345");

            await Cycle();

            Assert.Empty(_game.Executed);
            Assert.Equal(("cmd_1", NackReasons.PlayerIdentityInvalid), Assert.Single(_api.NackLog));
            Assert.Equal(FakeCommandState.Failed, _api.Get("cmd_1").State);
        }

        [Fact]
        public async Task An_unsafe_name_is_nacked_and_the_command_is_not_logged()
        {
            _game.Join(Alice, "Alice\";quit");
            _api.Enqueue("cmd_1", "say hello {player_name}", Alice);

            await Cycle();

            Assert.Empty(_game.Executed);
            Assert.Equal(("cmd_1", NackReasons.UnsafeVariable), Assert.Single(_api.NackLog));
            Assert.Contains(_game.Logs, l => l.Contains("cmd_1 rejected (unsafe_variable)"));
            Assert.DoesNotContain(_game.Logs, l => l.Contains("say hello") || l.Contains("quit"));
        }

        [Fact]
        public async Task A_variable_this_game_cannot_fill_is_nacked()
        {
            _game.Join(Alice, "Alice"); // no slot id
            _api.Enqueue("cmd_1", "css_slap #{userid}", Alice);

            await Cycle();

            Assert.Empty(_game.Executed);
            Assert.Equal(("cmd_1", NackReasons.UnknownVariable), Assert.Single(_api.NackLog));
        }

        [Fact]
        public async Task The_cs2_slot_variable_is_filled_for_online_players()
        {
            _game.Join(Alice, "Alice", userId: "3");
            _api.Enqueue("cmd_1", "css_slap #{userid}", Alice);

            await Cycle();

            Assert.Equal(new[] { "css_slap #3" }, _game.Executed);
        }

        [Fact]
        public async Task Bridge_connector_actions_are_nacked_as_unsupported()
        {
            _api.Enqueue("cmd_1", "", connector: new { type = "discord_role", roleId = "1" });

            await Cycle();

            Assert.Empty(_game.Executed);
            Assert.Equal(("cmd_1", NackReasons.ConnectorUnsupported), Assert.Single(_api.NackLog));
        }

        [Fact]
        public async Task A_command_the_console_rejects_is_nacked_as_command_failed()
        {
            _game.Join(Alice, "Alice");
            _game.OnExecute = _ => throw new InvalidOperationException("Unknown command");
            _api.Enqueue("cmd_1", "css_addvip {steamid64} 30", Alice);
            _api.Enqueue("cmd_2", "say next");

            await Cycle();

            Assert.Equal(new[] { ("cmd_1", NackReasons.CommandFailed), ("cmd_2", NackReasons.CommandFailed) }, _api.NackLog);
            Assert.Contains(_game.Logs, l => l.Contains("cmd_1 failed: InvalidOperationException"));
        }

        [Fact]
        public async Task A_busy_game_thread_is_not_a_failure_and_the_command_runs_later()
        {
            _game.Join(Alice, "Alice");
            _api.Enqueue("cmd_1", "css_addvip {steamid64} 30", Alice);
            _game.OnExecute = _ => throw new GameBusyException();

            await Assert.ThrowsAsync<GameBusyException>(Cycle);
            Assert.Empty(_game.Executed);
            Assert.Empty(_api.AckLog);
            Assert.Empty(_api.NackLog);

            _game.OnExecute = null;
            _api.ExpireClaims();
            await Cycle();

            Assert.Equal(new[] { $"css_addvip {Alice} 30" }, _game.Executed);
            Assert.Equal(("cmd_1", "executed"), Assert.Single(_api.AckLog));
        }

        [Fact]
        public async Task Commands_without_an_id_are_ignored()
        {
            _api.Enqueue("", "say no id");

            await Cycle();

            Assert.Empty(_game.Executed);
            Assert.Empty(_api.AckLog);
            Assert.Empty(_api.NackLog);
        }

        [Fact]
        public async Task A_revoked_token_stops_the_loop_after_one_error_line()
        {
            _settings.Transport = ConnectorSettings.TransportHttp;
            _api.ValidToken = "cct_new_token_after_reconnect";
            _service.Start();

            await WaitUntil(() => !_service.IsRunning);
            var requests = _api.RequestCount;
            await Task.Delay(300);

            Assert.Equal(requests, _api.RequestCount);
            Assert.Single(_game.Logs, l => l.StartsWith("ERROR") && l.Contains("revoked"));
            AssertTokenNeverLogged();
        }

        [Fact]
        public async Task An_unreachable_api_is_retried_with_backoff()
        {
            _settings.Transport = ConnectorSettings.TransportHttp;
            _settings.PollIntervalSeconds = 5;
            _api.Inject("/plugin/v2/events", HttpStatusCode.BadGateway);
            _service.Start();

            await WaitUntil(() => _game.Logs.Any(l => l.Contains("API unreachable")));

            Assert.True(_service.IsRunning);
            Assert.Contains(_game.Logs, l => l.Contains("API unreachable (HttpRequestException); retrying in 5s."));
            AssertTokenNeverLogged();
        }

        [Fact]
        public async Task Rate_limiting_is_retried_with_backoff()
        {
            _settings.Transport = ConnectorSettings.TransportHttp;
            _settings.PollIntervalSeconds = 5;
            _api.Inject("/plugin/v2/commands", HttpStatusCode.TooManyRequests);
            _service.Start();

            await WaitUntil(() => _game.Logs.Any(l => l.Contains("API unreachable")));

            Assert.Contains(_game.Logs, l => l.Contains("API unreachable (RateLimitedException); retrying in 5s."));
        }

        [Fact]
        public async Task Start_without_a_token_asks_for_a_link_and_does_not_call_the_api()
        {
            _settings.ServerToken = "";
            _service.Start();
            await Task.Delay(100);

            Assert.False(_service.IsRunning);
            Assert.Equal(0, _api.RequestCount);
            Assert.Contains(_game.Logs, l => l.StartsWith("WARN") && l.Contains("Not linked yet"));
        }

        [Fact]
        public async Task Connect_saves_the_token_and_starts_delivering()
        {
            _api.ValidToken = null;
            var settings = new ConnectorSettings
            {
                ApiUrl = FakeCrafterApi.BaseUrl, CommandDelayMs = 0, Transport = ConnectorSettings.TransportHttp,
            };
            _service.Dispose();
            _service = new DeliveryService(_game, () =>
            {
                settings.ServerToken = _game.SavedToken ?? "";
                return settings;
            }, _api);
            _api.Enqueue("cmd_1", "say purchase received");

            var result = await _service.ConnectAsync("  K7QM-4XPD ");

            Assert.Equal("srv_1", result.ServerId);
            Assert.Equal(FakeCrafterApi.IssuedToken, _game.SavedToken);
            Assert.Equal("srv_1", _game.SavedServerId);
            Assert.Equal("K7QM-4XPD", (string?)_api.RequestsTo("/plugin/v2/connect")[0].Json!["code"]);
            await WaitUntil(() => _api.Get("cmd_1").State == FakeCommandState.Executed);
            Assert.Equal(new[] { "hello", "heartbeat" }, _api.EventNames());
            Assert.Contains(_game.Logs, l => l.Contains("Linked to store \"Example Store\" (token cct_FAKE…)"));
            AssertTokenNeverLogged();
        }

        [Fact]
        public async Task A_failed_connect_keeps_the_server_unlinked()
        {
            _settings.ServerToken = "";
            var error = await Assert.ThrowsAsync<ConnectFailedException>(() => _service.ConnectAsync("WRNG-CODE"));

            Assert.Equal("link_code_invalid", error.ErrorType);
            Assert.Null(_game.SavedToken);
            Assert.False(_service.IsRunning);
        }

        [Fact]
        public async Task Nacks_are_final_and_never_retried_as_executions()
        {
            _settings.OnlineOnly = false;
            _api.Enqueue("cmd_1", "give {steamid64}", "PlayerOne", identityType: "game_account");

            await Cycle();
            await Cycle();

            Assert.Equal(("cmd_1", NackReasons.UnknownVariable), Assert.Single(_api.NackLog));
            Assert.Equal(FakeCommandState.Failed, _api.Get("cmd_1").State);
            Assert.Empty(_game.Executed);
        }
    }
}
