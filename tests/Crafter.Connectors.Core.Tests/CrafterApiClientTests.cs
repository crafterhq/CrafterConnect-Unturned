using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using Crafter.Connectors.Core.Tests.Fakes;
using Xunit;

namespace Crafter.Connectors.Core.Tests
{
    public sealed class CrafterApiClientTests : IDisposable
    {
        private readonly FakeCrafterApi _api = new FakeCrafterApi();
        private readonly ConnectorSettings _settings = new ConnectorSettings
        {
            ApiUrl = FakeCrafterApi.BaseUrl + "/",
            ServerToken = FakeCrafterApi.IssuedToken,
        };
        private readonly CrafterApiClient _client;

        public CrafterApiClientTests()
        {
            _client = new CrafterApiClient(() => _settings, "CrafterConnector/1.0.0 (cs2; counterstrikesharp)", _api);
        }

        public void Dispose()
        {
            _client.Dispose();
            _api.Dispose();
        }

        private static readonly ServerInfo Server = new ServerInfo
        {
            Name = "Main", Host = "203.0.113.10", Port = 27015, GameVersion = "1.40", MaxPlayers = 32,
        };

        private Task<ConnectResult> Connect(string code) =>
            _client.ConnectAsync(code, "cs2", "counterstrikesharp", "1.0.0", Server, CancellationToken.None);

        [Fact]
        public async Task Connect_sends_the_registration_body_without_a_token()
        {
            var result = await Connect("K7QM-4XPD");

            Assert.Equal("srv_1", result.ServerId);
            Assert.Equal(FakeCrafterApi.IssuedToken, result.ServerToken);
            Assert.Equal("Example Store", result.StoreName);

            var request = Assert.Single(_api.RequestsTo("/plugin/v2/connect"));
            Assert.Equal(HttpMethod.Post, request.Method);
            Assert.Null(request.Authorization);
            Assert.Equal("application/json", request.ContentType);
            var body = request.Json!;
            Assert.Equal("K7QM-4XPD", (string?)body["code"]);
            Assert.Equal("cs2", (string?)body["game"]);
            Assert.Equal("counterstrikesharp", (string?)body["platform"]);
            Assert.Equal("1.0.0", (string?)body["pluginVersion"]);
            Assert.Equal(3, (int?)body["protocol"]);
            Assert.Equal("ws", (string?)body["transport"]);
            Assert.Equal("Main", (string?)body["server"]!["name"]);
            Assert.Equal("203.0.113.10", (string?)body["server"]!["host"]);
            Assert.Equal(27015, (int?)body["server"]!["port"]);
            Assert.Equal("1.40", (string?)body["server"]!["gameVersion"]);
            Assert.Equal(32, (int?)body["server"]!["maxPlayers"]);
        }

        [Fact]
        public async Task Connect_reports_the_api_error_type()
        {
            _api.ExpiredCodes.Add("OLD0-CODE");
            var invalid = await Assert.ThrowsAsync<ConnectFailedException>(() => Connect("NOPE-NOPE"));
            Assert.Equal("link_code_invalid", invalid.ErrorType);
            var expired = await Assert.ThrowsAsync<ConnectFailedException>(() => Connect("OLD0-CODE"));
            Assert.Equal("link_code_expired", expired.ErrorType);
        }

        [Theory]
        [InlineData(HttpStatusCode.Forbidden, "{\"type\":\"plan_limit_reached\"}", "plan_limit_reached")]
        [InlineData((HttpStatusCode)422, "{\"type\":\"game_not_supported\"}", "game_not_supported")]
        [InlineData((HttpStatusCode)426, "{\"type\":\"plugin_protocol_unsupported\",\"details\":{\"minVersion\":\"1.1.0\"}}", "plugin_protocol_unsupported")]
        [InlineData(HttpStatusCode.TooManyRequests, "{}", "http_429")]
        [InlineData(HttpStatusCode.BadGateway, "<html>bad gateway</html>", "http_502")]
        public async Task Connect_maps_error_responses(HttpStatusCode status, string body, string expected)
        {
            _api.Inject("/plugin/v2/connect", status, body);
            var error = await Assert.ThrowsAsync<ConnectFailedException>(() => Connect("K7QM-4XPD"));
            Assert.Equal(expected, error.ErrorType);
        }

        [Fact]
        public async Task Connect_rejects_a_response_without_a_token()
        {
            _api.Inject("/plugin/v2/connect", HttpStatusCode.OK, "{\"serverId\":\"srv_1\"}");
            var error = await Assert.ThrowsAsync<ConnectFailedException>(() => Connect("K7QM-4XPD"));
            Assert.Equal("invalid_response", error.ErrorType);
        }

        [Fact]
        public async Task Every_other_call_sends_the_bearer_token_and_user_agent()
        {
            await _client.PollAsync(null, CancellationToken.None);
            await _client.SendAcksAsync(new[] { new Ack { CommandId = "cmd_1" } }, Array.Empty<Nack>(), CancellationToken.None);
            await _client.SendEventsAsync(
                new[] { new KeyValuePair<string, object>("heartbeat", new Dictionary<string, object> { ["online"] = 0 }) },
                CancellationToken.None);

            Assert.Equal(3, _api.Requests.Count);
            Assert.All(_api.Requests, r =>
            {
                Assert.Equal("Bearer " + FakeCrafterApi.IssuedToken, r.Authorization);
                Assert.Equal("CrafterConnector/1.0.0 (cs2; counterstrikesharp)", r.UserAgent);
            });
        }

        [Fact]
        public async Task Poll_without_a_filter_omits_players()
        {
            await _client.PollAsync(null, CancellationToken.None);
            var request = Assert.Single(_api.Requests);
            Assert.Equal("/plugin/v2/commands", request.Path);
            Assert.Equal("50", request.QueryValue("limit"));
            Assert.Equal("25", request.QueryValue("wait"));
            Assert.Null(request.QueryValue("players"));
        }

        [Fact]
        public async Task Connect_with_the_http_transport_says_http_poll()
        {
            _settings.Transport = "http";
            await Connect("K7QM-4XPD");

            var body = Assert.Single(_api.RequestsTo("/plugin/v2/connect")).Json!;
            Assert.Equal(3, (int?)body["protocol"]);
            Assert.Equal("http_poll", (string?)body["transport"]);
        }

        [Theory]
        [InlineData(0, "0")]
        [InlineData(10, "10")]
        [InlineData(60, "25")]
        [InlineData(-5, "0")]
        public async Task Poll_wait_is_clamped_to_the_long_poll_range(int wait, string expected)
        {
            await _client.PollAsync(null, CancellationToken.None, wait);
            Assert.Equal(expected, Assert.Single(_api.Requests).QueryValue("wait"));
        }

        [Fact]
        public async Task Poll_remembers_next_poll_ms()
        {
            _api.NextPollMs = 1500;
            await _client.PollAsync(null, CancellationToken.None);
            Assert.Equal(1500, _client.LastNextPollMs);
        }

        [Fact]
        public async Task Poll_with_nobody_online_sends_an_empty_players_parameter()
        {
            await _client.PollAsync(Array.Empty<string>(), CancellationToken.None);
            Assert.Equal("", Assert.Single(_api.Requests).QueryValue("players"));
        }

        [Fact]
        public async Task Poll_sends_up_to_200_escaped_identities()
        {
            var players = Enumerable.Range(0, 250).Select(i => (76561198000000000L + i).ToString()).ToList();
            players[0] = "Name With,Comma&Amp";
            await _client.PollAsync(players, CancellationToken.None);
            var request = Assert.Single(_api.Requests);
            Assert.DoesNotContain("&Amp", request.Query);
            var sent = request.QueryValue("players")!.Split(',');
            // The comma inside a name splits it in two on the backend too; names only matter on non-Steam games
            Assert.Equal(201, sent.Length);
            Assert.Equal("76561198000000199", sent.Last());
        }

        [Fact]
        public async Task Poll_parses_commands_from_the_protocol_payload()
        {
            _api.Inject("/plugin/v2/commands", HttpStatusCode.OK,
                "{\"commands\":[{\"commandId\":\"cmd_3f6c\",\"command\":\"oxide.usergroup add 76561198000000001 vip\"," +
                "\"player\":\"76561198000000001\",\"identity\":{\"type\":\"steam64\",\"value\":\"76561198000000001\"}," +
                "\"requireOnline\":true,\"connector\":{\"type\":\"discord\"},\"extra\":1}],\"nextPollMs\":0}");

            var command = Assert.Single(await _client.PollAsync(null, CancellationToken.None));
            Assert.Equal("cmd_3f6c", command.CommandId);
            Assert.Equal("oxide.usergroup add 76561198000000001 vip", command.Command);
            Assert.Equal("76561198000000001", command.Player);
            Assert.Equal("steam64", command.Identity!.Type);
            Assert.Equal("76561198000000001", command.Identity.Value);
            Assert.True(command.RequireOnline);
            Assert.NotNull(command.Connector);
        }

        [Theory]
        [InlineData("{}")]
        [InlineData("{\"commands\":null}")]
        [InlineData("{\"commands\":[]}")]
        public async Task Poll_treats_a_missing_list_as_empty(string body)
        {
            _api.Inject("/plugin/v2/commands", HttpStatusCode.OK, body);
            Assert.Empty(await _client.PollAsync(null, CancellationToken.None));
        }

        [Fact]
        public async Task Unauthorized_means_the_token_was_revoked()
        {
            _api.ValidToken = "cct_some_other_token";
            await Assert.ThrowsAsync<TokenRevokedException>(() => _client.PollAsync(null, CancellationToken.None));
            await Assert.ThrowsAsync<TokenRevokedException>(() =>
                _client.SendAcksAsync(new[] { new Ack { CommandId = "cmd_1" } }, Array.Empty<Nack>(), CancellationToken.None));
        }

        [Fact]
        public async Task Too_many_requests_is_rate_limited()
        {
            _api.Inject("/plugin/v2/commands", HttpStatusCode.TooManyRequests, "{\"type\":\"rate_limited\"}");
            await Assert.ThrowsAsync<RateLimitedException>(() => _client.PollAsync(null, CancellationToken.None));
        }

        [Theory]
        [InlineData(HttpStatusCode.InternalServerError)]
        [InlineData(HttpStatusCode.BadGateway)]
        [InlineData(HttpStatusCode.ServiceUnavailable)]
        [InlineData(HttpStatusCode.NotFound)]
        public async Task Other_failures_are_http_errors_without_the_token(HttpStatusCode status)
        {
            _api.Inject("/plugin/v2/acks", status, "oops");
            var error = await Assert.ThrowsAsync<HttpRequestException>(() =>
                _client.SendAcksAsync(new[] { new Ack { CommandId = "cmd_1" } }, Array.Empty<Nack>(), CancellationToken.None));
            Assert.Contains(((int)status).ToString(), error.Message);
            Assert.DoesNotContain(FakeCrafterApi.IssuedToken, error.Message);
        }

        [Fact]
        public async Task Acks_and_nacks_use_the_protocol_shape()
        {
            await _client.SendAcksAsync(
                new[] { new Ack { CommandId = "cmd_1" } },
                new[] { new Nack { CommandId = "cmd_2", Reason = NackReasons.UnsafeVariable } },
                CancellationToken.None);

            var body = Assert.Single(_api.RequestsTo("/plugin/v2/acks")).Json!;
            Assert.Equal("cmd_1", (string?)body["acks"]![0]!["commandId"]);
            Assert.Equal("executed", (string?)body["acks"]![0]!["status"]);
            Assert.Equal("cmd_2", (string?)body["nacks"]![0]!["commandId"]);
            Assert.Equal("unsafe_variable", (string?)body["nacks"]![0]!["reason"]);
        }

        [Fact]
        public async Task Nothing_to_ack_sends_nothing()
        {
            await _client.SendAcksAsync(Array.Empty<Ack>(), Array.Empty<Nack>(), CancellationToken.None);
            await _client.SendEventsAsync(Array.Empty<KeyValuePair<string, object>>(), CancellationToken.None);
            Assert.Empty(_api.Requests);
        }

        [Fact]
        public async Task Events_use_the_protocol_shape()
        {
            await _client.SendEventsAsync(new[]
            {
                new KeyValuePair<string, object>("hello", new Dictionary<string, object?> { ["protocol"] = 2 }),
                new KeyValuePair<string, object>("heartbeat", new Dictionary<string, object> { ["online"] = 3, ["maxPlayers"] = 32 }),
            }, CancellationToken.None);

            Assert.Equal(new[] { "hello", "heartbeat" }, _api.Events.Select(e => e.Event));
            Assert.Equal(2, (int?)_api.Events[0].Data!["protocol"]);
            Assert.Equal(3, (int?)_api.Events[1].Data!["online"]);
            Assert.Equal(32, (int?)_api.Events[1].Data!["maxPlayers"]);
        }

        [Fact]
        public async Task Network_failures_surface_as_http_errors()
        {
            _api.InjectNetworkError("/plugin/v2/commands");
            await Assert.ThrowsAsync<HttpRequestException>(() => _client.PollAsync(null, CancellationToken.None));
        }
    }
}
