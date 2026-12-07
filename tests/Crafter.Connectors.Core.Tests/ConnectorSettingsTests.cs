using System;
using Xunit;

namespace Crafter.Connectors.Core.Tests
{
    public class ConnectorSettingsTests
    {
        [Theory]
        [InlineData("https://api.crafter.net.tr", "https://api.crafter.net.tr")]
        [InlineData("https://dev-api.example.test/", "https://dev-api.example.test")]
        [InlineData("  https://dev-api.example.test//  ", "https://dev-api.example.test")]
        [InlineData("", ConnectorSettings.DefaultApiUrl)]
        [InlineData("   ", ConnectorSettings.DefaultApiUrl)]
        public void Normalizes_the_api_url(string configured, string expected)
        {
            Assert.Equal(expected, new ConnectorSettings { ApiUrl = configured }.NormalizedApiUrl);
        }

        [Theory]
        [InlineData(0, 5)]
        [InlineData(4, 5)]
        [InlineData(5, 5)]
        [InlineData(10, 10)]
        [InlineData(-3, 5)]
        public void Poll_interval_has_a_five_second_minimum(int configured, int expected)
        {
            Assert.Equal(expected, new ConnectorSettings { PollIntervalSeconds = configured }.EffectivePollSeconds);
        }

        [Theory]
        [InlineData(-1, 0)]
        [InlineData(0, 0)]
        [InlineData(250, 250)]
        public void Command_delay_is_never_negative(int configured, int expected)
        {
            Assert.Equal(expected, new ConnectorSettings { CommandDelayMs = configured }.EffectiveCommandDelayMs);
        }

        [Theory]
        [InlineData("https://api.crafter.net.tr", "wss://api.crafter.net.tr/website/plugin/wss?protocol=3")]
        [InlineData("https://dev-api.example.test/", "wss://dev-api.example.test/website/plugin/wss?protocol=3")]
        [InlineData("http://localhost:3000", "ws://localhost:3000/website/plugin/wss?protocol=3")]
        public void Web_socket_url_comes_from_the_api_url(string api, string expected)
        {
            Assert.Equal(expected, new ConnectorSettings { ApiUrl = api }.WebSocketUrl);
        }

        [Theory]
        [InlineData("auto", true)]
        [InlineData("", true)]
        [InlineData("websocket", true)]
        [InlineData("http", false)]
        [InlineData(" HTTP ", false)]
        public void Transport_http_turns_the_web_socket_off(string transport, bool expected)
        {
            Assert.Equal(expected, new ConnectorSettings { Transport = transport }.UseWebSocket);
        }

        [Fact]
        public void Defaults_match_the_protocol()
        {
            var settings = new ConnectorSettings();
            Assert.Equal("https://api.crafter.net.tr", settings.ApiUrl);
            Assert.Equal("", settings.ServerToken);
            Assert.Equal(10, settings.PollIntervalSeconds);
            Assert.True(settings.OnlineOnly);
            Assert.Equal(250, settings.CommandDelayMs);
            Assert.False(settings.Debug);
            Assert.Equal("auto", settings.Transport);
            Assert.True(settings.UseWebSocket);
        }

        [Theory]
        [InlineData(null, null, "")]
        [InlineData(null, "cct_saved", "cct_saved")]
        [InlineData("", "cct_saved", "cct_saved")]
        [InlineData("   ", "cct_saved", "cct_saved")]
        [InlineData(" cct_pasted ", "cct_saved", "cct_pasted")]
        [InlineData("cct_pasted", null, "cct_pasted")]
        public void A_pasted_token_wins_over_the_saved_one(string? configured, string? saved, string expected)
        {
            Assert.Equal(expected, ConnectorSettings.ResolveToken(configured, saved));
        }

        [Theory]
        [InlineData(null, "(none)")]
        [InlineData("", "(none)")]
        [InlineData("cct_", "cct_…")]
        [InlineData("cct_Ab12CDEFsecret", "cct_Ab12…")]
        public void Only_the_first_eight_token_characters_are_shown(string? token, string expected)
        {
            Assert.Equal(expected, DeliveryService.TokenPrefix(token));
        }

        [Fact]
        public void Backoff_starts_at_five_seconds_doubles_and_caps_at_five_minutes()
        {
            var expected = new[] { 5, 10, 20, 40, 80, 160, 300, 300 };
            var backoff = TimeSpan.Zero;
            foreach (var seconds in expected)
            {
                backoff = DeliveryService.NextBackoff(backoff);
                Assert.Equal(TimeSpan.FromSeconds(seconds), backoff);
            }
        }
    }
}
