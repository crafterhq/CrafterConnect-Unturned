using System;
using System.Linq;
using Xunit;

namespace Crafter.Connectors.Core.Tests
{
    /// <summary>Reconnect, backoff and fallback rules of protocol 3 (backend game-connectors.md 9.11, 9.12).</summary>
    public sealed class ReconnectPolicyTests
    {
        private static ReconnectPolicy Policy(Func<double>? jitter = null) =>
            new ReconnectPolicy(new TransportOptions { Jitter = jitter ?? (() => 1.0) });

        private static SessionOutcome Dropped(int? code = null, double uptimeSeconds = 5) => new SessionOutcome
        {
            Welcomed = true,
            CloseCode = code,
            Uptime = TimeSpan.FromSeconds(uptimeSeconds),
        };

        private static SessionOutcome FailedHandshake(int? code = null) => new SessionOutcome
        {
            Welcomed = false,
            CloseCode = code,
            Failure = code == null ? "connect failed: WebSocketException" : null,
        };

        [Fact]
        public void Backoff_doubles_from_one_second_up_to_sixty()
        {
            var policy = Policy();
            var delays = Enumerable.Range(0, 9).Select(_ => policy.Decide(Dropped()).Delay.TotalSeconds).ToList();

            Assert.Equal(new double[] { 1, 2, 4, 8, 16, 32, 60, 60, 60 }, delays);
        }

        [Fact]
        public void Jitter_scales_the_delay_between_half_and_full()
        {
            Assert.Equal(TimeSpan.FromMilliseconds(500), Policy(() => 0.5).Decide(Dropped()).Delay);

            var random = new TransportOptions();
            for (var i = 0; i < 200; i++)
            {
                var factor = random.Jitter();
                Assert.InRange(factor, 0.5, 1.0);
            }
        }

        [Fact]
        public void A_session_that_stayed_up_sixty_seconds_resets_the_backoff()
        {
            var policy = Policy();
            for (var i = 0; i < 5; i++) policy.Decide(Dropped());
            Assert.Equal(TimeSpan.FromSeconds(32), policy.Decide(Dropped(uptimeSeconds: 59)).Delay);

            Assert.Equal(TimeSpan.FromSeconds(1), policy.Decide(Dropped(uptimeSeconds: 60)).Delay);
            Assert.Equal(TimeSpan.FromSeconds(2), policy.Decide(Dropped()).Delay);
        }

        [Fact]
        public void Three_failed_handshakes_in_a_row_switch_to_http_and_probe_every_five_minutes()
        {
            var policy = Policy();

            Assert.Equal(ReconnectAction.Reconnect, policy.Decide(FailedHandshake()).Action);
            Assert.Equal(ReconnectAction.Reconnect, policy.Decide(FailedHandshake(CloseCodes.Abnormal)).Action);
            var third = policy.Decide(FailedHandshake());

            Assert.Equal(ReconnectAction.FallbackToHttp, third.Action);
            Assert.Equal(TimeSpan.FromMinutes(5), third.Delay);
            Assert.Contains("HTTP long-poll", third.Warning);
            Assert.Equal(0, policy.HandshakeFailures);
        }

        [Fact]
        public void A_welcomed_session_resets_the_failed_handshake_count()
        {
            var policy = Policy();
            policy.Decide(FailedHandshake());
            policy.Decide(FailedHandshake());
            policy.Decide(Dropped());
            policy.Decide(FailedHandshake());

            Assert.Equal(ReconnectAction.Reconnect, policy.Decide(FailedHandshake()).Action);
            Assert.Equal(2, policy.HandshakeFailures);
        }

        [Theory]
        [InlineData(CloseCodes.StoreUnavailable)]
        [InlineData(CloseCodes.ProtocolError)]
        [InlineData(CloseCodes.HelloTimeout)]
        [InlineData(CloseCodes.RateLimited)]
        [InlineData(CloseCodes.Replaced)]
        [InlineData(CloseCodes.TooManySessions)]
        [InlineData(CloseCodes.Conflict)]
        public void Application_close_codes_before_welcome_never_trigger_the_http_fallback(int code)
        {
            var policy = Policy();
            for (var i = 0; i < 5; i++)
                Assert.Equal(ReconnectAction.Reconnect, policy.Decide(FailedHandshake(code)).Action);
            Assert.Equal(0, policy.HandshakeFailures);
        }

        [Theory]
        [InlineData(CloseCodes.Normal, "reconnect", 1)]
        [InlineData(CloseCodes.GoingAway, "reconnect", 1)]
        [InlineData(CloseCodes.Abnormal, "reconnect", 1)]
        [InlineData(CloseCodes.TooBig, "reconnect", 1)]
        [InlineData(CloseCodes.ServerError, "reconnect", 1)]
        [InlineData(CloseCodes.ProtocolError, "reconnect", 1)]
        [InlineData(CloseCodes.HelloTimeout, "reconnect", 1)]
        [InlineData(CloseCodes.HeartbeatTimeout, "reconnect", 1)]
        [InlineData(CloseCodes.TokenInvalid, "stop", 0)]
        [InlineData(CloseCodes.StoreUnavailable, "reconnect", 300)]
        [InlineData(CloseCodes.ProtocolUnsupported, "http", 1800)]
        [InlineData(CloseCodes.RateLimited, "reconnect", 30)]
        [InlineData(CloseCodes.Replaced, "reconnect", 60)]
        [InlineData(CloseCodes.TooManySessions, "reconnect", 60)]
        [InlineData(CloseCodes.Conflict, "reconnect", 5)]
        public void Every_close_code_is_handled_as_listed(int code, string action, int delaySeconds)
        {
            var decision = Policy().Decide(Dropped(code));

            var expected = action == "stop" ? ReconnectAction.Stop
                : action == "http" ? ReconnectAction.FallbackToHttp
                : ReconnectAction.Reconnect;
            Assert.Equal(expected, decision.Action);
            Assert.Equal(TimeSpan.FromSeconds(delaySeconds), decision.Delay);
        }

        [Fact]
        public void Close_code_minimums_apply_on_top_of_a_longer_backoff()
        {
            var policy = Policy();
            for (var i = 0; i < 6; i++) policy.Decide(Dropped());

            // Backoff is already 60 s: 4029's 5 s minimum does not shorten it
            Assert.Equal(TimeSpan.FromSeconds(60), policy.Decide(Dropped(CloseCodes.Conflict)).Delay);
            // 4003 is a fixed 5 min
            Assert.Equal(TimeSpan.FromMinutes(5), policy.Decide(Dropped(CloseCodes.StoreUnavailable)).Delay);
        }

        [Fact]
        public void Replaced_sessions_log_a_two_processes_warning()
        {
            var decision = Policy().Decide(Dropped(CloseCodes.Replaced));

            Assert.Contains("same server token", decision.Warning);
        }

        [Fact]
        public void Close_4004_falls_back_to_http_even_before_welcome()
        {
            var decision = Policy().Decide(FailedHandshake(CloseCodes.ProtocolUnsupported));

            Assert.Equal(ReconnectAction.FallbackToHttp, decision.Action);
            Assert.Equal(TimeSpan.FromMinutes(30), decision.Delay);
        }

        [Fact]
        public void A_missing_close_frame_counts_as_1006()
        {
            Assert.Equal(CloseCodes.Abnormal, new SessionOutcome().EffectiveCode);
            Assert.True(new SessionOutcome().IsHandshakeFailure);
            Assert.False(new SessionOutcome { CloseCode = CloseCodes.StoreUnavailable }.IsHandshakeFailure);
            Assert.False(new SessionOutcome { Welcomed = true }.IsHandshakeFailure);
        }
    }
}
