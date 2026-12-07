using System;

namespace Crafter.Connectors.Core
{
    /// <summary>WebSocket close codes of protocol 3 (section 9.11).</summary>
    public static class CloseCodes
    {
        public const int Normal = 1000;
        public const int GoingAway = 1001;
        public const int Abnormal = 1006;
        public const int TooBig = 1009;
        public const int ServerError = 1011;
        public const int ProtocolError = 4000;
        public const int TokenInvalid = 4001;
        public const int HelloTimeout = 4002;
        public const int StoreUnavailable = 4003;
        public const int ProtocolUnsupported = 4004;
        public const int RateLimited = 4008;
        public const int Replaced = 4009;
        public const int HeartbeatTimeout = 4010;
        public const int TooManySessions = 4013;
        public const int Conflict = 4029;
    }

    /// <summary>How a WebSocket session ended.</summary>
    public sealed class SessionOutcome
    {
        /// <summary>The session reached <c>welcome</c>.</summary>
        public bool Welcomed { get; set; }

        /// <summary>Close code from the backend; null when the socket failed without a close frame (1006).</summary>
        public int? CloseCode { get; set; }

        public string? CloseReason { get; set; }

        /// <summary>Time from <c>welcome</c> to the end of the session.</summary>
        public TimeSpan Uptime { get; set; }

        /// <summary>What went wrong without a close frame (connect refused, timeout, non-101 upgrade, dead socket).</summary>
        public string? Failure { get; set; }

        public int EffectiveCode => CloseCode ?? CloseCodes.Abnormal;

        /// <summary>
        /// A transport-level failure before <c>welcome</c> (refused, timeout, non-101, TLS, proxy). An application close
        /// code (4000–4999) means the WebSocket itself works, so it does not count toward the HTTP fallback.
        /// </summary>
        public bool IsHandshakeFailure =>
            !Welcomed && (CloseCode == null || CloseCode < 4000 || CloseCode > 4999);
    }

    public enum ReconnectAction
    {
        /// <summary>Open a new WebSocket after <see cref="ReconnectDecision.Delay"/>.</summary>
        Reconnect,

        /// <summary>Switch to HTTP long-poll; probe the WebSocket again after <see cref="ReconnectDecision.Delay"/>.</summary>
        FallbackToHttp,

        /// <summary>Token revoked: no WebSocket, no HTTP until the connect command runs again.</summary>
        Stop,
    }

    public sealed class ReconnectDecision
    {
        public ReconnectAction Action { get; set; }
        public TimeSpan Delay { get; set; }

        /// <summary>One line to log as a warning, or null.</summary>
        public string? Warning { get; set; }
    }

    /// <summary>
    /// Reconnect rules of section 9.12: backoff 1 s × 2^(n-1) up to 60 s with jitter [0.5, 1], reset after a session
    /// that stayed up 60 s, close-code minimums from 9.11, HTTP fallback after 3 failed handshakes or 4004.
    /// </summary>
    public sealed class ReconnectPolicy
    {
        private readonly TransportOptions _options;

        public ReconnectPolicy(TransportOptions options)
        {
            _options = options;
        }

        /// <summary>Reconnect attempts since the last stable session.</summary>
        public int Attempt { get; private set; }

        /// <summary>Failed handshakes in a row.</summary>
        public int HandshakeFailures { get; private set; }

        /// <summary>Back to a clean state (after a switch of transport).</summary>
        public void Reset()
        {
            Attempt = 0;
            HandshakeFailures = 0;
        }

        /// <summary>Backoff before attempt <paramref name="attempt"/> (n ≥ 1) without jitter.</summary>
        public TimeSpan BaseBackoff(int attempt)
        {
            if (attempt < 1) attempt = 1;
            var factor = attempt >= 31 ? double.MaxValue : Math.Pow(2, attempt - 1);
            var ticks = _options.BackoffBase.Ticks * factor;
            return ticks >= _options.BackoffMax.Ticks ? _options.BackoffMax : TimeSpan.FromTicks((long)ticks);
        }

        public ReconnectDecision Decide(SessionOutcome outcome)
        {
            var code = outcome.EffectiveCode;
            if (code == CloseCodes.TokenInvalid)
                return new ReconnectDecision { Action = ReconnectAction.Stop };
            if (code == CloseCodes.ProtocolUnsupported)
            {
                Reset();
                return new ReconnectDecision
                {
                    Action = ReconnectAction.FallbackToHttp,
                    Delay = _options.ProtocolUnsupportedRetry,
                    Warning = "[Crafter] The backend does not support WebSocket protocol 3; using HTTP long-poll and trying again in 30 min.",
                };
            }

            if (outcome.IsHandshakeFailure)
            {
                HandshakeFailures++;
                if (HandshakeFailures >= _options.HandshakeFailuresBeforeFallback)
                {
                    Reset();
                    return new ReconnectDecision
                    {
                        Action = ReconnectAction.FallbackToHttp,
                        Delay = _options.FallbackProbeInterval,
                        Warning = $"[Crafter] WebSocket unavailable ({outcome.Failure ?? "close " + code}); using HTTP long-poll and trying the WebSocket again every 5 min.",
                    };
                }
            }
            else
            {
                HandshakeFailures = 0;
            }

            if (outcome.Welcomed && outcome.Uptime >= _options.BackoffResetUptime) Attempt = 0;
            Attempt++;
            var delay = TimeSpan.FromTicks((long)(BaseBackoff(Attempt).Ticks * _options.Jitter()));
            string? warning = null;
            switch (code)
            {
                case CloseCodes.StoreUnavailable:
                    // Fixed: HTTP would fail the same way
                    delay = _options.StoreUnavailableDelay;
                    warning = "[Crafter] The store is unavailable (licence, plan or account state); trying again in 5 min.";
                    break;
                case CloseCodes.RateLimited:
                    delay = Max(delay, _options.RateLimitedDelay);
                    warning = "[Crafter] Rate limited by the Crafter API; reconnecting in 30 s.";
                    break;
                case CloseCodes.Replaced:
                    delay = Max(delay, _options.ReplacedDelay);
                    warning = "[Crafter] Another process connected with the same server token (session replaced). Make sure only one server uses this token.";
                    break;
                case CloseCodes.TooManySessions:
                    delay = Max(delay, _options.TooManySessionsDelay);
                    warning = "[Crafter] Too many sessions for this store; reconnecting in 60 s.";
                    break;
                case CloseCodes.Conflict:
                    delay = Max(delay, _options.ConflictDelay);
                    break;
                case CloseCodes.ProtocolError:
                    warning = "[Crafter] The backend closed the WebSocket with a protocol error (4000); reconnecting.";
                    break;
            }
            return new ReconnectDecision { Action = ReconnectAction.Reconnect, Delay = delay, Warning = warning };
        }

        private static TimeSpan Max(TimeSpan a, TimeSpan b) => a > b ? a : b;
    }
}
