using System;

namespace Crafter.Connectors.Core
{
    /// <summary>
    /// Timings of the WebSocket transport and the HTTP fallback (backend docs/architecture/game-connectors.md sections
    /// 9.6, 9.11 and 9.12). The defaults are the protocol values; tests shrink them. Values the backend sends in
    /// <c>welcome</c> (heartbeat, limits) replace the heartbeat and limit defaults for that session.
    /// </summary>
    public sealed class TransportOptions
    {
        /// <summary>WebSocket URL; null = built from <c>apiUrl</c> (https→wss + /website/plugin/wss?protocol=3).</summary>
        public string? WebSocketUrl { get; set; }

        /// <summary>TCP + TLS + upgrade.</summary>
        public TimeSpan ConnectTimeout { get; set; } = TimeSpan.FromSeconds(10);

        /// <summary>How long to wait for <c>welcome</c> after sending <c>hello</c>.</summary>
        public TimeSpan WelcomeTimeout { get; set; } = TimeSpan.FromSeconds(10);

        /// <summary>Ping interval until <c>welcome</c> says otherwise.</summary>
        public TimeSpan HeartbeatInterval { get; set; } = TimeSpan.FromSeconds(25);

        /// <summary>No inbound message for this long = dead socket, until <c>welcome</c> says otherwise.</summary>
        public TimeSpan HeartbeatTimeout { get; set; } = TimeSpan.FromSeconds(75);

        /// <summary>First reconnect delay (doubles per attempt).</summary>
        public TimeSpan BackoffBase { get; set; } = TimeSpan.FromSeconds(1);

        public TimeSpan BackoffMax { get; set; } = TimeSpan.FromSeconds(60);

        /// <summary>A session that stayed up this long resets the backoff.</summary>
        public TimeSpan BackoffResetUptime { get; set; } = TimeSpan.FromSeconds(60);

        /// <summary>Failed handshakes in a row (before <c>welcome</c>) that switch to HTTP long-poll.</summary>
        public int HandshakeFailuresBeforeFallback { get; set; } = 3;

        /// <summary>WebSocket probe interval while in HTTP mode.</summary>
        public TimeSpan FallbackProbeInterval { get; set; } = TimeSpan.FromMinutes(5);

        /// <summary>WebSocket retry after close 4004 (protocol not supported).</summary>
        public TimeSpan ProtocolUnsupportedRetry { get; set; } = TimeSpan.FromMinutes(30);

        /// <summary>Close 4003 (store unavailable).</summary>
        public TimeSpan StoreUnavailableDelay { get; set; } = TimeSpan.FromMinutes(5);

        /// <summary>Minimum after close 4008 (rate limit).</summary>
        public TimeSpan RateLimitedDelay { get; set; } = TimeSpan.FromSeconds(30);

        /// <summary>Minimum after close 4009 (replaced by a newer session).</summary>
        public TimeSpan ReplacedDelay { get; set; } = TimeSpan.FromSeconds(60);

        /// <summary>Minimum after close 4013 (too many sessions for the store).</summary>
        public TimeSpan TooManySessionsDelay { get; set; } = TimeSpan.FromSeconds(60);

        /// <summary>Minimum after close 4029 (reconnected too fast).</summary>
        public TimeSpan ConflictDelay { get; set; } = TimeSpan.FromSeconds(5);

        /// <summary>Acks ready within this window go in one <c>ack</c> message.</summary>
        public TimeSpan AckBatchDelay { get; set; } = TimeSpan.FromMilliseconds(250);

        /// <summary>Ack messages without a <c>response</c> after this long are sent again.</summary>
        public TimeSpan AckResponseTimeout { get; set; } = TimeSpan.FromSeconds(10);

        /// <summary>A pushed command the game thread could not take (hibernating CS2) is tried again after this.</summary>
        public TimeSpan BusyRetryDelay { get; set; } = TimeSpan.FromSeconds(5);

        /// <summary>Answer a backend request before the backend's 10 s timeout.</summary>
        public TimeSpan RequestHandlerTimeout { get; set; } = TimeSpan.FromSeconds(8);

        /// <summary>HTTP long-poll <c>wait</c> (0–25).</summary>
        public int LongPollWaitSeconds { get; set; } = 25;

        /// <summary>Jitter factor in [0.5, 1.0]; tests pin it.</summary>
        public Func<double> Jitter { get; set; } = DefaultJitter;

        private static readonly Random Random = new Random();

        private static double DefaultJitter()
        {
            lock (Random) return 0.5 + Random.NextDouble() * 0.5;
        }
    }
}
