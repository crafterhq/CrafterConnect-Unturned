using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace Crafter.Connectors.Core
{
    /// <summary>The server token was revoked (401 server_token_invalid): stop polling until connect runs again.</summary>
    public sealed class TokenRevokedException : Exception
    {
        public TokenRevokedException() : base("Server token is no longer valid") { }
    }

    /// <summary>The API asked us to slow down (429).</summary>
    public sealed class RateLimitedException : Exception
    {
        public RateLimitedException() : base("Rate limited by the Crafter API") { }
    }

    /// <summary>Connect was refused; <see cref="ErrorType"/> is the API error type (link_code_invalid, …).</summary>
    public sealed class ConnectFailedException : Exception
    {
        public string ErrorType { get; }

        public ConnectFailedException(string errorType) : base("Connect failed: " + errorType)
        {
            ErrorType = errorType;
        }
    }

    /// <summary>
    /// HTTP client for the plugin endpoints (protocol section 4). Never logs or exposes the token or request headers.
    /// </summary>
    public sealed class CrafterApiClient : IDisposable
    {
        private static readonly JsonSerializerOptions Json = new JsonSerializerOptions
        {
            PropertyNameCaseInsensitive = true,
        };

        private readonly HttpClient _http;
        private readonly Func<ConnectorSettings> _settings;

        public CrafterApiClient(Func<ConnectorSettings> settings, string userAgent)
            : this(settings, userAgent, null)
        {
        }

        /// <summary>Sends requests through <paramref name="handler"/> (tests pass a fake API); null = the default handler.</summary>
        public CrafterApiClient(Func<ConnectorSettings> settings, string userAgent, HttpMessageHandler? handler)
        {
            _settings = settings;
            _http = handler == null ? new HttpClient() : new HttpClient(handler, disposeHandler: false);
            // Long polls hold the request up to 25 s
            _http.Timeout = TimeSpan.FromSeconds(45);
            _http.DefaultRequestHeaders.UserAgent.ParseAdd(userAgent);
        }

        public void Dispose() => _http.Dispose();

        private string Url(string path) => _settings().NormalizedApiUrl + path;

        private HttpRequestMessage Authorized(HttpMethod method, string path)
        {
            var request = new HttpRequestMessage(method, Url(path));
            request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", _settings().ServerToken);
            return request;
        }

        private static StringContent Body(object value) =>
            new StringContent(JsonSerializer.Serialize(value), Encoding.UTF8, "application/json");

        private static void EnsureOk(HttpResponseMessage response)
        {
            if (response.StatusCode == HttpStatusCode.Unauthorized) throw new TokenRevokedException();
            if ((int)response.StatusCode == 429) throw new RateLimitedException();
            if (!response.IsSuccessStatusCode)
                throw new HttpRequestException("Crafter API returned HTTP " + (int)response.StatusCode);
        }

        /// <summary>POST /plugin/v2/connect with a link code.</summary>
        public async Task<ConnectResult> ConnectAsync(
            string code, string game, string platform, string pluginVersion, ServerInfo server,
            CancellationToken cancellationToken)
        {
            var body = new Dictionary<string, object?>
            {
                ["code"] = code,
                ["game"] = game,
                ["platform"] = platform,
                ["pluginVersion"] = pluginVersion,
                ["protocol"] = 3,
                ["transport"] = _settings().UseWebSocket ? "ws" : "http_poll",
                ["server"] = new Dictionary<string, object?>
                {
                    ["name"] = server.Name,
                    ["host"] = server.Host,
                    ["port"] = server.Port,
                    ["gameVersion"] = server.GameVersion,
                    ["maxPlayers"] = server.MaxPlayers,
                },
            };
            using var response = await _http
                .PostAsync(Url("/plugin/v2/connect"), Body(body), cancellationToken)
                .ConfigureAwait(false);
            var text = await response.Content.ReadAsStringAsync().ConfigureAwait(false);
            if (!response.IsSuccessStatusCode)
            {
                string type;
                try
                {
                    type = JsonSerializer.Deserialize<ErrorResponse>(text, Json)?.Type ?? "http_" + (int)response.StatusCode;
                }
                catch (JsonException)
                {
                    type = "http_" + (int)response.StatusCode;
                }
                throw new ConnectFailedException(type);
            }
            var parsed = JsonSerializer.Deserialize<ConnectResponse>(text, Json);
            if (parsed?.ServerToken == null || parsed.ServerId == null)
                throw new ConnectFailedException("invalid_response");
            return new ConnectResult
            {
                ServerId = parsed.ServerId,
                ServerToken = parsed.ServerToken,
                StoreName = parsed.Store?.Name,
            };
        }

        /// <summary><c>nextPollMs</c> of the last poll response (0 = poll again at once).</summary>
        public int LastNextPollMs { get; private set; }

        /// <summary>
        /// GET /plugin/v2/commands as a long poll: returns as soon as a command is queued or after
        /// <paramref name="waitSeconds"/> (0–25). <paramref name="onlinePlayers"/> null = every pending command; an
        /// empty list = nobody online (only player-less commands).
        /// </summary>
        public async Task<IReadOnlyList<PendingCommand>> PollAsync(
            IReadOnlyCollection<string>? onlinePlayers, CancellationToken cancellationToken, int waitSeconds = 25)
        {
            var wait = waitSeconds < 0 ? 0 : waitSeconds > 25 ? 25 : waitSeconds;
            var query = "/plugin/v2/commands?limit=50&wait=" + wait;
            if (onlinePlayers != null)
                query += "&players=" + Uri.EscapeDataString(string.Join(",", onlinePlayers.Take(200)));
            using var request = Authorized(HttpMethod.Get, query);
            using var response = await _http.SendAsync(request, cancellationToken).ConfigureAwait(false);
            EnsureOk(response);
            var text = await response.Content.ReadAsStringAsync().ConfigureAwait(false);
            var parsed = JsonSerializer.Deserialize<PollResponse>(text, Json);
            LastNextPollMs = Math.Max(0, Math.Min(parsed?.NextPollMs ?? 0, 60000));
            return (IReadOnlyList<PendingCommand>?)parsed?.Commands ?? Array.Empty<PendingCommand>();
        }

        /// <summary>POST /plugin/v2/acks</summary>
        public async Task SendAcksAsync(
            IReadOnlyCollection<Ack> acks, IReadOnlyCollection<Nack> nacks, CancellationToken cancellationToken)
        {
            if (acks.Count == 0 && nacks.Count == 0) return;
            using var request = Authorized(HttpMethod.Post, "/plugin/v2/acks");
            request.Content = Body(new { acks, nacks });
            using var response = await _http.SendAsync(request, cancellationToken).ConfigureAwait(false);
            EnsureOk(response);
        }

        /// <summary>POST /plugin/v2/events (hello, heartbeat, player_join, player_left)</summary>
        public async Task SendEventsAsync(
            IEnumerable<KeyValuePair<string, object>> events, CancellationToken cancellationToken)
        {
            var list = events.Select(e => new Dictionary<string, object> { ["event"] = e.Key, ["data"] = e.Value }).ToList();
            if (list.Count == 0) return;
            using var request = Authorized(HttpMethod.Post, "/plugin/v2/events");
            request.Content = Body(new { events = list });
            using var response = await _http.SendAsync(request, cancellationToken).ConfigureAwait(false);
            EnsureOk(response);
        }
    }
}
