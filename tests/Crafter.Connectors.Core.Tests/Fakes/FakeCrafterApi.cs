using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;

namespace Crafter.Connectors.Core.Tests.Fakes
{
    /// <summary>A request the fake API received (headers and body captured before the client disposes them).</summary>
    public sealed class RecordedRequest
    {
        public HttpMethod Method { get; set; } = HttpMethod.Get;
        public string Path { get; set; } = "";
        public string Query { get; set; } = "";
        public string? Authorization { get; set; }
        public string? UserAgent { get; set; }
        public string? ContentType { get; set; }
        public string? Body { get; set; }

        public JsonNode? Json => Body == null ? null : JsonNode.Parse(Body);

        /// <summary>Raw query value, or null when the parameter is absent.</summary>
        public string? QueryValue(string name)
        {
            foreach (var part in Query.TrimStart('?').Split('&', StringSplitOptions.RemoveEmptyEntries))
            {
                var eq = part.IndexOf('=');
                var key = eq < 0 ? part : part.Substring(0, eq);
                if (key == name) return eq < 0 ? "" : Uri.UnescapeDataString(part.Substring(eq + 1));
            }
            return null;
        }
    }

    public enum FakeCommandState
    {
        Pending,
        Claimed,
        Executed,
        Failed,
    }

    public sealed class FakeCommand
    {
        public string CommandId { get; set; } = "";
        public string Command { get; set; } = "";
        public string? Player { get; set; }
        public string? IdentityType { get; set; }
        public bool? RequireOnline { get; set; }
        public object? Connector { get; set; }
        public FakeCommandState State { get; set; } = FakeCommandState.Pending;
        public int Attempts { get; set; }
        public string? NackReason { get; set; }

        public string? Identity => Player;
    }

    /// <summary>
    /// In-memory Crafter API speaking the plugin protocol v2 (backend docs/architecture/game-connectors.md section 4):
    /// connect with a link code, bearer token auth, atomic claiming with an ack timeout, players= filtering,
    /// idempotent acks, final nacks, events. Failures can be injected per path.
    /// </summary>
    public sealed class FakeCrafterApi : HttpMessageHandler
    {
        public const string BaseUrl = "https://api.test.crafter.local";
        public const string IssuedToken = "cct_FAKE0001_secret_part_never_logged";

        private readonly object _lock = new object();
        private readonly Dictionary<string, Queue<Func<HttpResponseMessage>>> _injected =
            new Dictionary<string, Queue<Func<HttpResponseMessage>>>(StringComparer.Ordinal);

        /// <summary>The token the API accepts; null = every token is rejected with 401.</summary>
        public string? ValidToken { get; set; } = IssuedToken;

        /// <summary>Link codes the API accepts.</summary>
        public HashSet<string> ValidCodes { get; } = new HashSet<string>(StringComparer.Ordinal) { "K7QM-4XPD" };

        /// <summary>Link codes that exist but expired (410 link_code_expired).</summary>
        public HashSet<string> ExpiredCodes { get; } = new HashSet<string>(StringComparer.Ordinal);

        public List<FakeCommand> Commands { get; } = new List<FakeCommand>();

        /// <summary>nextPollMs in poll responses.</summary>
        public int NextPollMs { get; set; }

        /// <summary>An empty long poll (wait &gt; 0) is held this long before it returns (the real API holds up to 25 s).</summary>
        public TimeSpan EmptyLongPollHold { get; set; } = TimeSpan.FromMilliseconds(50);

        /// <summary>Lock shared with the fake WebSocket backend (one queue for both transports).</summary>
        public object Sync => _lock;
        public List<RecordedRequest> Requests { get; } = new List<RecordedRequest>();
        public List<(string CommandId, string Status)> AckLog { get; } = new List<(string, string)>();
        public List<(string CommandId, string Reason)> NackLog { get; } = new List<(string, string)>();
        public List<(string Event, JsonNode? Data)> Events { get; } = new List<(string, JsonNode?)>();

        public FakeCommand Enqueue(string commandId, string command, string? steamId = null, bool? requireOnline = null,
            object? connector = null, string identityType = "steam64")
        {
            var item = new FakeCommand
            {
                CommandId = commandId,
                Command = command,
                Player = steamId,
                IdentityType = steamId == null ? null : identityType,
                RequireOnline = requireOnline,
                Connector = connector,
            };
            lock (_lock) Commands.Add(item);
            return item;
        }

        public FakeCommand Get(string commandId)
        {
            lock (_lock) return Commands.Single(c => c.CommandId == commandId);
        }

        /// <summary>Simulates the 60 s ack timeout: claimed commands go back to the queue with the same id.</summary>
        public void ExpireClaims()
        {
            lock (_lock)
            {
                foreach (var command in Commands.Where(c => c.State == FakeCommandState.Claimed))
                    command.State = command.Attempts >= 5 ? FakeCommandState.Failed : FakeCommandState.Pending;
            }
        }

        /// <summary>The next request to <paramref name="path"/> gets this response instead of the normal one.</summary>
        public void Inject(string path, HttpStatusCode status, string? body = null)
        {
            lock (_lock)
            {
                if (!_injected.TryGetValue(path, out var queue))
                    _injected[path] = queue = new Queue<Func<HttpResponseMessage>>();
                queue.Enqueue(() => Respond(status, body));
            }
        }

        /// <summary>The next request to <paramref name="path"/> fails at the network level.</summary>
        public void InjectNetworkError(string path)
        {
            lock (_lock)
            {
                if (!_injected.TryGetValue(path, out var queue))
                    _injected[path] = queue = new Queue<Func<HttpResponseMessage>>();
                queue.Enqueue(() => throw new HttpRequestException("connection refused (injected)"));
            }
        }

        public IReadOnlyList<string> EventNames()
        {
            lock (_lock) return Events.Select(e => e.Event).ToList();
        }

        public int RequestCount
        {
            get { lock (_lock) return Requests.Count; }
        }

        /// <summary>Request paths in the order they arrived.</summary>
        public IReadOnlyList<string> Paths()
        {
            lock (_lock) return Requests.Select(r => r.Path).ToList();
        }

        public IReadOnlyList<RecordedRequest> RequestsTo(string path)
        {
            lock (_lock) return Requests.Where(r => r.Path == path).ToList();
        }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var uri = request.RequestUri ?? throw new InvalidOperationException("no request uri");
            var recorded = new RecordedRequest
            {
                Method = request.Method,
                Path = uri.AbsolutePath,
                Query = uri.Query,
                Authorization = request.Headers.Authorization?.ToString(),
                UserAgent = request.Headers.UserAgent.ToString(),
                ContentType = request.Content?.Headers.ContentType?.MediaType,
                Body = request.Content == null ? null : await request.Content.ReadAsStringAsync(cancellationToken).ConfigureAwait(false),
            };
            Func<HttpResponseMessage>? injected = null;
            lock (_lock)
            {
                Requests.Add(recorded);
                if (_injected.TryGetValue(recorded.Path, out var queue) && queue.Count > 0) injected = queue.Dequeue();
            }
            if (!uri.ToString().StartsWith(BaseUrl + "/", StringComparison.Ordinal))
                return Respond(HttpStatusCode.NotFound, Error("not_found"));
            if (injected != null) return injected();

            switch (recorded.Method.Method + " " + recorded.Path)
            {
                case "POST /plugin/v2/connect":
                    return Connect(recorded);
                case "GET /plugin/v2/commands":
                    return Authorized(recorded) ?? await PollAsync(recorded, cancellationToken).ConfigureAwait(false);
                case "POST /plugin/v2/acks":
                    return Authorized(recorded) ?? Acks(recorded);
                case "POST /plugin/v2/events":
                    return Authorized(recorded) ?? EventsEndpoint(recorded);
                default:
                    return Respond(HttpStatusCode.NotFound, Error("not_found"));
            }
        }

        private HttpResponseMessage? Authorized(RecordedRequest request)
        {
            if (ValidToken != null && request.Authorization == "Bearer " + ValidToken) return null;
            return Respond(HttpStatusCode.Unauthorized, Error("server_token_invalid"));
        }

        private HttpResponseMessage Connect(RecordedRequest request)
        {
            var body = request.Json;
            var code = body?["code"]?.GetValue<string>() ?? "";
            var protocol = body?["protocol"]?.GetValue<int>();
            if (protocol != 2 && protocol != 3)
                return Respond((HttpStatusCode)426, Error("plugin_protocol_unsupported"));
            if (ExpiredCodes.Contains(code)) return Respond(HttpStatusCode.Gone, Error("link_code_expired"));
            if (!ValidCodes.Contains(code)) return Respond(HttpStatusCode.BadRequest, Error("link_code_invalid"));
            ValidCodes.Remove(code); // single use
            ValidToken = IssuedToken; // from now on only the issued token is accepted
            return Respond(HttpStatusCode.OK, JsonSerializer.Serialize(new
            {
                websiteId = "web_1",
                serverId = "srv_1",
                serverToken = IssuedToken,
                identityType = "steam64",
                wsUrl = "wss://api.test.crafter.local/website/plugin/wss?protocol=" + protocol,
                pollUrl = BaseUrl + "/plugin/v2/commands",
                store = new { name = "Example Store" },
            }));
        }

        private async Task<HttpResponseMessage> PollAsync(RecordedRequest request, CancellationToken cancellationToken)
        {
            var response = Poll(request, out var count);
            var wait = int.TryParse(request.QueryValue("wait"), out var seconds) ? seconds : 0;
            if (count == 0 && wait > 0 && EmptyLongPollHold > TimeSpan.Zero)
                await Task.Delay(EmptyLongPollHold, cancellationToken).ConfigureAwait(false);
            return response;
        }

        private HttpResponseMessage Poll(RecordedRequest request, out int count)
        {
            var limit = int.TryParse(request.QueryValue("limit"), out var parsed) ? Math.Clamp(parsed, 1, 100) : 50;
            var players = request.QueryValue("players");
            HashSet<string>? filter = players == null
                ? null
                : new HashSet<string>(players.Split(',', StringSplitOptions.RemoveEmptyEntries), StringComparer.Ordinal);
            var handedOut = new List<object>();
            lock (_lock)
            {
                foreach (var command in Commands)
                {
                    if (handedOut.Count >= limit) break;
                    if (command.State != FakeCommandState.Pending) continue;
                    if (filter != null && command.Player != null && !filter.Contains(command.Player)) continue;
                    command.State = FakeCommandState.Claimed;
                    command.Attempts++;
                    var item = new Dictionary<string, object?>
                    {
                        ["commandId"] = command.CommandId,
                        ["command"] = command.Command,
                        ["player"] = command.Player,
                        ["identity"] = command.Player == null
                            ? null
                            : new Dictionary<string, string?> { ["type"] = command.IdentityType, ["value"] = command.Player },
                    };
                    if (command.RequireOnline != null) item["requireOnline"] = command.RequireOnline;
                    if (command.Connector != null) item["connector"] = command.Connector;
                    handedOut.Add(item);
                }
            }
            count = handedOut.Count;
            return Respond(HttpStatusCode.OK, JsonSerializer.Serialize(new { commands = handedOut, nextPollMs = NextPollMs }));
        }

        private HttpResponseMessage Acks(RecordedRequest request)
        {
            var accepted = ApplyAcks(request.Json);
            return Respond(HttpStatusCode.OK, JsonSerializer.Serialize(new { accepted }));
        }

        /// <summary>Applies an acks / nacks body (HTTP acks, WebSocket ack, hello.resume); returns the accepted count.</summary>
        public int ApplyAcks(JsonNode? body)
        {
            var accepted = 0;
            lock (_lock)
            {
                foreach (var ack in body?["acks"]?.AsArray() ?? new JsonArray())
                {
                    var id = ack?["commandId"]?.GetValue<string>() ?? "";
                    var status = ack?["status"]?.GetValue<string>() ?? "";
                    AckLog.Add((id, status));
                    var command = Commands.FirstOrDefault(c => c.CommandId == id);
                    // Idempotent: a repeated ack is harmless; a failed command stays failed
                    if (command != null && command.State != FakeCommandState.Failed && status == "executed")
                        command.State = FakeCommandState.Executed;
                    accepted++;
                }
                foreach (var nack in body?["nacks"]?.AsArray() ?? new JsonArray())
                {
                    var id = nack?["commandId"]?.GetValue<string>() ?? "";
                    var reason = nack?["reason"]?.GetValue<string>() ?? "";
                    NackLog.Add((id, reason));
                    var command = Commands.FirstOrDefault(c => c.CommandId == id);
                    if (command != null && command.State != FakeCommandState.Executed)
                    {
                        command.State = FakeCommandState.Failed;
                        command.NackReason = reason;
                    }
                    accepted++;
                }
            }
            return accepted;
        }

        /// <summary>The command object of GET /plugin/v2/commands (also the data of a WebSocket command).</summary>
        public static Dictionary<string, object?> Payload(FakeCommand command)
        {
            var item = new Dictionary<string, object?>
            {
                ["commandId"] = command.CommandId,
                ["command"] = command.Command,
                ["player"] = command.Player,
                ["identity"] = command.Player == null
                    ? null
                    : new Dictionary<string, string?> { ["type"] = command.IdentityType, ["value"] = command.Player },
            };
            if (command.RequireOnline != null) item["requireOnline"] = command.RequireOnline;
            if (command.Connector != null) item["connector"] = command.Connector;
            return item;
        }

        private HttpResponseMessage EventsEndpoint(RecordedRequest request)
        {
            var events = request.Json?["events"]?.AsArray() ?? new JsonArray();
            if (events.Count > 50) return Respond(HttpStatusCode.BadRequest, Error("validation_error"));
            lock (_lock)
            {
                foreach (var item in events)
                    Events.Add((item?["event"]?.GetValue<string>() ?? "", item?["data"]?.DeepClone()));
            }
            return Respond(HttpStatusCode.OK, JsonSerializer.Serialize(new { accepted = events.Count }));
        }

        private static string Error(string type) => JsonSerializer.Serialize(new { type, message = type });

        private static HttpResponseMessage Respond(HttpStatusCode status, string? body) =>
            new HttpResponseMessage(status)
            {
                Content = new StringContent(body ?? "", Encoding.UTF8, "application/json"),
            };
    }
}
