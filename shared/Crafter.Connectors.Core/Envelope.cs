using System;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;

namespace Crafter.Connectors.Core
{
    /// <summary>Message types of protocol 3 (section 9.3).</summary>
    public static class MessageTypes
    {
        public const string Hello = "hello";
        public const string Welcome = "welcome";
        public const string Ping = "ping";
        public const string Pong = "pong";
        public const string Command = "command";
        public const string Ack = "ack";
        public const string Event = "event";
        public const string Request = "request";
        public const string Response = "response";
        public const string Error = "error";
    }

    /// <summary>Optional features (section 9.10).</summary>
    public static class Capabilities
    {
        public const string Players = "players";
        public const string PlayerOnline = "player_online";
        public const string ServerStatus = "server_status";
        public const string Console = "console";
    }

    /// <summary>
    /// The protocol 3 envelope <c>{v, type, id, ts, re, name, data}</c> (section 9.2). Unknown fields are ignored.
    /// </summary>
    public sealed class Envelope
    {
        public const int Version = 3;

        public int V { get; set; } = Version;
        public string Type { get; set; } = "";
        public string Id { get; set; } = "";
        public long Ts { get; set; }
        public string? Re { get; set; }
        public string? Name { get; set; }
        public JsonObject Data { get; set; } = new JsonObject();

        public static long Now() => DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

        /// <summary>Parses one text frame; null when it is not a valid envelope (not JSON, no type / id).</summary>
        public static Envelope? Parse(string text)
        {
            JsonNode? node;
            try
            {
                node = JsonNode.Parse(text);
            }
            catch (JsonException)
            {
                return null;
            }
            if (!(node is JsonObject obj)) return null;
            var type = Json.Str(obj["type"]);
            var id = Json.Str(obj["id"]);
            if (string.IsNullOrEmpty(type) || string.IsNullOrEmpty(id)) return null;
            var data = obj["data"] as JsonObject;
            if (data != null) obj.Remove("data"); // detach so it can be used on its own
            return new Envelope
            {
                V = (int)(Json.Long(obj["v"]) ?? 0),
                Type = type!,
                Id = id!,
                Ts = Json.Long(obj["ts"]) ?? 0,
                Re = Json.Str(obj["re"]),
                Name = Json.Str(obj["name"]),
                Data = data ?? new JsonObject(),
            };
        }

        public string Serialize()
        {
            var obj = new JsonObject
            {
                ["v"] = V,
                ["type"] = Type,
                ["id"] = Id,
                ["ts"] = Ts,
            };
            if (Re != null) obj["re"] = Re;
            if (Name != null) obj["name"] = Name;
            obj["data"] = Data;
            var text = obj.ToJsonString();
            obj.Remove("data"); // keep Data usable by the caller
            return text;
        }
    }

    /// <summary>Message ids unique per session: c1, c2, …</summary>
    public sealed class MessageIds
    {
        private long _next;

        public string Next() => "c" + Interlocked.Increment(ref _next);
    }

    /// <summary>Tolerant JsonNode readers (wrong types read as null instead of throwing).</summary>
    public static class Json
    {
        public static string? Str(JsonNode? node) =>
            node is JsonValue value && value.TryGetValue<string>(out var text) ? text : null;

        public static long? Long(JsonNode? node)
        {
            if (!(node is JsonValue value)) return null;
            if (value.TryGetValue<long>(out var number)) return number;
            if (value.TryGetValue<int>(out var small)) return small;
            if (value.TryGetValue<double>(out var real)) return (long)real;
            return null;
        }

        public static bool? Bool(JsonNode? node) =>
            node is JsonValue value && value.TryGetValue<bool>(out var flag) ? flag : (bool?)null;
    }
}
