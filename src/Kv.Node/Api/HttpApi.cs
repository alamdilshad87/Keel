using System.Text;
using Kv.Node.Hosting;
using Kv.Raft.Server;
using Kv.Raft.StateMachine;
using Microsoft.Extensions.Options;

namespace Kv.Node.Api;

/// <summary>
/// curl-friendly HTTP API:
/// <code>
/// PUT    /kv/{key}            body = value          → 204
/// GET    /kv/{key}[?stale=true]                     → 200 value | 404
/// DELETE /kv/{key}                                  → 204
/// GET    /status                                    → JSON
/// </code>
/// A follower answers 307 with Location pointing at the leader (method and body preserved), or 503
/// while an election is running. Optional headers X-Client-Id / X-Seq / X-Acked-Seq make retries idempotent.
/// </summary>
internal static class HttpApi
{
    public static void MapKvHttpApi(this WebApplication app)
    {
        app.MapGet("/health", () => Results.Ok("ok"));

        app.MapGet("/status", (RaftHost host) =>
        {
            var s = host.Status;
            return Results.Json(new
            {
                id = s.Raft.Id,
                role = s.Raft.Role.ToString(),
                term = s.Raft.Term,
                leaderId = s.Raft.LeaderId,
                commitIndex = s.Raft.CommitIndex,
                appliedIndex = s.Raft.AppliedIndex,
                lastIndex = s.Raft.LastIndex,
                snapshotIndex = s.Raft.SnapshotIndex,
                snapshotsTaken = s.SnapshotsTaken,
                snapshotsInstalled = s.SnapshotsInstalled,
                keys = s.Keys,
                peers = s.Raft.Peers.Select(p => new { id = p.Id, match = p.Match, next = p.Next, state = p.State.ToString() }),
            });
        });

        app.MapGet("/kv/{key}", async (string key, bool? stale, HttpContext http, RaftHost host, IOptions<NodeOptions> options) =>
        {
            if (!TryKey(key, out var keyBytes, out var bad)) return bad;
            if (stale == true) return ValueResult(host.ReadLocal(keyBytes));

            using var cts = Timeout(http, options.Value);
            try
            {
                return await host.ReadAsync(keyBytes, cts.Token) switch
                {
                    ReadOutcome.Value v => ValueResult(v.Data),
                    ReadOutcome.NotLeader n => Redirect(http, options.Value, n.LeaderId),
                    _ => Results.StatusCode(500),
                };
            }
            catch (OperationCanceledException)
            {
                return Results.StatusCode(StatusCodes.Status504GatewayTimeout);
            }
        });

        app.MapPut("/kv/{key}", async (string key, HttpContext http, RaftHost host, IOptions<NodeOptions> options) =>
        {
            if (!TryKey(key, out var keyBytes, out var bad)) return bad;
            byte[] value = await ReadBody(http.Request);
            try
            {
                KvCommand.ValidateValue(value);
            }
            catch (ArgumentException ex)
            {
                return Results.BadRequest(ex.Message);
            }
            var (client, seq, acked) = Idempotency(http.Request);
            return await Write(http, host, options.Value, KvCommand.Put(keyBytes, value, client, seq, acked));
        });

        app.MapDelete("/kv/{key}", async (string key, HttpContext http, RaftHost host, IOptions<NodeOptions> options) =>
        {
            if (!TryKey(key, out var keyBytes, out var bad)) return bad;
            var (client, seq, acked) = Idempotency(http.Request);
            return await Write(http, host, options.Value, KvCommand.Delete(keyBytes, client, seq, acked));
        });
    }

    private static async Task<IResult> Write(HttpContext http, RaftHost host, NodeOptions options, KvCommand command)
    {
        using var cts = Timeout(http, options);
        try
        {
            return await host.WriteAsync(command, cts.Token) switch
            {
                WriteOutcome.Committed c => Results.NoContent(),
                WriteOutcome.NotLeader n => Redirect(http, options, n.LeaderId),
                _ => Results.StatusCode(500),
            };
        }
        catch (OperationCanceledException)
        {
            return Results.StatusCode(StatusCodes.Status504GatewayTimeout);
        }
    }

    private static IResult Redirect(HttpContext http, NodeOptions options, int leaderId)
    {
        var leader = options.Peer(leaderId);
        if (leader is null || leaderId == options.Id)
        {
            http.Response.Headers.RetryAfter = "1";
            return Results.Problem("No leader is known right now (election in progress).", statusCode: StatusCodes.Status503ServiceUnavailable);
        }
        string target = leader.Http.TrimEnd('/') + http.Request.Path + http.Request.QueryString;
        return Results.Redirect(target, permanent: false, preserveMethod: true); // 307
    }

    private static IResult ValueResult(byte[]? data) =>
        data is null ? Results.NotFound() : Results.Bytes(data, "application/octet-stream");

    private static bool TryKey(string key, out byte[] bytes, out IResult error)
    {
        bytes = Encoding.UTF8.GetBytes(key);
        error = Results.Empty;
        try
        {
            KvCommand.ValidateKey(bytes);
            return true;
        }
        catch (ArgumentException ex)
        {
            error = Results.BadRequest(ex.Message);
            return false;
        }
    }

    private static async Task<byte[]> ReadBody(HttpRequest request)
    {
        using var buffer = new MemoryStream();
        await request.Body.CopyToAsync(buffer);
        return buffer.ToArray();
    }

    private static (long Client, long Seq, long Acked) Idempotency(HttpRequest request)
    {
        static long Header(HttpRequest r, string name) => long.TryParse(r.Headers[name], out long v) ? v : 0;
        return (Header(request, "X-Client-Id"), Header(request, "X-Seq"), Header(request, "X-Acked-Seq"));
    }

    private static CancellationTokenSource Timeout(HttpContext http, NodeOptions options)
    {
        var cts = CancellationTokenSource.CreateLinkedTokenSource(http.RequestAborted);
        cts.CancelAfter(options.RequestTimeoutMs);
        return cts;
    }
}
