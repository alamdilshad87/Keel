using System.Diagnostics;
using System.Net;
using System.Text;
using Kv.Raft;

namespace Kv.Node.Tests;

/// <summary>Real 3-node clusters: Kestrel, gRPC transport, fsynced storage, all in this process.</summary>
public class ClusterTests
{
    [Fact]
    public async Task Writes_and_linearizable_reads_work_through_any_endpoint()
    {
        await using var cluster = await NodeCluster.StartAsync(3);
        int leader = await cluster.WaitForLeaderAsync();
        int follower = cluster.Ids.First(id => id != leader);

        using var client = cluster.Client(follower); // starts at a follower: must follow the NotLeader hint
        for (int i = 0; i < 30; i++) await client.PutAsync($"key-{i}", $"value-{i}");
        leader = await cluster.WaitForLeaderAsync(); // usually unchanged, but a slow CI box can trigger an election
        Assert.Equal(cluster.Peers.Single(p => p.Id == leader).Grpc, client.CurrentLeader);

        for (int i = 0; i < 30; i++) Assert.Equal($"value-{i}", await client.GetAsync($"key-{i}"));
        await client.DeleteAsync("key-0");
        Assert.Null(await client.GetAsync("key-0"));

        // Every node converges on the same data.
        await cluster.WaitUntilAsync(() => cluster.Ids.All(id => cluster.Status(id).Raft.AppliedIndex == cluster.Status(leader).Raft.CommitIndex), "replication");
        foreach (int id in cluster.Ids)
            Assert.Equal("value-7", Encoding.UTF8.GetString(cluster.Host(id).ReadLocal(Encoding.UTF8.GetBytes("key-7"))!));
    }

    [Fact]
    public async Task Http_followers_redirect_to_the_leader_with_307()
    {
        await using var cluster = await NodeCluster.StartAsync(3);
        int leader = await cluster.WaitForLeaderAsync();
        int follower = cluster.Ids.First(id => id != leader);

        using var http = cluster.Http(follower);
        var redirect = await http.PutAsync("/kv/color", new StringContent("blue"));
        Assert.Equal(HttpStatusCode.TemporaryRedirect, redirect.StatusCode);
        string leaderHttp = cluster.Peers.Single(p => p.Id == leader).Http;
        Assert.Equal($"{leaderHttp}/kv/color", redirect.Headers.Location!.ToString());

        using var following = cluster.Http(follower, followRedirects: true); // 307 keeps method and body
        Assert.Equal(HttpStatusCode.NoContent, (await following.PutAsync("/kv/color", new StringContent("blue"))).StatusCode);
        Assert.Equal("blue", await following.GetStringAsync("/kv/color"));
        Assert.Equal(HttpStatusCode.NotFound, (await following.GetAsync("/kv/missing")).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await following.GetAsync("/kv/%00bad")).StatusCode);

        // Stale reads are served locally by the follower without a redirect.
        await cluster.WaitUntilAsync(() => cluster.Host(follower).ReadLocal("color"u8.ToArray()) is not null, "follower to apply");
        var stale = await http.GetAsync("/kv/color?stale=true");
        Assert.Equal(HttpStatusCode.OK, stale.StatusCode);
        Assert.Equal("blue", await stale.Content.ReadAsStringAsync());

        var status = await following.GetStringAsync("/status");
        Assert.Contains("\"role\":", status);
    }

    [Fact]
    public async Task Http_retries_with_the_same_client_id_and_seq_apply_once()
    {
        await using var cluster = await NodeCluster.StartAsync(3);
        int leader = await cluster.WaitForLeaderAsync();
        using var http = cluster.Http(leader);

        async Task Put(string value, int seq)
        {
            var request = new HttpRequestMessage(HttpMethod.Put, "/kv/x") { Content = new StringContent(value) };
            request.Headers.Add("X-Client-Id", "42");
            request.Headers.Add("X-Seq", seq.ToString());
            Assert.Equal(HttpStatusCode.NoContent, (await http.SendAsync(request)).StatusCode);
        }

        await Put("first", 1);
        await Put("second", 2);
        await Put("first", 1); // a duplicate delivery of request 1
        Assert.Equal("second", await http.GetStringAsync("/kv/x"));
    }

    [Fact]
    public async Task The_cluster_survives_losing_its_leader()
    {
        await using var cluster = await NodeCluster.StartAsync(3);
        using var client = cluster.Client();
        await client.PutAsync("before", "1");

        int leader = await cluster.WaitForLeaderAsync();
        long oldTerm = cluster.Status(leader).Raft.Term;
        await cluster.StopNodeAsync(leader);

        await client.PutAsync("after", "2"); // retries until the remaining two elect a leader
        int next = await cluster.WaitForLeaderAsync();
        Assert.NotEqual(leader, next);
        Assert.True(cluster.Status(next).Raft.Term > oldTerm);
        Assert.Equal("1", await client.GetAsync("before"));

        await cluster.StartNodeAsync(leader); // the old leader rejoins as a follower and catches up
        await cluster.WaitUntilAsync(() => cluster.Host(leader).ReadLocal("after"u8.ToArray()) is not null, "old leader to catch up");
        Assert.Equal(Role.Follower, cluster.Status(leader).Raft.Role);
    }

    [Fact]
    public async Task A_full_cluster_restart_keeps_data_terms_and_log()
    {
        await using var cluster = await NodeCluster.StartAsync(3);
        long term;
        using (var client = cluster.Client())
        {
            for (int i = 0; i < 20; i++) await client.PutAsync($"k{i}", $"v{i}");
            term = cluster.Status(await cluster.WaitForLeaderAsync()).Raft.Term;
        }

        foreach (int id in cluster.Ids) await cluster.StopNodeAsync(id);
        foreach (int id in cluster.Ids) await cluster.StartNodeAsync(id);

        int leader = await cluster.WaitForLeaderAsync();
        Assert.True(cluster.Status(leader).Raft.Term > term); // terms were persisted, never reused
        using var after = cluster.Client();
        for (int i = 0; i < 20; i++) Assert.Equal($"v{i}", await after.GetAsync($"k{i}"));
    }

    [Fact]
    public async Task Concurrent_clients_all_get_their_writes_committed()
    {
        await using var cluster = await NodeCluster.StartAsync(3);
        await cluster.WaitForLeaderAsync();
        var tasks = Enumerable.Range(0, 8).Select(async c =>
        {
            using var client = cluster.Client();
            await Task.WhenAll(Enumerable.Range(0, 25).Select(i => client.PutAsync($"c{c}-{i}", $"{i}")));
        });
        await Task.WhenAll(tasks);

        using var reader = cluster.Client();
        for (int c = 0; c < 8; c++)
            for (int i = 0; i < 25; i += 6)
                Assert.Equal($"{i}", await reader.GetAsync($"c{c}-{i}"));
    }

    [Fact]
    public async Task The_cli_talks_to_the_cluster()
    {
        await using var cluster = await NodeCluster.StartAsync(3);
        await cluster.WaitForLeaderAsync();
        string endpoints = string.Join(',', cluster.Peers.Select(p => p.Grpc));

        var put = await RunCli($"--endpoints {endpoints} put greeting hello");
        Assert.Equal(0, put.ExitCode);
        Assert.StartsWith("OK", put.Output);

        var get = await RunCli($"--endpoints {endpoints} get greeting");
        Assert.Equal((0, "hello"), (get.ExitCode, get.Output.Trim()));

        var missing = await RunCli($"--endpoints {endpoints} get nope");
        Assert.Equal(1, missing.ExitCode);

        var status = await RunCli($"--endpoints {endpoints} status");
        Assert.Equal(0, status.ExitCode);
        Assert.Contains("Leader", status.Output);
    }

    private static async Task<(int ExitCode, string Output)> RunCli(string arguments)
    {
        string baseDir = AppContext.BaseDirectory.TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar);
        string tfm = Path.GetFileName(baseDir);
        string configuration = Path.GetFileName(Path.GetDirectoryName(baseDir)!);
        string repo = Path.GetFullPath(Path.Combine(baseDir, "..", "..", "..", "..", ".."));
        string dll = Path.Combine(repo, "src", "Kv.Cli", "bin", configuration, tfm, "keel.dll");
        Assert.True(File.Exists(dll), $"CLI not built at {dll}");

        string host = Environment.GetEnvironmentVariable("DOTNET_HOST_PATH") is { Length: > 0 } h && File.Exists(h) ? h : "dotnet";
        var psi = new ProcessStartInfo(host, $"\"{dll}\" {arguments}") { RedirectStandardOutput = true, RedirectStandardError = true };
        using var process = Process.Start(psi)!;
        var stdout = process.StandardOutput.ReadToEndAsync();
        var stderr = process.StandardError.ReadToEndAsync();
        await process.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(60));
        return (process.ExitCode, await stdout + await stderr);
    }
}
