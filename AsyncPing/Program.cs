using System.Collections.Concurrent;
using System.Net;
using System.Net.NetworkInformation;

namespace AsyncPing;

class Program {
    private static int parallelLimit = 8;
    private static int pingTimeout = 2000;
    private static bool continuousMode = true;

    private static ConcurrentDictionary<string, List<long>> latencyHistory = new();

    private static async Task Main() {
        Console.Title = "Async Network Ping Monitor";
        start:
        Console.WriteLine("Async Network Ping Monitor - v1.0.0\n");

        var ips = LoadIPs();

        if (ips.Count == 0) {
            Console.WriteLine("No IPs provided.");
            Console.ReadKey();
            Console.Clear();
            goto start;
        }

        UpdateConsoleTitle("Async Network Ping Monitor - Resolving Hostnames");
        var hosts = await ResolveHostnames(ips);

        UpdateConsoleTitle("Async Network Ping Monitor - Monitoring");
        if (continuousMode)
            await ContinuousMonitor(hosts);
        else
            await OneShotScan(hosts);
    }

    private static void UpdateConsoleTitle(string title) => Console.Title = title;

    private static List<string> LoadIPs() {
        var file = Path.Combine(AppContext.BaseDirectory, "ips.txt");

        if (File.Exists(file)) {
            var content = File.ReadAllText(file);
            return ParseIPs(content);
        }

        CheckForAndCreateExampleIpsTxtFile();
        Console.WriteLine("ips.txt not found. An example ips.txt file was created.\nEnter IPs separated by comma or semicolon:");

        var input = Console.ReadLine() ?? "";
        return ParseIPs(input);
    }

    private static List<string> ParseIPs(string input) {
        return input.Split([ ',', ';', '\n', '\r' ],
                StringSplitOptions.RemoveEmptyEntries)
            .Select(x => x.Trim())
            .Distinct()
            .ToList();
    }

    private static async Task<Dictionary<string, string>> ResolveHostnames(List<string> ips) {
        var result = new Dictionary<string, string>();

        Console.WriteLine("Resolving hostnames...");

        foreach (var ip in ips) {
            try {
                var entry = await Dns.GetHostEntryAsync(ip);
                result[ip] = entry.HostName;
            }
            catch {
                result[ip] = "-";
            }
        }

        return result;
    }

    private static async Task OneShotScan(Dictionary<string, string> hosts) {
        var results = new ConcurrentBag<Row>();
        var semaphore = new SemaphoreSlim(parallelLimit);

        int total = hosts.Count;
        int completed = 0;

        var tasks = hosts.Select(async h => {
            await semaphore.WaitAsync();

            var row = await PingHost(h.Key, h.Value);
            results.Add(row);

            Interlocked.Increment(ref completed);
            Console.Write($"\rProgress: {completed}/{total}");

            semaphore.Release();
        });

        await Task.WhenAll(tasks);

        Console.WriteLine();
        PrintTable(results.ToList());
    }

    private static async Task ContinuousMonitor(Dictionary<string, string> hosts) {
        Console.Clear();

        while (true) {
            var rows = new List<Row>();

            var semaphore = new SemaphoreSlim(parallelLimit);

            var tasks = hosts.Select(async h => {
                await semaphore.WaitAsync();
                var r = await PingHost(h.Key, h.Value);
                lock (rows) rows.Add(r);
                semaphore.Release();
            });

            await Task.WhenAll(tasks);

            DrawLiveTable(rows);

            await Task.Delay(2000);
        }
    }

    private static async Task<Row> PingHost(string ip, string hostname) {
        using Ping ping = new();

        try {
            var reply = await ping.SendPingAsync(ip, pingTimeout);

            if (reply.Status == IPStatus.Success) {
                long latency = reply.RoundtripTime;

                var history = latencyHistory.GetOrAdd(ip, _ => []);
                history.Add(latency);

                if (history.Count > 20)
                    history.RemoveAt(0);

                var outlier = DetectOutlier(history, latency);

                return new Row {
                    IP = ip,
                    Host = hostname,
                    Status = "Online",
                    Latency = latency,
                    Outlier = outlier
                };
            }

            return new Row {
                IP = ip,
                Host = hostname,
                Status = reply.Status.ToString(),
                Latency = -1
            };
        }
        catch {
            return new Row {
                IP = ip,
                Host = hostname,
                Status = "Error",
                Latency = -1
            };
        }
    }

    private static string DetectOutlier(List<long> history, long current) {
        if (history.Count < 5)
            return "-";

        var avg = history.Average();

        if (current > avg * 2)
            return current + " ms";

        return "-";
    }

    private static void DrawLiveTable(List<Row> rows) {
        Console.SetCursorPosition(0, 0);

        PrintTable(rows);
    }

    private static void PrintTable(List<Row> rows) {
        Console.WriteLine("IP Address       Hostname                                   Status      Latency     Outlier");
        Console.WriteLine("-------------------------------------------------------------------------------------------");

        foreach (var r in rows.OrderBy(x => x.IP)) {
            WriteStatusColor(r.Status);

            Console.WriteLine(
                $"{r.IP,-16} {r.Host,-42} {r.Status,-11} {(r.Latency >= 0 ? r.Latency + " ms" : ""),-11} {r.Outlier}"
            );

            Console.ResetColor();
        }
    }

    private static void WriteStatusColor(string status) {
        if (status == "Online")
            Console.ForegroundColor = ConsoleColor.Green;
        else if (status == "Offline" || status == "TimedOut")
            Console.ForegroundColor = ConsoleColor.Red;
        else
            Console.ForegroundColor = ConsoleColor.Yellow;
    }

    private static void CheckForAndCreateExampleIpsTxtFile() {
        var exampleFile = Path.Combine(AppContext.BaseDirectory, "ips-example.txt");
        var ipsFile = Path.Combine(AppContext.BaseDirectory, "ips.txt");

        if (!File.Exists(ipsFile) && !File.Exists(exampleFile)) {
            var fs = File.Create(exampleFile);
            using var sw = new StreamWriter(fs);
            var content = @"# --- Example IPs for AsyncPing ---
# This file is used to specify the IP addresses you want to monitor with AsyncPing.
# You can add comments using the '#' symbol. Lines starting with '#' will be ignored.
#
# You can list IP addresses here, separated by commas, semicolons, or new lines.
# Example:
#
192.168.1.30,192.168.1.46,192.168.1.25
192.168.1.33;192.168.1.212;192.168.1.97
192.168.101
192.168.143
192.168.100
#
# Make sure you save the file as 'ips.txt' and place in the same directory as the 'AsyncPing.exe' program.";
            sw.Write(content);
        }
    }
}

class Row {
    public string IP { get; set; }
    public string Host { get; set; }
    public string Status { get; set; }
    public long Latency { get; set; }
    public string Outlier { get; set; }
}