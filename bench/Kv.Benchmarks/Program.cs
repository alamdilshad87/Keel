using BenchmarkDotNet.Running;

// dotnet run -c Release --project bench/Kv.Benchmarks -- --filter '*'
// dotnet run -c Release --project bench/Kv.Benchmarks -- --filter '*Storage*' --job short
BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run(args);

public partial class Program;
