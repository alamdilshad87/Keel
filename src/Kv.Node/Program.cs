// A Keel node. Cluster membership comes from configuration (appsettings.json, env vars, args):
//   dotnet run --project src/Kv.Node -- --Node:Id=1 --Node:DataDir=data/n1
using Kv.Node;

var app = NodeApp.Build(args);
app.Run();
