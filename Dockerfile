# Keel node image. Build context: the repository root.
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src

# Restore first (cached unless project files change).
COPY global.json Directory.Build.props Directory.Packages.props ./
COPY src/Kv.Storage/Kv.Storage.csproj src/Kv.Storage/
COPY src/Kv.Raft/Kv.Raft.csproj src/Kv.Raft/
COPY src/Kv.Client/Kv.Client.csproj src/Kv.Client/
COPY src/Kv.Node/Kv.Node.csproj src/Kv.Node/
RUN dotnet restore src/Kv.Node/Kv.Node.csproj

COPY src/Kv.Storage/ src/Kv.Storage/
COPY src/Kv.Raft/ src/Kv.Raft/
COPY src/Kv.Client/ src/Kv.Client/
COPY src/Kv.Node/ src/Kv.Node/
RUN dotnet publish src/Kv.Node/Kv.Node.csproj -c Release -o /app --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:10.0
WORKDIR /app
COPY --from=build /app .
# Raft log, hard state, snapshot and KV data live here.
VOLUME /data
# Ports come from the node's own cluster entry; clear the base image's default :8080 binding.
ENV Node__DataDir=/data \
    Node__ListenOnAllInterfaces=true \
    ASPNETCORE_HTTP_PORTS=
ENTRYPOINT ["dotnet", "Kv.Node.dll"]
