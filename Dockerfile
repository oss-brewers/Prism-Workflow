# Build from this folder, with Prism Gateway's packages as a named build context until they are published
# (nuget.config reads them from ../Prism-Gateway/build/local-feed; run build/gateway-feed.ps1 first):
#   docker build --build-context gateway-feed=../Prism-Gateway/build/local-feed -t prism-workflow .
FROM mcr.microsoft.com/dotnet/sdk:11.0 AS build
WORKDIR /src

COPY --from=gateway-feed . /Prism-Gateway/build/local-feed/
COPY . .
RUN dotnet restore src/Prism.Workflows.Service/Prism.Workflows.Service.csproj
RUN dotnet publish src/Prism.Workflows.Service/Prism.Workflows.Service.csproj \
    --configuration Release \
    --no-restore \
    --output /app/publish \
    /p:UseAppHost=false

FROM mcr.microsoft.com/dotnet/aspnet:11.0 AS runtime
WORKDIR /app

ENV ASPNETCORE_HTTP_PORTS=8080 \
    DOTNET_EnableDiagnostics=0
EXPOSE 8080

COPY --from=build /app/publish .
ENTRYPOINT ["dotnet", "Prism.Workflows.Service.dll"]