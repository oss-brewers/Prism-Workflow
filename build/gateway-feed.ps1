<#
.SYNOPSIS
    Packs Prism Gateway into ../Prism-Gateway/build/local-feed, the feed nuget.config names for PrismAI.Gateway.*.
.DESCRIPTION
    Prism AI Workflow takes Prism Gateway as packages, not as project references (FL-6 of the change plan). Until the
    gateway is published, run this once on a clean clone, and again after the gateway changes, before restoring.
    A package already in the NuGet cache with the same version is not replaced: clear it with
    `dotnet nuget locals global-packages --clear` (or delete its folder) after repacking the same version.
.EXAMPLE
    ./build/gateway-feed.ps1
#>
[CmdletBinding()]
param()

$ErrorActionPreference = 'Stop'
$gateway = Join-Path $PSScriptRoot '../../Prism-Gateway'
$script = Join-Path $gateway 'build.ps1'
if (-not (Test-Path $script)) { throw "Prism Gateway is not at $gateway." }

& $script pack-local
if ($LASTEXITCODE -ne 0) { throw "Packing Prism Gateway failed with exit code $LASTEXITCODE." }

Get-ChildItem (Join-Path $gateway 'build/local-feed') -Filter 'PrismAI.Gateway*.nupkg' | ForEach-Object { Write-Host "  $($_.Name)" }
