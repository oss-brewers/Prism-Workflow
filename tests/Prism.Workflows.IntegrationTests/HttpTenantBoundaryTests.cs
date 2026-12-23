using System.Net;
using System.Net.Http.Json;
using System.Security.Claims;
using System.Text.Encodings.Web;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Api;
using Prism.Workflows.Core;
using FluentAssertions;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Xunit;

namespace Prism.Workflows.IntegrationTests;

/// <summary>
/// The HTTP boundary of plan FL-9 and FL-10 (W3.3, W3.4): the tenant comes from the claim, every route
/// that takes an identifier checks it, the routes need the host's policy, and groups map separately.
/// </summary>
public sealed class HttpTenantBoundaryTests : IAsyncLifetime
{
    private TenantHost _host = null!;
    private string _instanceOfT2 = null!;
    private string _approvalOfT2 = null!;

    public async Task InitializeAsync()
    {
        _host = await TenantHost.StartAsync(WorkflowApiGroups.All);

        IInstanceStore instances = _host.Resolve<IInstanceStore>();
        WorkflowInstance instance = await instances.CreateAsync(new CreateInstanceRequest
        {
            InstanceId = "inst-t2", TenantId = "t2", WorkflowName = "wf", WorkflowVersion = "1.0.0"
        }, default);
        await instances.UpdateAsync(instance.InstanceId, m => m.Status = InstanceStatus.AwaitingApproval, default);
        _instanceOfT2 = instance.InstanceId;

        ApprovalRequest approval = await _host.Resolve<IApprovalStore>().CreateAsync(new ApprovalRequest
        {
            ApprovalId = "apr-t2", InstanceId = _instanceOfT2, TenantId = "t2", ExecutorId = "pay",
            CreatedAt = DateTimeOffset.UtcNow, ExpiresAt = DateTimeOffset.UtcNow.AddHours(1)
        }, default);
        _approvalOfT2 = approval.ApprovalId;
    }

    public async Task DisposeAsync() => await _host.DisposeAsync();

    public static TheoryData<string, string> RoutesThatTakeAnIdentifier => new()
    {
        { "GET", "/instances/{id}" },
        { "GET", "/workflows/wf/instances/{id}/state" },
        { "GET", "/instances/{id}/logs" },
        { "GET", "/instances/{id}/checkpoints" },
        { "GET", "/instances/{id}/events/history" },
        { "GET", "/instances/{id}/events" },
        { "GET", "/instances/{id}/graph" },
        { "GET", "/v2/workflows/wf/instances/{id}/events" },
        { "GET", "/instances/{id}/requests" },
        { "GET", "/instances/{id}/approvals" },
        { "POST", "/instances/{id}/cancel" },
        { "POST", "/instances/{id}/rerun" },
        { "POST", "/instances/{id}/retry" },
        { "POST", "/instances/{id}/suspend" },
        { "POST", "/instances/{id}/resume" },
        { "POST", "/instances/{id}/requests/q1/response" },
        { "GET", "/approvals/{approval}" },
        { "POST", "/approvals/{approval}/decision" },
        { "DELETE", "/instances/{id}" }
    };

    [Theory]
    [MemberData(nameof(RoutesThatTakeAnIdentifier))]
    public async Task Every_route_answers_another_tenants_identifier_as_it_answers_an_unknown_one(string method, string template)
    {
        // Every permission a route may ask for, so that what is checked is the tenant and nothing else.
        string[] roles = ["prism.workflow.erase", "prism.workflow.approve"];
        HttpResponseMessage other = await _host.SendAsync(method, Fill(template, _instanceOfT2, _approvalOfT2), user: "alice", tenant: "t1", roles: roles);
        HttpResponseMessage unknown = await _host.SendAsync(method, Fill(template, "inst-missing", "apr-missing"), user: "alice", tenant: "t1", roles: roles);

        other.StatusCode.Should().Be(HttpStatusCode.NotFound, $"{method} {template} with a claim of t1 and an identifier of t2");
        unknown.StatusCode.Should().Be(other.StatusCode, "the answer must not differ from that for an unknown identifier");

        WorkflowInstance stored = (await _host.Resolve<IInstanceStore>().GetAsync(_instanceOfT2, default))!;
        stored.Status.Should().Be(InstanceStatus.AwaitingApproval, "nothing of t2 changed");
        (await _host.Resolve<IApprovalStore>().GetAsync(_approvalOfT2, default))!.State.Should().Be(ApprovalState.Pending);
    }

    [Fact]
    public async Task The_owner_reads_its_own_instance()
    {
        (await _host.SendAsync("GET", $"/instances/{_instanceOfT2}", user: "bob", tenant: "t2"))
            .StatusCode.Should().Be(HttpStatusCode.OK);
    }

    [Fact]
    public async Task A_header_cannot_override_a_claim()
    {
        HttpResponseMessage response = await _host.SendAsync("GET", $"/instances/{_instanceOfT2}", user: "alice", tenant: "t1",
            headers: new() { ["X-Tenant-Id"] = "t2" });

        response.StatusCode.Should().Be(HttpStatusCode.NotFound);
    }

    [Fact]
    public async Task An_unauthenticated_caller_is_refused_by_the_hosts_policy()
    {
        (await _host.SendAsync("GET", "/approvals", user: null, tenant: null))
            .StatusCode.Should().Be(HttpStatusCode.Unauthorized);
    }

    [Fact]
    public async Task Erasing_needs_its_permission()
    {
        HttpResponseMessage without = await _host.SendAsync("DELETE", $"/instances/{_instanceOfT2}", user: "bob", tenant: "t2");
        HttpResponseMessage with = await _host.SendAsync("DELETE", $"/instances/{_instanceOfT2}", user: "bob", tenant: "t2",
            roles: ["prism.workflow.erase"]);

        without.StatusCode.Should().Be(HttpStatusCode.Forbidden);
        with.StatusCode.Should().Be(HttpStatusCode.OK);
        (await _host.Resolve<IInstanceStore>().GetAsync(_instanceOfT2, default)).Should().BeNull();
    }

    [Fact]
    public async Task Mapping_with_no_policy_is_refused_outside_development()
    {
        Func<Task> act = async () => await TenantHost.StartAsync(WorkflowApiGroups.All, policy: null);

        await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("*authorisation policy*");
    }

    [Theory]
    [InlineData(WorkflowApiGroups.Approvals, "/approvals", "/instances")]
    [InlineData(WorkflowApiGroups.Instances, "/instances", "/approvals")]
    [InlineData(WorkflowApiGroups.Diagnostics, "/diagnostics/metrics", "/workflows")]
    public async Task Each_group_alone_maps_its_routes_and_no_other(WorkflowApiGroups group, string mapped, string notMapped)
    {
        await using TenantHost host = await TenantHost.StartAsync(group);

        (await host.SendAsync("GET", mapped, user: "alice", tenant: "t1")).StatusCode.Should().Be(HttpStatusCode.OK);
        (await host.SendAsync("GET", notMapped, user: "alice", tenant: "t1")).StatusCode.Should().Be(HttpStatusCode.NotFound);
    }

    private static string Fill(string template, string instanceId, string approvalId)
        => template.Replace("{id}", instanceId, StringComparison.Ordinal).Replace("{approval}", approvalId, StringComparison.Ordinal);
}

/// <summary>The library on a test server, behind a policy that needs an authenticated caller.</summary>
internal sealed class TenantHost : IAsyncDisposable
{
    public const string Policy = "workflow-callers";

    private readonly WebApplication _app;

    private TenantHost(WebApplication app)
    {
        _app = app;
        Client = app.GetTestClient();
    }

    public HttpClient Client { get; }

    public T Resolve<T>() where T : notnull => _app.Services.GetRequiredService<T>();

    public static async Task<TenantHost> StartAsync(WorkflowApiGroups groups, string? policy = Policy)
    {
        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.WebHost.UseTestServer();
        builder.Logging.ClearProviders();

        builder.Services.AddWorkflowHost(builder.Configuration);
        builder.Services.AddAuthentication(HeaderAuthentication.Scheme)
            .AddScheme<AuthenticationSchemeOptions, HeaderAuthentication>(HeaderAuthentication.Scheme, null);
        builder.Services.AddAuthorization(options => options.AddPolicy(Policy, p => p.RequireAuthenticatedUser()));

        WebApplication app = builder.Build();
        try
        {
            app.UseAuthentication();
            app.UseAuthorization();
            app.MapWorkflowApi(groups, policy);
            await app.StartAsync();
            return new TenantHost(app);
        }
        catch
        {
            await app.DisposeAsync();
            throw;
        }
    }

    public async Task<HttpResponseMessage> SendAsync(
        string method, string path, string? user, string? tenant, string[]? roles = null, Dictionary<string, string>? headers = null)
    {
        using var request = new HttpRequestMessage(new HttpMethod(method), path);
        if (user is not null)
        {
            request.Headers.Add(HeaderAuthentication.UserHeader, user);
        }

        if (tenant is not null)
        {
            request.Headers.Add(HeaderAuthentication.TenantHeader, tenant);
        }

        foreach (string role in roles ?? [])
        {
            request.Headers.Add(HeaderAuthentication.RoleHeader, role);
        }

        foreach ((string name, string value) in headers ?? [])
        {
            request.Headers.Add(name, value);
        }

        if (method == "POST")
        {
            request.Content = JsonContent.Create(new { decision = "approve", response = new { ok = true } });
        }

        return await Client.SendAsync(request);
    }

    public async ValueTask DisposeAsync()
    {
        await _app.StopAsync();
        await _app.DisposeAsync();
    }
}

/// <summary>A test authentication scheme: the caller, its tenant claim and its roles come from headers.</summary>
internal sealed class HeaderAuthentication(
    IOptionsMonitor<AuthenticationSchemeOptions> options, ILoggerFactory logger, UrlEncoder encoder)
    : AuthenticationHandler<AuthenticationSchemeOptions>(options, logger, encoder)
{
    public const string Scheme = "test-headers";
    public const string UserHeader = "X-Test-User";
    public const string TenantHeader = "X-Test-Tenant-Claim";
    public const string RoleHeader = "X-Test-Role";

    protected override Task<AuthenticateResult> HandleAuthenticateAsync()
    {
        if (!Request.Headers.TryGetValue(UserHeader, out var user))
        {
            return Task.FromResult(AuthenticateResult.NoResult());
        }

        var claims = new List<Claim> { new(ClaimTypes.NameIdentifier, user.ToString()) };
        if (Request.Headers.TryGetValue(TenantHeader, out var tenant))
        {
            claims.Add(new Claim(WorkflowApiOptions.TenantClaim, tenant.ToString()));
        }

        claims.AddRange(Request.Headers[RoleHeader].Select(role => new Claim(ClaimTypes.Role, role!)));

        var principal = new ClaimsPrincipal(new ClaimsIdentity(claims, Scheme));
        return Task.FromResult(AuthenticateResult.Success(new AuthenticationTicket(principal, Scheme)));
    }
}
