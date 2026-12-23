using Prism.Workflows.Api;
using Prism.Workflows.Dsl.Hosting;
using Prism.Workflows.Service.ControlPlane;
using Prism.Workflows.Core;
using Prism.Workflows.Service;
using Prism.Workflows.Service.Workflows.ExampleOrder;
using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

WebApplicationBuilder builder = WebApplication.CreateBuilder(args);

builder.Services.AddProblemDetails();

builder.Services
    .AddPrism(builder.Configuration)
    // The worked example of the audit hook. It is the only workflow this host ships; a real
    // deployment registers its own definitions here the same way.
    .AddWorkflow<ExampleOrderWorkflow>()

    // Makes the DSL routes usable before any document exists — which is the state a host is in while
    // someone is writing their first one. Documents are added with AddDslWorkflow(path) or
    // AddDslWorkflowsFromDirectory(...) alongside the compiled registrations above.
    .UseDsl();

// Audit records live in the configured database, with everything else the host writes (plan FL-8):
// the store package registered by AddPrism supplies IAuditRecordStore. No file of its own.

WebApplication app = builder.Build();

app.UseExceptionHandler();
app.UseStatusCodePages();

app.UseStaticFiles();
app.UseRouting();

// The routes need the host's authorisation policy, named in configuration. A development host with
// none configured maps them anonymously and lets X-Tenant-Id choose the tenant; anywhere else, a
// missing policy stops the host at start-up rather than exposing every tenant's instances.
string? apiPolicy = builder.Configuration["Prism:Workflow:Api:AuthorizationPolicy"];
bool anonymous = apiPolicy is null
    && (app.Environment.IsDevelopment() || builder.Configuration.GetValue("Prism:Workflow:Api:AllowAnonymous", false));
app.MapWorkflowApi(WorkflowApiGroups.All, apiPolicy, api =>
{
    api.AllowAnonymous = anonymous;
    api.AllowTenantHeader = anonymous || builder.Configuration.GetValue("Prism:Workflow:Api:AllowTenantHeader", false);
});
app.MapDslApi();
app.MapControlPlane("/control");
app.MapGet("/health/live", () => Results.Ok(new { status = "live" }));
app.MapGet("/health/ready", () => Results.Ok(new { status = "ready" }));

app.Run();

/// <summary>Exposed so integration tests can drive the real host through WebApplicationFactory.</summary>
public partial class Program;
