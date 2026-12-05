using System.Security.Claims;
using Microsoft.AspNetCore.Components;
using Microsoft.AspNetCore.Components.Authorization;
using MudBlazor;
using Npgsql;
using XsBigData.Contracts.Control;
using XsBigData.Migrator.Control;
using XsBigData.Migrator.Security;

namespace XsBigData.Migrator.Web.Components;

public abstract class ConsolePageBase : ComponentBase, IDisposable
{
    private readonly CancellationTokenSource lifetime = new();
    private ClaimsPrincipal user = new();
    private int loadVersion;

    [CascadingParameter] private Task<AuthenticationState> AuthenticationStateTask { get; set; } = default!;
    [Inject] protected NavigationManager Navigation { get; set; } = default!;
    [Inject] protected ISnackbar Snackbar { get; set; } = default!;
    [Inject] private ControlAccounts Accounts { get; set; } = default!;
    [Inject] private ILogger<ConsolePageBase> Logger { get; set; } = default!;

    protected CancellationToken Ct { get; }
    protected bool IsOperator => user.IsInRole("operator");
    protected ActorContext Actor => BrowserSession.Actor(user);
    protected bool Loading { get; private set; }
    protected string? LoadError { get; private set; }

    protected ConsolePageBase() => Ct = lifetime.Token;

    protected override async Task OnInitializedAsync() =>
        user = (await AuthenticationStateTask).User;

    protected async Task LoadAsync<T>(Func<Task<T>> read, Action<T> apply)
    {
        var version = ++loadVersion;
        Loading = true;
        LoadError = null;
        try
        {
            await RunAsync(async () =>
            {
                // HTTP requests revalidate the cookie. Circuit reads must also recheck the session.
                if (RendererInfo.IsInteractive && user.Identity?.IsAuthenticated == true)
                {
                    var actor = Actor;
                    if (!await Accounts.IsCurrentAsync(actor.UserId!.Value, IsOperator ? "operator" : "viewer",
                        actor.SessionVersion!.Value, Ct))
                    {
                        throw new ControlException(ControlErrors.Forbidden, "会话已失效，请重新登录");
                    }
                }

                var result = await read();
                if (version == loadVersion && !Ct.IsCancellationRequested)
                {
                    apply(result);
                }
            }, onError: message =>
            {
                if (version == loadVersion)
                {
                    LoadError = message;
                }
            });
        }
        finally
        {
            if (version == loadVersion)
            {
                Loading = false;
            }
        }
    }

    protected async Task RunAsync(Func<Task> action, Func<Task>? reloadOnConflict = null, Action<string>? onError = null)
    {
        if (Ct.IsCancellationRequested)
        {
            return;
        }

        try
        {
            await action();
        }
        catch (OperationCanceledException) when (Ct.IsCancellationRequested)
        {
        }
        catch (ControlException ex) when (ex.Code == ControlErrors.Forbidden)
        {
            Navigation.NavigateTo("/login", forceLoad: true);
        }
        catch (ControlException ex)
        {
            var message = ex.Code == ControlErrors.Unavailable
                ? WebEndpoints.DatabaseUnavailable
                : ConsoleText.Error(ex.Message, IsOperator);
            Report(message, ex.Code == ControlErrors.Conflict ? Severity.Warning : Severity.Error, onError);
            if (ex.Code == ControlErrors.Conflict && reloadOnConflict is not null && !Ct.IsCancellationRequested)
            {
                await reloadOnConflict();
            }
        }
        catch (NpgsqlException ex)
        {
            Logger.LogRedactedError(ex, "控制台访问控制库失败");
            Report(WebEndpoints.DatabaseUnavailable, Severity.Error, onError);
        }
        catch (NavigationException)
        {
            throw;
        }
        catch (Exception ex)
        {
            Logger.LogRedactedError(ex, "控制台操作失败");
            Report("操作未完成，请重试。", Severity.Error, onError);
        }
    }

    private void Report(string message, Severity severity, Action<string>? onError)
    {
        if (Ct.IsCancellationRequested)
        {
            return;
        }

        if (onError is null)
        {
            Snackbar.Add(message, severity);
        }
        else
        {
            onError(message);
        }
    }

    public void Dispose()
    {
        lifetime.Cancel();
        lifetime.Dispose();
        GC.SuppressFinalize(this);
    }
}
