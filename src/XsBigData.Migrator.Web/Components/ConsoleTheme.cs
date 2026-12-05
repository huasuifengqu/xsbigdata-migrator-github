using MudBlazor;

namespace XsBigData.Migrator.Web.Components;

internal static class ConsoleTheme
{
    public static MudTheme Instance { get; } = new()
    {
        PaletteLight = new PaletteLight
        {
            Primary = "#245D96",
            Background = "#F4F7FA",
            DrawerBackground = "#FFFFFF",
            AppbarBackground = "#FFFFFF",
            AppbarText = "#18283A",
            Info = "#245D96",
            Success = "#187045",
            Warning = "#935300",
            Error = "#A12638",
            TextPrimary = "#18283A",
            TextSecondary = "#4E6073",
        },
        LayoutProperties = new LayoutProperties
        {
            DefaultBorderRadius = "8px",
        },
    };
}
