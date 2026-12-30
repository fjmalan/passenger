using Passenger.Core;

namespace Passenger.App.Database;

public sealed partial class AthenaEngine
{
    internal override StoreClient Store => StoreClient.Athena;

    internal static string Region(string connection) => DatabaseKinds.Value(connection, "Region") ?? "us-east-1";

    internal static string Catalog(string connection) => DatabaseKinds.Value(connection, "Catalog") ?? "AwsDataCatalog";

    internal static string Workgroup(string connection) => DatabaseKinds.Value(connection, "WorkGroup") ?? "primary";

    public override (string Host, int Port) Endpoint(string connection) => ($"athena.{Region(connection)}.amazonaws.com", Port);

    public override string DatabaseOf(string connection) => DatabaseKinds.Value(connection, "Database") ?? "default";

    public override string InDatabase(string connection, string database) => DatabaseKinds.With(connection, "Database", database);

    public override string? OwnProfile(string connection) =>
        DatabaseKinds.Value(connection, "Profile") ?? (DatabaseKinds.Value(connection, "AccessKey") is null ? string.Empty : null);

    public override ConnectionFields FieldsOf(string connection) => new(Region(connection), Database: DatabaseOf(connection),
        User: DatabaseKinds.Value(connection, "Profile", "AccessKey"), Password: DatabaseKinds.Value(connection, "SecretKey"));

    public override string Written(string baseline, ConnectionFields typed, string? was)
    {
        string user = typed.User?.Trim() ?? string.Empty;
        bool key = !string.IsNullOrEmpty(typed.Password);
        return DatabaseKinds.Written(baseline, ("Region", typed.Host?.Trim() ?? string.Empty), ("Database", typed.Database?.Trim() ?? string.Empty),
            ("Profile", key ? string.Empty : user), ("AccessKey", key ? user : string.Empty), ("SecretKey", typed.Password ?? string.Empty));
    }

    public override Words? WhyNotWritten(string? host, string? database) => null;

    public override string TitleOf(string written) => DatabaseWords.NamedAt(DatabaseOf(written), Endpoint(written).Host).Shown;

    public override bool ReachedByAccount => true;

    public override Words HostLabel => DatabaseWords.RegionLabel;

    public override Words HostPlaceholder => Words.Verbatim("us-east-1");

    public override Words DatabasePlaceholder => Words.Verbatim("default");

    public override Words UserLabel => DatabaseWords.ProfileOrAccessKeyLabel;

    public override Words PasswordLabel => DatabaseWords.SecretKeyLabel;

    internal override IReadOnlyList<(string Key, Words Label, Words Placeholder)> Settings =>
    [
        ("WorkGroup", DatabaseWords.AthenaWorkgroup, Words.Verbatim("primary")),
        ("Catalog", DatabaseWords.AthenaCatalog, Words.Verbatim("AwsDataCatalog")),
        ("OutputLocation", DatabaseWords.AthenaOutput, DatabaseWords.AthenaOutputHint),
    ];

    /// <summary>A results location may include an S3 URI, so read these before discovery sets aside URLs.</summary>
    internal override (int Rank, string Connection)? Recognized(string value, IReadOnlyList<string> packages)
    {
        if (!value.Contains("Region", StringComparison.OrdinalIgnoreCase) || !value.Contains('='))
        {
            return null;
        }
        try
        {
            FoundConnection found = new(value, Builder(value), packages);
            return found.Has("Region") && (found.Has("WorkGroup") && found.Has("Catalog", "OutputLocation")
                || found.Reads("AWSSDK.Athena") && found.Has("WorkGroup", "OutputLocation", "Catalog", "Database") && !found.Has("Host", "Server", "ServiceURL"))
                ? (3, value) : null;
        }
        catch (ArgumentException)
        {
            return null;
        }
    }
}
