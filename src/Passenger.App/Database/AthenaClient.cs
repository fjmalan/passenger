using System.Diagnostics;
using System.Globalization;
using Amazon.Athena;
using Amazon.Athena.Model;
using Amazon.Runtime;
using Passenger.App.Containers;

namespace Passenger.App.Database;

/// <summary>One Athena catalog per connection. Browsing metadata and completing SQL run no queries. A table tab reads
/// successive pages of one bounded query, so stepping back and forth neither scans again nor changes the order.</summary>
internal static class AthenaClient
{
    private const int MostRows = 10000;

    /// <summary>Test Connection checks the workgroup and catalog without submitting a billable query.</summary>
    internal static Task CheckAsync(DatabaseSource source, CancellationToken cancel) => WithClientAsync(source, cancel, async client =>
    {
        string name = AthenaEngine.Workgroup(source.ConnectionString);
        GetWorkGroupResponse read = await client.GetWorkGroupAsync(new GetWorkGroupRequest { WorkGroup = name }, cancel);
        if (read.WorkGroup.State == WorkGroupState.DISABLED)
        {
            throw new RefusedException(DatabaseWords.AthenaDisabled(name));
        }
        return await client.ListDatabasesAsync(new ListDatabasesRequest { WorkGroup = name, CatalogName = AthenaEngine.Catalog(source.ConnectionString), MaxResults = 1 }, cancel);
    });

    internal static Task<IReadOnlyList<string>> DatabasesAsync(DatabaseSource source, CancellationToken cancel) =>
        WithClientAsync<IReadOnlyList<string>>(source, cancel, async client =>
        {
            ListDatabasesRequest request = new() { WorkGroup = AthenaEngine.Workgroup(source.ConnectionString), CatalogName = AthenaEngine.Catalog(source.ConnectionString) };
            List<string> names = [];
            do
            {
                ListDatabasesResponse page = await client.ListDatabasesAsync(request, cancel);
                names.AddRange((page.DatabaseList ?? []).Select(d => d.Name));
                request.NextToken = page.NextToken;
            }
            while (!string.IsNullOrEmpty(request.NextToken));
            return [.. names.Order(StringComparer.Ordinal)];
        });

    internal static async Task<IReadOnlyList<(string Schema, IReadOnlyList<DatabaseObject> Objects)>> TablesAsync(DatabaseSource source, CancellationToken cancel) =>
        [(string.Empty, [.. (await MetadataAsync(source, cancel)).Select(t => new DatabaseObject(string.Empty, t.Name,
            t.TableType is "VIRTUAL_VIEW" or "VIEW" ? DatabaseObjectKind.View : DatabaseObjectKind.Table))])];

    internal static async Task<SqlCatalog> CatalogAsync(DatabaseSource source, CancellationToken cancel) =>
        new([.. (await MetadataAsync(source, cancel)).Select(t => new SqlTableInfo(string.Empty, t.Name, [.. Columns(t).Select(c => (c.Name, c.Type))]))]);

    private static Task<List<TableMetadata>> MetadataAsync(DatabaseSource source, CancellationToken cancel) =>
        WithClientAsync(source, cancel, async client =>
        {
            ListTableMetadataRequest request = new() { WorkGroup = AthenaEngine.Workgroup(source.ConnectionString), CatalogName = AthenaEngine.Catalog(source.ConnectionString), DatabaseName = source.Database };
            List<TableMetadata> tables = [];
            do
            {
                ListTableMetadataResponse page = await client.ListTableMetadataAsync(request, cancel);
                tables.AddRange(page.TableMetadataList ?? []);
                request.NextToken = page.NextToken;
            }
            while (!string.IsNullOrEmpty(request.NextToken));
            return tables.OrderBy(t => t.Name, StringComparer.Ordinal).ToList();
        });

    /// <summary>Partition columns are queryable too. They do not identify a row.</summary>
    private static IEnumerable<Column> Columns(TableMetadata table) =>
        (table.Columns ?? []).Concat(table.PartitionKeys ?? []).DistinctBy(c => c.Name, StringComparer.OrdinalIgnoreCase);

    internal static Task<DatabaseSchema> SchemaAsync(DatabaseSource source, DatabaseTable table, CancellationToken cancel) =>
        WithClientAsync(source, cancel, async client =>
        {
            GetTableMetadataResponse read = await client.GetTableMetadataAsync(new GetTableMetadataRequest
            {
                WorkGroup = AthenaEngine.Workgroup(source.ConnectionString), CatalogName = AthenaEngine.Catalog(source.ConnectionString), DatabaseName = source.Database, TableName = table.Name,
            }, cancel);
            return new DatabaseSchema(table, [.. Columns(read.TableMetadata).Select(c => new DatabaseColumn(c.Name, c.Type, true, false, false))], [], []);
        });

    internal static Task<DatabaseRows> PageAsync(DatabaseSource source, DatabaseSchema schema, int offset, CancellationToken cancel,
        DatabaseFilter? filter, (string Column, bool Descending)? sort) => WithClientAsync(source, cancel, async client =>
    {
        string table = DatabaseClient.Quote(source.Kind, schema.Table.Name);
        string query = FormattableString.Invariant($"SELECT * FROM {table} LIMIT {MostRows + 1}");
        QueryExecution execution = await ExecuteAsync(client, source, query, cancel);
        TableResult result = new(source, schema, new Results(execution));
        return await result.PageAsync(client, offset, cancel, filter, sort);
    });

    /// <summary>Held only by the tab's current page. Each read gets fresh credentials, never a client held past its use.</summary>
    private sealed class TableResult(DatabaseSource source, DatabaseSchema schema, Results result)
    {
        private Task<DatabaseRows> AnotherAsync(DatabaseSource now, int offset, CancellationToken cancel, DatabaseFilter? filter, (string Column, bool Descending)? sort) =>
            source.OpensAs(now) ? WithClientAsync(now, cancel, client => PageAsync(client, offset, cancel, filter, sort))
                : AthenaClient.PageAsync(now, schema, offset, cancel, filter, sort);

        internal async Task<DatabaseRows> PageAsync(IAmazonAthena client, int offset, CancellationToken cancel, DatabaseFilter? filter, (string Column, bool Descending)? sort)
        {
            bool local = filter is not null || sort is not null;
            int wanted = local ? MostRows : Math.Min(MostRows, offset + DatabaseClient.PageSize);
            await result.ReadAsync(client, wanted, cancel);
            string[] names = [.. schema.Columns.Select(c => c.Name)];
            int[] at = [.. names.Select(name => Array.FindIndex(result.Names, n => n.Equals(name, StringComparison.OrdinalIgnoreCase)))];
            object?[] Ordered(object?[] row) => [.. at.Select(i => i < 0 ? null : row[i])];
            IEnumerable<object?[]> rows = result.Rows.Take(MostRows);
            if (local)
            {
                DatabaseRows all = new(names, [.. rows.Select(Ordered)]);
                rows = all.Kept(filter, sort).Select(i => all.Rows[i]);
            }
            object?[][] page = [.. rows.Skip(offset).Take(DatabaseClient.PageSize + 1)];
            return new DatabaseRows(names, [.. page.Take(DatabaseClient.PageSize).Select(r => local ? r : Ordered(r))], page.Length > DatabaseClient.PageSize)
            {
                Schema = schema, Offset = offset, Types = [.. schema.Columns.Select(c => c.Type)], PageOfResult = AnotherAsync,
                About = result.Rows.Count > MostRows ? DatabaseClient.ReadOf(MostRows, null, DatabaseNouns.Row) : null,
                OrderedBy = sort is { } order && Array.IndexOf(names, order.Column) is >= 0 and int column ? (column, order.Descending) : null,
            };
        }
    }

    internal static Task RunAsync(DatabaseSource source, IReadOnlyList<string> runs, int limit, Action<SqlResult> told, CancellationToken cancel) =>
        WithClientAsync(source, cancel, async client =>
        {
            foreach (string run in runs)
            {
                long began = Stopwatch.GetTimestamp();
                try
                {
                    Results result = new(await ExecuteAsync(client, source, run, cancel));
                    await result.ReadAsync(client, limit, cancel);
                    DatabaseRows rows = new(result.Names, [.. result.Rows.Take(limit)], result.Rows.Count > limit) { Types = result.Types };
                    told(new SqlResult(run, rows.ColumnCount > 0 ? [rows] : [], result.Affected, null, Stopwatch.GetElapsedTime(began)));
                }
                catch (Exception failed) when (failed is AmazonServiceException or AmazonClientException or IOException)
                {
                    told(new SqlResult(run, [], -1, DatabaseController.Failure(failed, source), Stopwatch.GetElapsedTime(began)));
                    break;
                }
            }
            return true;
        });

    /// <summary>Leave the output configuration to the workgroup unless the connection names a location of its own.</summary>
    private static async Task<QueryExecution> ExecuteAsync(IAmazonAthena client, DatabaseSource source, string sql, CancellationToken cancel)
    {
        string connection = source.ConnectionString;
        cancel.ThrowIfCancellationRequested();
        // Once sent, wait for the ID even if Stop is pressed during submission. Otherwise we cannot stop the remote query.
        using CancellationTokenSource submit = new(TimeSpan.FromSeconds(30));
        StartQueryExecutionResponse started = await client.StartQueryExecutionAsync(new StartQueryExecutionRequest
        {
            QueryString = sql, WorkGroup = AthenaEngine.Workgroup(connection),
            QueryExecutionContext = new QueryExecutionContext { Catalog = AthenaEngine.Catalog(connection), Database = source.Database },
            ResultConfiguration = DatabaseKinds.Value(connection, "OutputLocation") is { } path ? new ResultConfiguration { OutputLocation = path } : null,
        }, submit.Token);
        string id = started.QueryExecutionId;
        try
        {
            int delay = 200;
            while (true)
            {
                cancel.ThrowIfCancellationRequested();
                QueryExecution execution = (await client.GetQueryExecutionAsync(new GetQueryExecutionRequest { QueryExecutionId = id }, cancel)).QueryExecution;
                QueryExecutionStatus status = execution.Status;
                if (status.State == QueryExecutionState.SUCCEEDED)
                {
                    return execution;
                }
                if (status.State != QueryExecutionState.QUEUED && status.State != QueryExecutionState.RUNNING)
                {
                    string reason = status.StateChangeReason ?? status.AthenaError?.ErrorMessage ?? status.State.Value;
                    throw new DatabaseClientException(DatabaseWords.AthenaQueryFailed(id, ContainerSecrets.InSaid(reason, known: [connection])));
                }
                await Task.Delay(delay, cancel);
                delay = Math.Min(delay * 2, 2000);
            }
        }
        catch (Exception stopped) when (stopped is OperationCanceledException or AmazonServiceException or AmazonClientException or HttpRequestException)
        {
            // A cancelled HTTP request leaves the query running and billable. Stop it with a token of its own.
            using CancellationTokenSource stop = new(TimeSpan.FromSeconds(5));
            try
            {
                await client.StopQueryExecutionAsync(new StopQueryExecutionRequest { QueryExecutionId = id }, stop.Token);
            }
            catch (Exception failed) when (failed is AmazonServiceException or AmazonClientException or OperationCanceledException or HttpRequestException)
            {
                throw new DatabaseClientException(DatabaseWords.AthenaStopFailed(id, DatabaseController.Failure(failed, source)), failed);
            }
            cancel.ThrowIfCancellationRequested();
            throw new DatabaseClientException(DatabaseWords.AthenaQueryFailed(id, DatabaseController.Failure(stopped, source)), stopped);
        }
    }

    /// <summary>One execution's results. Read one extra row to distinguish an exact page from one with more to come.</summary>
    private sealed class Results(QueryExecution execution)
    {
        private string? next;
        private bool first = true;

        internal List<object?[]> Rows { get; } = [];
        internal string[] Names { get; private set; } = [];
        internal string[] Types { get; private set; } = [];
        internal int Affected { get; private set; } = -1;

        internal async Task ReadAsync(IAmazonAthena client, int limit, CancellationToken cancel)
        {
            while ((first || !string.IsNullOrEmpty(next)) && Rows.Count <= limit)
            {
                GetQueryResultsResponse page = await client.GetQueryResultsAsync(new GetQueryResultsRequest
                {
                    QueryExecutionId = execution.QueryExecutionId, NextToken = next, MaxResults = Math.Min(1000, limit - Rows.Count + (first ? 2 : 1)),
                }, cancel);
                if (first)
                {
                    List<ColumnInfo> columns = page.ResultSet?.ResultSetMetadata?.ColumnInfo ?? [];
                    Names = [.. columns.Select(c => c.Label ?? c.Name)];
                    Types = [.. columns.Select(c => c.Type)];
                    bool writes = execution.SubstatementType is "INSERT" or "UPDATE" or "DELETE" or "MERGE" or "CREATE_TABLE_AS_SELECT";
                    if (page.UpdateCount is >= 0 and <= int.MaxValue and long changed && (columns.Count == 0 || writes))
                    {
                        Affected = (int)changed;
                        Names = [];
                        Types = [];
                        first = false;
                        return;
                    }
                }
                List<Row> rows = page.ResultSet?.Rows ?? [];
                // SELECT results begin with a CSV header. SHOW and DESCRIBE return text, including their first row.
                bool header = first && execution.StatementType == StatementType.DML && rows.Count > 0
                    && (rows[0].Data ?? []).Select(d => d.VarCharValue).SequenceEqual(Names);
                foreach (Row row in rows.Skip(header ? 1 : 0))
                {
                    List<Datum> data = row.Data ?? [];
                    object?[] values = new object?[Names.Length];
                    for (int i = 0; i < Math.Min(data.Count, values.Length); i++)
                    {
                        values[i] = Cell(data[i].VarCharValue, Types[i]);
                    }
                    Rows.Add(values);
                }
                next = page.NextToken;
                first = false;
            }
        }
    }

    /// <summary>Keep complex values, zoned timestamps and decimals too precise for System.Decimal exactly as Athena wrote them.</summary>
    private static object? Cell(string? text, string type)
    {
        const NumberStyles integer = NumberStyles.Integer;
        CultureInfo culture = CultureInfo.InvariantCulture;
        return type switch
        {
            "boolean" when bool.TryParse(text, out bool value) => value,
            "tinyint" or "smallint" or "integer" or "int" when int.TryParse(text, integer, culture, out int value) => value,
            "bigint" when long.TryParse(text, integer, culture, out long value) => value,
            "real" or "float" or "double" when double.TryParse(text, NumberStyles.Float, culture, out double value) => value,
            "decimal" when decimal.TryParse(text, NumberStyles.Number, culture, out decimal value) && value.ToString(culture) == text => value,
            "date" when DateOnly.TryParseExact(text, "yyyy-MM-dd", culture, DateTimeStyles.None, out DateOnly value) => value,
            "timestamp" when DateTime.TryParseExact(text, "yyyy-MM-dd HH:mm:ss.FFFFFFF", culture, DateTimeStyles.None, out DateTime value) => value,
            _ => text,
        };
    }

    private static async Task<T> WithClientAsync<T>(DatabaseSource source, CancellationToken cancel, Func<IAmazonAthena, Task<T>> work)
    {
        string connection = DatabaseClient.Whole(source);
        try
        {
            string? access = DatabaseKinds.Value(connection, "AccessKey");
            string? secret = DatabaseKinds.Value(connection, "SecretKey");
            if ((access is null) != (secret is null))
            {
                throw new RefusedException(DatabaseWords.AwsNoCredentials);
            }
            AWSCredentials credentials = source.Engine.OwnProfile(connection) is { } profile
                ? await AwsProfiles.CredentialsAsync(profile, cancel)
                : new BasicAWSCredentials(access, secret);
            using AmazonAthenaClient client = new(credentials, AwsProfiles.Config<AmazonAthenaConfig>(AthenaEngine.Region(connection)));
            return await work(client);
        }
        catch (Exception failed) when (failed is AmazonServiceException or AmazonClientException or ArgumentException or HttpRequestException)
        {
            cancel.ThrowIfCancellationRequested();
            throw new IOException(ContainerSecrets.InSaid(failed.Message, known: [connection]), failed);
        }
    }
}
