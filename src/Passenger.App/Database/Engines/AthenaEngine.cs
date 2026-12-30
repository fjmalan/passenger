using Passenger.Core;

namespace Passenger.App.Database;

/// <summary>Amazon Athena runs SQL one statement at a time through its API, with no session or transaction.</summary>
public sealed partial class AthenaEngine : DatabaseEngine
{
    public override DatabaseKind Kind => DatabaseKind.Athena;

    public override Words Title => Words.Verbatim("Athena");

    public override string Offered => "Amazon Athena";

    public override int Port => 443;

    public override bool QueriesAsSql => true;

    public override bool EditsRows => false;

    public override bool HoldsReads => false;

    public override bool BacktickNames => true;

    public override UnquotedNames UnquotedNames => UnquotedNames.FoldedLower;

    public override bool NamesConnection(string type) => type.Contains("Athena", StringComparison.OrdinalIgnoreCase);

    public override IReadOnlyList<string> Keywords { get; } =
    [
        "SELECT", "FROM", "WHERE", "AND", "OR", "NOT", "NULL", "IS", "IN", "LIKE", "BETWEEN", "EXISTS", "JOIN", "INNER", "LEFT", "RIGHT", "FULL",
        "OUTER", "CROSS", "ON", "AS", "GROUP BY", "HAVING", "ORDER BY", "ASC", "DESC", "DISTINCT", "UNION", "ALL", "EXCEPT", "INTERSECT", "CASE",
        "WHEN", "THEN", "ELSE", "END", "WITH", "LIMIT", "OFFSET", "UNNEST", "WITH ORDINALITY", "ARRAY", "MAP", "ROW", "OVER", "PARTITION BY",
        "INSERT INTO", "VALUES", "UPDATE", "SET", "DELETE FROM", "MERGE INTO", "CREATE TABLE", "CREATE EXTERNAL TABLE", "CREATE VIEW", "ALTER TABLE",
        "DROP TABLE", "SHOW TABLES", "SHOW PARTITIONS", "DESCRIBE", "EXPLAIN", "UNLOAD", "COUNT", "SUM", "AVG", "MIN", "MAX", "CAST", "TRY_CAST", "COALESCE",
    ];
}
