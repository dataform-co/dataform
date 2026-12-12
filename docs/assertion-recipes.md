# Assertion recipes

[<- Back to Home](https://dataform-co.github.io/dataform) · [Assertion Reference](reference/assertion.md) · [Configs Reference](reference/configs.md#dataform-ActionConfig-AssertionConfig)

Patterns for writing assertions. For how assertions work, see the [assertions section of the core README](../core/README.md#assertion-and-built-in-assertions).

## Check several row conditions in one scan

The built-in `rowConditions` assertion has one `UNION ALL` branch per condition. On a [clustered table](https://cloud.google.com/bigquery/docs/clustered-tables), those branches can read the same blocks more than once. A [manual assertion](reference/assertion.md) can check all the conditions in one scan instead, and return one row per failing condition with its number of failing rows.

Use it only if you don't need the failing rows, the table is clustered, and every condition filters on the clustering columns. In tests, it saved bytes only when several conditions failed on overlapping ranges of those columns, such as thresholds on the same column. If any condition filters on another column, it can bill more than the built-in assertion. On tables that aren't clustered, both billed the same bytes in tests. Compare the bytes billed by both before switching.

### Example

`orders` is clustered by `order_date`. This example illustrates the query shape and output; it does not demonstrate a billed-byte saving.

```sql
-- definitions/assertions/orders_order_date_checks.sqlx
config {
  type: "assertion"
}

SELECT failing_row_condition, failing_row_count
FROM (
  SELECT
    CASE k
      WHEN 1 THEN "order_date IS NOT NULL"
      WHEN 2 THEN "order_date >= '2020-01-01'"
      WHEN 3 THEN "order_date <= CURRENT_DATE()"
    END AS failing_row_condition,
    CASE k
      WHEN 1 THEN condition_1
      WHEN 2 THEN condition_2
      WHEN 3 THEN condition_3
    END AS failing_row_count
  FROM (
    SELECT
      COUNTIF(NOT (order_date IS NOT NULL)) AS condition_1,
      COUNTIF(NOT (order_date >= '2020-01-01')) AS condition_2,
      COUNTIF(NOT (order_date <= CURRENT_DATE())) AS condition_3
    FROM ${ref("orders")}
    WHERE NOT (order_date IS NOT NULL)
      OR NOT (order_date >= '2020-01-01')
      OR NOT (order_date <= CURRENT_DATE())
  )
  CROSS JOIN (SELECT 1 AS k UNION ALL SELECT 2 AS k UNION ALL SELECT 3 AS k)
)
WHERE failing_row_count > 0
```

The inner query counts each condition's failing rows with `COUNTIF`. Its `WHERE` clause lets BigQuery prune partitions and blocks; without it, the query reads the whole table. The `CROSS JOIN` turns the counts into one row per condition, and the outer `WHERE` keeps the ones that fail. Each condition appears three times, so keep them in step. If a condition contains a `--` or `#` comment, put its closing parenthesis on a new line.

If two orders have no `order_date` and one is dated in the future, the assertion returns:

| failing_row_condition        | failing_row_count |
| ---------------------------- | ----------------- |
| order_date IS NOT NULL       | 2                 |
| order_date <= CURRENT_DATE() | 1                 |

The CLI then reports `Assertion failed: query returned 2 row(s).`, which counts failing conditions, not failing rows.

### Notes

- To see the failing rows, query the table: `SELECT * FROM my_dataset.orders WHERE NOT (order_date <= CURRENT_DATE())`.
- As in the built-in assertion, a row where a condition evaluates to `NULL` doesn't fail it. To make it fail, write the condition as `(order_date >= '2020-01-01') IS TRUE`.
- A condition that uses `RAND()` or another non-deterministic function is evaluated more than once, which can change the counts.
- If this replaces built-in checks, remove the conditions from the table's `assertions.rowConditions` and the matching columns from `assertions.nonNull`. Unlike built-in assertions, a manual assertion doesn't take the table's `tags`, `disabled`, `assertions.dataset` or `assertions.project` settings.
