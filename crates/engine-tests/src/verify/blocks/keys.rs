#[cfg(test)]
mod tests {
    use crate::{
        harness::{Dbms, Direction, ppl::dest_connection},
        verify::support::drift_run,
    };
    use model::integrity::report::{BlockReportMode, ReportResult, TableReport};
    use tracing_test::traced_test;

    const ROWS: u32 = 4_000;

    /// One first-key type per case: (case, MySQL type, Postgres type, the
    /// MySQL key for row `n`, the Postgres key for row `n`). Two rows share
    /// each key, told apart by `n` in the composite key. The timestamps
    /// cross 1970-01-01 and end in `.999999` on some rows.
    const CASES: [(&str, &str, &str, &str, &str); 4] = [
        (
            "dt",
            "DATETIME(6)",
            "timestamp(6)",
            "TIMESTAMP('1969-12-31 23:00:00') + INTERVAL (n DIV 2) * 1234567 MICROSECOND",
            "timestamp '1969-12-31 23:00:00' + (n / 2) * interval '1234567 microseconds'",
        ),
        (
            "ts",
            "TIMESTAMP(6)",
            "timestamptz(6)",
            "TIMESTAMP('2024-01-01 00:00:00') + INTERVAL (n DIV 2) * 1234567 MICROSECOND",
            "timestamptz '2024-01-01 00:00:00+00' + (n / 2) * interval '1234567 microseconds'",
        ),
        (
            "mixed",
            "DATETIME(6)",
            "timestamptz(6)",
            "TIMESTAMP('2024-01-01 00:00:00') + INTERVAL (n DIV 2) * 1234567 MICROSECOND",
            "timestamptz '2024-01-01 00:00:00+00' + (n / 2) * interval '1234567 microseconds'",
        ),
        (
            "day",
            "DATE",
            "date",
            "DATE('1969-06-01') + INTERVAL (n DIV 2) DAY",
            "date '1969-06-01' + (n / 2)",
        ),
    ];

    /// The same rows on both engines: `k` the key under test, `n` the row
    /// number, `v` a value to change.
    async fn seed(case: &str, my_type: &str, pg_type: &str, my_key: &str, pg_key: &str) {
        let (mysql, pg) = (Direction::MYSQL_TO_MYSQL, Direction::POSTGRES_TO_POSTGRES);
        let table = format!("blk_key_{case}");
        let digits = "(SELECT 0 d UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3
            UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7
            UNION ALL SELECT 8 UNION ALL SELECT 9)";

        mysql
            .dst_execute(&format!("DROP TABLE IF EXISTS {table}"))
            .await;
        mysql
            .dst_execute(&format!(
                "CREATE TABLE {table} (k {my_type} NOT NULL, n INT NOT NULL, v INT,
                 PRIMARY KEY (k, n))"
            ))
            .await;
        // The test server runs in +05:00; the keys are meant as UTC.
        mysql
            .dst_execute(&format!(
                "SET time_zone = '+00:00';
                 INSERT INTO {table}
                 SELECT {my_key}, n, n % 7
                 FROM (SELECT a.d + 10 * b.d + 100 * c.d + 1000 * e.d AS n
                       FROM {digits} a, {digits} b, {digits} c, {digits} e) s
                 WHERE n < {ROWS}"
            ))
            .await;

        pg.dst_execute(&format!(
            "DROP TABLE IF EXISTS {table};
             CREATE TABLE {table} (k {pg_type} NOT NULL, n int NOT NULL, v int,
                 PRIMARY KEY (k, n));
             INSERT INTO {table}
             SELECT {pg_key}, n, n % 7 FROM generate_series(0, {ROWS} - 1) n"
        ))
        .await;
    }

    /// Edit the Postgres copy: one row missing, one changed, one extra on an
    /// existing key, one extra past the last key.
    async fn tamper(case: &str, pg_key: &str) {
        let table = format!("blk_key_{case}");
        let key = |n: u32| pg_key.replace("(n / 2)", &format!("({n} / 2)"));
        Direction::POSTGRES_TO_POSTGRES
            .dst_execute(&format!(
                "DELETE FROM {table} WHERE n = 101;
                 UPDATE {table} SET v = -1 WHERE n = 2002;
                 INSERT INTO {table} VALUES ({}, 99999, 0);
                 INSERT INTO {table} VALUES ({}, 100000, 0);",
                key(3001),
                key(9000)
            ))
            .await;
    }

    fn config(case: &str, mode: &str) -> String {
        format!(
            r#"{}{}
            pair "{case}" {{
                source {{ connection = connection.my table = "blk_key_{case}" }}
                target {{ connection = connection.pg table = "blk_key_{case}" }}
                grace     = "0s"
                mode      = "{mode}"
                leaf_rows = 5
                lanes     = 2
            }}
            "#,
            dest_connection("my", Dbms::MySql),
            dest_connection("pg", Dbms::Postgres)
        )
    }

    fn summary(t: &TableReport) -> (ReportResult, [u64; 3], Vec<String>) {
        let mut keys: Vec<String> = t.divergences.iter().map(|d| d.key.clone()).collect();
        keys.sort();
        (t.result, [t.missing, t.changed, t.extra], keys)
    }

    /// Timestamp and date first keys segment like integers: block mode
    /// narrows down and reports exactly what a full read reports, for every
    /// pairing of MySQL and Postgres types, with keys before and after 1970
    /// and several rows per key.
    #[traced_test]
    #[tokio::test(flavor = "multi_thread")]
    async fn datetime_keys_find_what_a_full_read_finds() {
        Direction::MYSQL_TO_MYSQL.reset().await;
        Direction::POSTGRES_TO_POSTGRES.reset().await;

        for (case, my_type, pg_type, my_key, pg_key) in CASES {
            seed(case, my_type, pg_type, my_key, pg_key).await;

            let clean = drift_run(&config(case, "blocks"), &[]).await;
            let t = &clean.tables[0];
            assert_eq!(t.result, ReportResult::Match, "[{case}] {:?}", t.message);
            let block = t.block.clone().expect("block report");
            assert_eq!(
                (block.mode, block.rounds, block.rows_read),
                (BlockReportMode::Blocks, 0, [0, 0]),
                "[{case}]"
            );

            tamper(case, pg_key).await;
            let blocks = drift_run(&config(case, "blocks"), &[]).await;
            let full = drift_run(&config(case, "full"), &[]).await;
            let (b, f) = (&blocks.tables[0], &full.tables[0]);

            assert_eq!(summary(b), summary(f), "[{case}] {:?}", b.message);
            assert_eq!(summary(b).1, [1, 1, 2], "[{case}]");
            let block = b.block.clone().expect("block report");
            assert!(block.rounds > 0, "[{case}] {block:?}");
            assert!(
                block.rows_read.iter().all(|&r| r < u64::from(ROWS) / 10),
                "[{case}] {block:?}"
            );
        }
    }

    /// A text first key can't be segmented: block mode refuses and names it.
    #[traced_test]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_text_key_is_refused() {
        Direction::MYSQL_TO_MYSQL.reset().await;
        Direction::POSTGRES_TO_POSTGRES.reset().await;
        seed(
            "text",
            "VARCHAR(20)",
            "varchar(20)",
            "CONCAT('k', n DIV 2)",
            "'k' || (n / 2)",
        )
        .await;

        let run = drift_run(&config("text", "blocks"), &[]).await;
        let message = run.tables[0].message.clone().unwrap_or_default();
        assert!(
            message.contains("the first key column k is not an integer, a date or a timestamp"),
            "{message}"
        );
    }

    /// A table keyed by text, compared on `key = ["k", "code"]` with a
    /// nullable timestamp first: one row in `null_every` has a NULL `k`
    /// (with `null_every = 1`, all of them).
    async fn seed_nullable(table: &str, rows: u32, null_every: u32) {
        let (mysql, pg) = (Direction::MYSQL_TO_MYSQL, Direction::POSTGRES_TO_POSTGRES);
        let digits = "(SELECT 0 d UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3
            UNION ALL SELECT 4 UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7
            UNION ALL SELECT 8 UNION ALL SELECT 9)";

        mysql
            .dst_execute(&format!("DROP TABLE IF EXISTS {table}"))
            .await;
        mysql
            .dst_execute(&format!(
                "CREATE TABLE {table} (code VARCHAR(20) PRIMARY KEY, k DATETIME(6) NULL, v INT)"
            ))
            .await;
        mysql
            .dst_execute(&format!(
                "INSERT INTO {table}
                 SELECT CONCAT('c', n),
                        IF(n % {null_every} = 0, NULL,
                           TIMESTAMP('2024-01-01') + INTERVAL n SECOND),
                        n % 7
                 FROM (SELECT a.d + 10 * b.d + 100 * c.d + 1000 * e.d AS n
                       FROM {digits} a, {digits} b, {digits} c, {digits} e) s
                 WHERE n < {rows}"
            ))
            .await;

        pg.dst_execute(&format!(
            "DROP TABLE IF EXISTS {table};
             CREATE TABLE {table} (code varchar(20) PRIMARY KEY, k timestamp(6), v int);
             INSERT INTO {table}
             SELECT 'c' || n,
                    CASE WHEN n % {null_every} = 0 THEN NULL
                         ELSE timestamp '2024-01-01' + n * interval '1 second' END,
                    n % 7
             FROM generate_series(0, {rows} - 1) n"
        ))
        .await;
    }

    fn nullable_config(table: &str, mode: &str) -> String {
        format!(
            r#"{}{}
            pair "{table}" {{
                source {{ connection = connection.my table = "{table}" }}
                target {{ connection = connection.pg table = "{table}" }}
                key       = ["k", "code"]
                grace     = "0s"
                mode      = "{mode}"
                leaf_rows = 5
                lanes     = 3
            }}
            "#,
            dest_connection("my", Dbms::MySql),
            dest_connection("pg", Dbms::Postgres)
        )
    }

    /// Rows whose first key is NULL fall in no key range: block mode counts
    /// them as a segment of their own (in exactly one lane) and reads them
    /// when that segment differs. Here a text primary key, compared on
    /// `(k, code)` with `k` a nullable timestamp, every tenth row NULL.
    #[traced_test]
    #[tokio::test(flavor = "multi_thread")]
    async fn null_first_keys_are_compared_too() {
        Direction::MYSQL_TO_MYSQL.reset().await;
        Direction::POSTGRES_TO_POSTGRES.reset().await;
        let table = "blk_key_nulls";
        seed_nullable(table, 2_000, 10).await;

        let clean = drift_run(&nullable_config(table, "blocks"), &[]).await;
        let t = &clean.tables[0];
        assert_eq!(t.result, ReportResult::Match, "{:?}", t.message);
        assert_eq!(t.expected_rows, 2_000, "NULL-key rows are counted");
        let block = t.block.clone().expect("block report");
        assert_eq!(
            (block.mode, block.rows_read),
            (BlockReportMode::Blocks, [0, 0])
        );

        // Only NULL-key rows change: one missing, one changed, one extra.
        Direction::POSTGRES_TO_POSTGRES
            .dst_execute(&format!(
                "DELETE FROM {table} WHERE code = 'c10';
                 UPDATE {table} SET v = -1 WHERE code = 'c20';
                 INSERT INTO {table} VALUES ('new', NULL, 0);"
            ))
            .await;
        let blocks = drift_run(&nullable_config(table, "blocks"), &[]).await;
        let full = drift_run(&nullable_config(table, "full"), &[]).await;
        let (b, f) = (&blocks.tables[0], &full.tables[0]);

        assert_eq!(summary(b), summary(f), "{:?}", b.message);
        assert_eq!(summary(b).1, [1, 1, 1]);
        let block = b.block.clone().expect("block report");
        assert_eq!(block.mode, BlockReportMode::Blocks, "{block:?}");
        // The leaf read took the NULL-key rows, not the table.
        assert!(block.rows_read.iter().all(|&r| r <= 201), "{block:?}");
    }

    /// With every first key NULL there is no key range at all; level 0 still
    /// compares the NULL-key rows instead of calling the pair a match.
    #[traced_test]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_first_key_null_everywhere_is_still_compared() {
        Direction::MYSQL_TO_MYSQL.reset().await;
        Direction::POSTGRES_TO_POSTGRES.reset().await;
        let table = "blk_key_all_null";
        seed_nullable(table, 50, 1).await;

        let clean = drift_run(&nullable_config(table, "blocks"), &[]).await;
        assert_eq!(
            clean.tables[0].result,
            ReportResult::Match,
            "{:?}",
            clean.tables[0].message
        );
        assert_eq!(clean.tables[0].expected_rows, 50);

        Direction::POSTGRES_TO_POSTGRES
            .dst_execute(&format!("UPDATE {table} SET v = -1 WHERE code = 'c7'"))
            .await;
        let run = drift_run(&nullable_config(table, "blocks"), &[]).await;
        let t = &run.tables[0];
        assert_eq!(t.result, ReportResult::Mismatch, "{:?}", t.message);
        assert_eq!(summary(t).1, [0, 1, 0]);
    }
}
