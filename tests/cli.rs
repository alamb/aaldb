use std::fs;
use std::io::Write;
use std::path::Path;
use std::process::{Command, Output, Stdio};

use tempfile::tempdir;

fn cli(dir: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_aaldb"));
    command.current_dir(dir);
    command
}

fn success(output: Output) -> String {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn usage_matches_the_binary() {
    let help = success(
        Command::new(env!("CARGO_BIN_EXE_aaldb"))
            .arg("--help")
            .output()
            .unwrap(),
    );
    assert_eq!(
        include_str!("../USAGE.md"),
        format!("# aaldb --help\n\n```text\n{help}```\n")
    );
}

#[test]
fn file_and_piped_sql_share_a_session() {
    let dir = tempdir().unwrap();
    let script = "-- setup\ncreate view v as\nselect 'quoted;\ntext' as x; -- done\n\\pset format csv\nselect count(*) as n from v;\n\\d v\n\\q\ninvalid sql;";
    fs::write(dir.path().join("input.sql"), script).unwrap();
    let file = success(cli(dir.path()).args(["-f", "input.sql"]).output().unwrap());
    let mut child = cli(dir.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(script.as_bytes())
        .unwrap();
    let pipe = success(child.wait_with_output().unwrap());
    for output in [file, pipe] {
        assert!(output.contains("n\n1\n"), "{output}");
        assert!(output.contains("column_name"), "{output}");
    }
    assert!(dir.path().join("traces").is_dir());
    assert!(!dir.path().join(".history").exists());
}

#[test]
fn unreadable_range_snapshot_fails_before_running_sql() {
    let dir = tempdir().unwrap();
    let cache = dir.path().join(".aaldb");
    fs::create_dir(&cache).unwrap();
    fs::write(cache.join("parquet-ranges.parquet"), b"invalid parquet").unwrap();
    let result = cli(dir.path()).args(["-c", "SELECT 42"]).output().unwrap();
    assert!(!result.status.success());
    assert!(result.stdout.is_empty());
    assert!(String::from_utf8_lossy(&result.stderr).contains(".aaldb/parquet-ranges.parquet"));
}

#[test]
fn errors_in_batch_input_fail_and_stop() {
    let dir = tempdir().unwrap();
    let result = cli(dir.path())
        .args(["-c", "select missing_column", "-c", "select 12345"])
        .output()
        .unwrap();
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("missing_column"));
    assert!(result.stdout.is_empty());
}

#[test]
fn query_trace_directory_after_flush_and_shutdown() {
    let dir = tempdir().unwrap();
    fs::write(dir.path().join("data.csv"), "x\n1\n2\n").unwrap();
    let query = "select count(distinct trace_id) as traces,
                         count(*) filter (where name='query' and parent_span_id is null) as roots,
                         count(*) filter (where name like 'file.%') > 0 as has_io,
                         max(attributes:['datafusion.metrics.output_rows']::VARCHAR::BIGINT)
                             filter (where name='DataSourceExec') as rows
                  from 'traces/'";
    let output = success(
        cli(dir.path())
            .args([
                "-c",
                "select sum(x) from 'data.csv'",
                "-c",
                r"\flush",
                "-c",
                r"\pset format csv",
                "-c",
                query,
            ])
            .output()
            .unwrap(),
    );
    assert!(
        output.contains("traces,roots,has_io,rows\n1,1,true,2\n"),
        "{output}"
    );
    let files = fs::read_dir(dir.path().join("traces"))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(files.len(), 2);
    assert!(
        files
            .iter()
            .all(|f| f.path().extension().unwrap() == "parquet")
    );
    let result = success(
        cli(dir.path())
            .args([
                "-c",
                r"\pset format csv",
                "-c",
                "select count(distinct trace_id) as traces from 'traces/' where name='query' and attributes:sql::VARCHAR not like '%pset%'",
            ])
            .output()
            .unwrap(),
    );
    assert!(result.contains("traces\n2\n"), "{result}");
}

#[test]
fn toggle_tracing_around_a_warm_parquet_scan() {
    let dir = tempdir().unwrap();
    let script = r"SELECT 1 AS before_pause;
\tracing
COPY (SELECT * FROM (VALUES (40), (2)) AS t(x)) TO 'sample.parquet' STORED AS PARQUET;
CREATE EXTERNAL TABLE sample STORED AS PARQUET LOCATION 'sample.parquet';
SELECT x FROM sample;
\pset format csv
\tracing
SELECT count(*) AS cached FROM metadata_cache();
SELECT sum(x) AS resumed FROM sample;
\tracing
\flush
SELECT count(DISTINCT trace_id) AS traces,
       count(*) FILTER (WHERE name = 'query') AS roots,
       count(*) FILTER (WHERE attributes:sql::VARCHAR = 'SELECT 1 AS before_pause;') AS before,
       count(*) FILTER (WHERE name = 'file.get_ranges') > 0 AS file_reads
FROM 'traces/';";
    fs::write(dir.path().join("toggle.sql"), script).unwrap();
    let output = success(cli(dir.path()).args(["-f", "toggle.sql"]).output().unwrap());
    assert_eq!(output.matches("Tracing is off.").count(), 2, "{output}");
    assert_eq!(output.matches("Tracing is on.").count(), 1, "{output}");
    assert!(output.contains("cached\n1\n"), "{output}");
    assert!(output.contains("resumed\n42\n"), "{output}");
    assert!(
        output.contains("traces,roots,before,file_reads\n3,3,1,true\n"),
        "{output}"
    );
}

#[test]
fn initially_disabled_session_can_start_tracing() {
    let dir = tempdir().unwrap();
    let run = |args: &[&str]| {
        success(
            cli(dir.path())
                .arg("--trace=false")
                .args(args)
                .output()
                .unwrap(),
        )
    };
    run(&["-c", "SELECT 1"]);
    assert!(!dir.path().join("traces").exists());
    run(&["-c", "SELECT 2", "-c", r"\tracing", "-c", "SELECT 3"]);
    let output = run(&[
        "-c",
        r"\pset format csv",
        "-c",
        "SELECT attributes:sql::VARCHAR AS sql FROM 'traces/' WHERE name = 'query'",
    ]);
    assert!(output.contains("sql\nSELECT 3\n1 row(s)"), "{output}");
}

#[test]
fn report_a_failed_file_export_once_and_keep_running() {
    let dir = tempdir().unwrap();
    fs::write(dir.path().join("blocked"), "file").unwrap();
    let out = cli(dir.path())
        .args([
            "--trace",
            "--trace-dir",
            "blocked",
            "-c",
            "select 1",
            "-c",
            r"\flush",
            "-c",
            "select 2 as still_running",
            "-c",
            r"\flush",
        ])
        .output()
        .unwrap();
    assert_eq!(
        String::from_utf8_lossy(&out.stderr)
            .matches("Disabling Parquet tracing")
            .count(),
        1
    );
    assert!(success(out).contains("still_running"));
}

#[test]
fn parquet_annotations_are_children_of_the_actual_read() {
    let dir = tempdir().unwrap();
    success(
        cli(dir.path())
            .args([
                "--trace=false",
                "-c",
                "COPY (SELECT * FROM (VALUES (2), (40)) t(x)) TO 'sample.parquet' STORED AS PARQUET",
            ])
            .output()
            .unwrap(),
    );
    success(
        cli(dir.path())
            .args(["-c", "SELECT sum(x) FROM 'sample.parquet'"])
            .output()
            .unwrap(),
    );
    let sql = "SELECT
          count(*) FILTER (WHERE parent.name = 'file.get_ranges' AND
            child.attributes:parquet_info::VARCHAR = 'footer fetch') > 0 AS cold,
          count(*) FILTER (WHERE parent.name = 'file.get_ranges' AND
            child.attributes:parquet_info::VARCHAR LIKE '%DataPages for 1 column: x, 1 Row Group: 0%') > 0 AS warm
        FROM 'traces/' child JOIN 'traces/' parent
          ON parent.trace_id = child.trace_id AND parent.span_id = child.parent_span_id
        WHERE child.name = 'parquet.request' AND parent.name IN ('file.get_opts', 'file.get_ranges')";
    let output = success(
        cli(dir.path())
            .args(["--trace=false", "-c", r"\pset format csv", "-c", sql])
            .output()
            .unwrap(),
    );
    assert!(output.contains("cold,warm\ntrue,true\n"), "{output}");
}

#[test]
fn metadata_requests_use_persisted_ranges_on_the_first_read_after_restart() {
    let dir = tempdir().unwrap();
    let columns = (0..11)
        .map(|n| format!("i AS c{n}"))
        .collect::<Vec<_>>()
        .join(", ");
    success(cli(dir.path()).args(["--trace=false", "-c",
        "SET datafusion.execution.parquet.max_row_group_size=1", "-c",
        &format!("COPY (SELECT {columns} FROM generate_series(1,11) t(i)) TO 'sample.parquet' STORED AS PARQUET")
    ]).output().unwrap());
    for phase in ["cold", "warm"] {
        success(
            cli(dir.path())
                .args([
                    "--trace-dir",
                    phase,
                    "-c",
                    "SET datafusion.execution.parquet.metadata_size_hint=8",
                    "-c",
                    "SET datafusion.runtime.metadata_cache_limit='0K'",
                    "-c",
                    "CREATE EXTERNAL TABLE t STORED AS PARQUET LOCATION 'sample.parquet'",
                ])
                .output()
                .unwrap(),
        );
    }
    // Each registration reads trailer, serialized metadata and page indexes twice.
    let labels = |phase| {
        success(cli(dir.path()).args(["--trace=false", "-c", r"\pset format csv", "-c",
        &format!("SELECT attributes:parquet_info::VARCHAR AS info FROM '{phase}/'
                  WHERE name='parquet.request' AND attributes:operation::VARCHAR='get_ranges' ORDER BY start_time")
    ]).output().unwrap())
    };
    let cold = labels("cold");
    let warm = labels("warm");
    let coverage = "for 11 columns: c0, c1, c2, c3, c4, ..., c6, c7, c8, c9, c10, 11 Row Groups: 0, 1, 2, 3, 4, ..., 6, 7, 8, 9, 10";
    let indexes = format!("3.75KB ColumnIndex {coverage}; 1.33KB OffsetIndex {coverage}");
    assert!(
        cold.contains("footer fetch\nMetadata Footer\nNO INFO AVAILABLE"),
        "{cold}"
    );
    assert_eq!(cold.matches(&indexes).count(), 1, "{cold}");
    assert_eq!(warm.matches(&indexes).count(), 2, "{warm}");
    assert!(!warm.contains("NO INFO AVAILABLE"), "{warm}");
}
