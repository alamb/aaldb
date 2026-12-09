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
    assert!(!dir.path().join("traces").exists());
    assert!(!dir.path().join(".history").exists());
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
                "--trace",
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
