use std::fs::File;
use std::io::{self, BufRead, BufReader, IsTerminal};
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result, anyhow};
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::dialect::dialect_from_str;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};
use datafusion_cli::command::{Command, OutputFormat};
use datafusion_cli::exec::exec_from_commands;
use datafusion_cli::helper::CliHelper;
use datafusion_cli::object_storage::instrumented::InstrumentedObjectStoreRegistry;
use datafusion_cli::print_format::PrintFormat;
use datafusion_cli::print_options::{MaxRows, PrintOptions};
use rustyline::Editor;
use rustyline::error::ReadlineError;
use tracing::Instrument;
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::{context, trace::Tracing};

pub async fn run(
    commands: Vec<String>,
    file: Option<PathBuf>,
    tracing: &Tracing,
    ranges: Arc<parquet_tracing_object_store::RangeCache>,
) -> Result<()> {
    let stores = Arc::new(InstrumentedObjectStoreRegistry::new());
    let mut shell = Shell {
        ctx: context::session(stores.clone(), ranges)?,
        // UPSTREAM(W4): the CLI formatter prints Variant storage. Extension-aware
        // result formatting would let users print Variant directly.
        print: PrintOptions {
            format: PrintFormat::Automatic,
            quiet: false,
            maxrows: MaxRows::Limited(40),
            color: io::stdout().is_terminal(),
            instrumented_registry: stores,
        },
        tracing,
    };
    if let Some(path) = file {
        let file = File::open(&path).with_context(|| format!("opening {}", path.display()))?;
        shell.script(BufReader::new(file)).await
    } else if !commands.is_empty() {
        for command in commands {
            if shell.input(&command).await? {
                break;
            }
        }
        Ok(())
    } else if io::stdin().is_terminal() {
        shell.prompt().await
    } else {
        shell.script(io::stdin().lock()).await
    }
}

/// The SQL session, output settings, and tracing controls shared by shell commands.
struct Shell<'a> {
    ctx: SessionContext,
    print: PrintOptions,
    tracing: &'a Tracing,
}

impl Shell<'_> {
    // UPSTREAM(W1): exec_from_repl has no hook around execution and printing.
    // A statement hook would allow this loop to use the upstream REPL.
    async fn prompt(&mut self) -> Result<()> {
        let mut editor = Editor::new()?;
        let dialect = self.ctx.state().config_options().sql_parser.dialect;
        editor.set_helper(Some(CliHelper::new(&dialect, self.print.color)));
        let _ = editor.load_history(".history");
        loop {
            editor
                .helper_mut()
                .unwrap()
                .set_parser_options(&self.ctx.state().config_options().sql_parser);
            match editor.readline("> ") {
                Ok(line) => {
                    editor.add_history_entry(line.trim_end())?;
                    tokio::select! {
                        result = self.input(&line) => match result {
                            Ok(true) => break,
                            Ok(false) => {},
                            Err(error) => eprintln!("{error}"),
                        },
                        signal = tokio::signal::ctrl_c() => { signal?; println!("^C"); }
                    }
                }
                Err(ReadlineError::Interrupted) => editor.helper().unwrap().reset_hint(),
                Err(ReadlineError::Eof) => break,
                Err(error) => return Err(error.into()),
            }
        }
        editor.append_history(".history")?;
        Ok(())
    }

    async fn script(&mut self, reader: impl BufRead) -> Result<()> {
        let mut sql = String::new();
        for (i, line) in reader.lines().enumerate() {
            let line = line?;
            if i == 0 && line.starts_with("#!") {
                continue;
            }
            if sql.is_empty() && (line.trim().is_empty() || line.trim_start().starts_with("--")) {
                continue;
            }
            sql.push_str(&line);
            sql.push('\n');
            if !sql.trim_start().starts_with('\\') {
                // Only tokenize a possible terminator or a closing block comment.
                // Large multiline INSERTs can otherwise reparse each prefix.
                if !line.contains(';') && !line.contains("*/") {
                    continue;
                }
                let dialect =
                    dialect_from_str(self.ctx.state().config_options().sql_parser.dialect)
                        .context("unsupported SQL dialect")?;
                // A semicolon inside a quoted string or comment cannot end an input.
                let Ok(tokens) = Tokenizer::new(dialect.as_ref(), &sql).tokenize() else {
                    continue;
                };
                match tokens.iter().rfind(|t| !matches!(t, Token::Whitespace(_))) {
                    None => {
                        sql.clear();
                        continue;
                    }
                    Some(Token::SemiColon) => {}
                    _ => continue,
                }
            }
            if self.input(sql.trim()).await? {
                return Ok(());
            }
            sql.clear();
        }
        if !sql.trim().is_empty() {
            self.input(sql.trim()).await?;
        }
        Ok(())
    }

    /// Return true when the user asks to quit.
    async fn input(&mut self, line: &str) -> Result<bool> {
        match line.trim() {
            r"\tracing" => {
                let state = if self.tracing.toggle()? { "on" } else { "off" };
                println!("Tracing is {state}.");
                return Ok(false);
            }
            r"\flush" => {
                self.tracing.flush().await?;
                return Ok(false);
            }
            _ => {}
        }
        // UPSTREAM(W2): the CLI executes all statements in one input internally.
        // A per-statement hook would give each statement its own root.
        let span = tracing::info_span!("query", sql = line);
        let result = self.execute(line).instrument(span.clone()).await;
        if let Err(error) = &result {
            span.set_status(opentelemetry::trace::Status::error(error.to_string()));
        }
        result
    }

    async fn execute(&mut self, line: &str) -> Result<bool> {
        if let Some(command) = line.trim().strip_prefix('\\') {
            let command = command.split_whitespace().collect::<Vec<_>>().join(" ");
            match command
                .parse()
                .map_err(|()| anyhow!("unknown command: \\{command} (use \\? for help)"))?
            {
                Command::Quit => return Ok(true),
                Command::OutputFormat(Some(format)) => format
                    .parse::<OutputFormat>()
                    .map_err(|()| anyhow!("unknown output format: {format}"))?
                    .execute(&mut self.print)?,
                Command::OutputFormat(None) => {
                    println!("Output format is {:?}.", self.print.format)
                }
                command => {
                    command.execute(&self.ctx, &mut self.print).await?;
                    if matches!(command, Command::Help) {
                        println!(r"\flush  Publish pending trace files");
                        println!(r"\tracing  Toggle query tracing on or off");
                    }
                }
            }
        } else {
            exec_from_commands(&self.ctx, vec![line.to_owned()], &self.print).await?;
        }
        Ok(false)
    }
}
