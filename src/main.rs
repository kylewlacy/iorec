use std::{
    ffi::{OsStr, OsString},
    io::Read as _,
    path::PathBuf,
};

use anyhow::Context as _;
use clap::Parser;
use notify::Watcher as _;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use utils::{NotSeekable, TickEncodedBytes};

mod display_duration;
mod events;
mod output_buffer;
mod utils;

#[derive(Debug, Parser)]
enum Command {
    Record(RecordArgs),
    Inspect(InspectArgs),
}

fn main() -> std::process::ExitCode {
    match run() {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error:#}");
            std::process::ExitCode::FAILURE
        }
    }
}

fn run() -> anyhow::Result<()> {
    let command = Command::parse();
    match command {
        Command::Record(args) => {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            runtime.block_on(record(args))?;
        }
        Command::Inspect(args) => {
            inspect(args)?;
        }
    }

    Ok(())
}

#[derive(Debug, Parser)]
struct RecordArgs {
    #[arg(short, long)]
    output: PathBuf,

    program: OsString,

    #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
    args: Vec<OsString>,
}

async fn record(args: RecordArgs) -> anyhow::Result<std::process::ExitCode> {
    let output = tokio::fs::File::create(&args.output)
        .await
        .with_context(|| format!("failed to open output file {:?}", args.output))?;

    let (mut event_writer_tx, mut event_writer_rx) = tokio::sync::mpsc::channel(100);

    // TODO: Handle clean shutdown
    let event_writer_task = tokio::spawn(async move {
        let event_writer = tokio::io::BufWriter::new(output);
        let event_writer = zstd_framed::AsyncZstdWriter::builder(event_writer)
            .with_seek_table(1024 * 1024)
            .build()?;
        let mut event_writer = events::writer::ProcessEventWriter::new(event_writer).await?;

        loop {
            let action = event_writer_rx.recv().await;
            match action {
                Some(ProcessEventWriterAction::ProcessEvent(event)) => {
                    event_writer.write_event(&event).await?;
                }
                Some(ProcessEventWriterAction::FinishFrameAndFlush) => {
                    let writer = event_writer.inner_mut();

                    writer.finish_frame()?;
                    writer.flush().await?;
                }
                None => {
                    break;
                }
            }
        }

        event_writer.shutdown().await?;

        anyhow::Ok(())
    });

    let events_started_at = std::time::Instant::now();
    let process_description = events::ProcessEventDescription {
        program: TickEncodedBytes(args.program.as_encoded_bytes().into()),
        args: args
            .args
            .iter()
            .map(|arg| TickEncodedBytes(arg.as_encoded_bytes().into()))
            .collect(),
        created_at: jiff::Zoned::now(),
    };
    event_writer_tx
        .send(events::ProcessEvent::Description(process_description).into())
        .await?;

    let result = run_command(
        &args.program,
        &args.args,
        events_started_at,
        &mut event_writer_tx,
    )
    .await;

    event_writer_tx
        .send(ProcessEventWriterAction::FinishFrameAndFlush)
        .await?;

    drop(event_writer_tx);
    event_writer_task.await??;

    let exit_status = result?;
    let exit_code = if exit_status.success() {
        std::process::ExitCode::SUCCESS
    } else {
        exit_status
            .code()
            .and_then(|code| u8::try_from(code).ok())
            .map(std::process::ExitCode::from)
            .unwrap_or(std::process::ExitCode::FAILURE)
    };
    Ok(exit_code)
}

async fn run_command(
    program: &OsStr,
    args: &[OsString],
    events_started_at: std::time::Instant,
    event_writer_tx: &mut tokio::sync::mpsc::Sender<ProcessEventWriterAction>,
) -> anyhow::Result<events::ExitStatus> {
    let mut child = tokio::process::Command::new(program)
        .args(args)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .with_context(|| {
            format!(
                "failed to run command {:?}",
                bstr::BStr::new(program.as_encoded_bytes())
            )
        })?;

    let child_id = child.id();
    let child_stdin = child.stdin.take().expect("no stdin pipe");
    let mut child_stdout = child.stdout.take().expect("no stdout pipe");
    let mut child_stderr = child.stderr.take().expect("no stderr pipe");

    event_writer_tx
        .send(
            events::ProcessEvent::Spawned(events::ProcessSpawnedEvent {
                elapsed: events_started_at.elapsed(),
                pid: child_id.unwrap_or(0),
            })
            .into(),
        )
        .await?;

    let (stdin_tx, mut stdin_rx) = tokio::sync::mpsc::channel(1);
    std::thread::spawn(move || {
        let mut stdin_buffer = vec![0; 1024 * 1024];

        let mut stdin = std::io::stdin().lock();
        loop {
            let result = stdin.read(&mut stdin_buffer);
            match result {
                Ok(0) => {
                    break;
                }
                Ok(bytes_read) => {
                    let data = stdin_buffer[..bytes_read].to_vec();
                    let Ok(_) = stdin_tx.blocking_send(Ok(data)) else {
                        break;
                    };
                }
                Err(error) => {
                    let _ = stdin_tx.blocking_send(Err(error));
                    break;
                }
            }
        }
    });

    let mut stdout_buffer = vec![0; 1024 * 1024];
    let mut stderr_buffer = vec![0; 1024 * 1024];

    let wait_with_output_fut = child.wait_with_output();
    let mut wait_with_output_fut = std::pin::pin!(wait_with_output_fut);

    let mut child_stdin = Some(child_stdin);

    let output = loop {
        tokio::select! {
            result = stdin_rx.recv() => {
                match result {
                    Some(Ok(data)) => {
                        let child_stdin_ref = child_stdin.as_mut().expect("expected child stdin to be set");
                        child_stdin_ref.write_all(&data).await?;

                        let events = events::create_process_data_events(events_started_at.elapsed(), events::ProcessStream::Stdin, &data);
                        for event in events {
                            event_writer_tx.send(events::ProcessEvent::Data(event).into()).await?;
                        }
                    }
                    Some(Err(error)) => {
                        if let Some(mut child_stdin) = child_stdin.take() {
                            child_stdin.shutdown().await?;
                        }
                        return Err(error.into());
                    }
                    None => {
                        if let Some(mut child_stdin) = child_stdin.take() {
                            child_stdin.shutdown().await?;
                        }
                    }
                }
            }
            bytes_read = child_stdout.read(&mut stdout_buffer) => {
                let buffer = &stdout_buffer[..bytes_read?];

                let events = events::create_process_data_events(events_started_at.elapsed(), events::ProcessStream::Stdout, buffer);
                for event in events {
                    event_writer_tx.send(events::ProcessEvent::Data(event).into()).await?;
                }
                tokio::io::stdout().write_all(buffer).await?;
            }
            bytes_read = child_stderr.read(&mut stderr_buffer) => {
                let buffer = &stderr_buffer[..bytes_read?];

                let events = events::create_process_data_events(events_started_at.elapsed(), events::ProcessStream::Stderr, buffer);
                for event in events {
                    event_writer_tx.send(events::ProcessEvent::Data(event).into()).await?;
                }
                tokio::io::stderr().write_all(buffer).await?;
            }
            output = wait_with_output_fut.as_mut() => {
                break output;
            },
        }
    };

    let output = output?;

    if !output.stdout.is_empty() {
        let events = events::create_process_data_events(
            events_started_at.elapsed(),
            events::ProcessStream::Stderr,
            &output.stdout,
        );
        for event in events {
            event_writer_tx
                .send(events::ProcessEvent::Data(event).into())
                .await?;
        }
    }

    if !output.stderr.is_empty() {
        let events = events::create_process_data_events(
            events_started_at.elapsed(),
            events::ProcessStream::Stderr,
            &output.stderr,
        );
        for event in events {
            event_writer_tx
                .send(events::ProcessEvent::Data(event).into())
                .await?;
        }
    }

    let exit_status: events::ExitStatus = output.status.into();
    event_writer_tx
        .send(
            events::ProcessEvent::Exited(events::ProcessExitedEvent {
                elapsed: events_started_at.elapsed(),
                exit_status: exit_status.clone(),
            })
            .into(),
        )
        .await?;

    Ok(exit_status)
}

enum ProcessEventWriterAction {
    ProcessEvent(events::ProcessEvent),
    FinishFrameAndFlush,
}

impl From<events::ProcessEvent> for ProcessEventWriterAction {
    fn from(event: events::ProcessEvent) -> Self {
        Self::ProcessEvent(event)
    }
}

#[derive(Debug, Parser)]
struct InspectArgs {
    recording: PathBuf,

    #[arg(long)]
    reverse: bool,

    #[arg(long)]
    limit: Option<usize>,

    #[arg(long)]
    follow: bool,
}

fn inspect(args: InspectArgs) -> anyhow::Result<()> {
    let input: Box<dyn ReadSeek> = if args.recording.to_str() == Some("-") {
        anyhow::ensure!(
            !args.follow,
            "cannot specify --follow when reading from stdin"
        );

        let mut stdin = std::io::stdin().lock();
        let format = detect_format(&mut stdin)?;

        match format {
            LogFileFormat::Zstd => {
                let decoder = zstd_framed::ZstdReader::builder_buffered(stdin).build()?;
                Box::new(NotSeekable(decoder))
            }
            LogFileFormat::Bin => Box::new(NotSeekable(stdin)),
        }
    } else {
        let file = std::fs::File::open(&args.recording)
            .with_context(|| format!("failed to open recording file {:?}", args.recording))?;
        let mut buf_reader = std::io::BufReader::new(file);
        let format = detect_format(&mut buf_reader)?;

        match format {
            LogFileFormat::Zstd => {
                let seek_table = zstd_framed::table::read_seek_table(&mut buf_reader)
                    .ok()
                    .flatten();
                let mut decoder = zstd_framed::ZstdReader::builder(buf_reader);
                if let Some(seek_table) = seek_table {
                    decoder = decoder.with_seek_table(seek_table);
                }
                let decoder = decoder.build()?;
                Box::new(decoder)
            }
            LogFileFormat::Bin => Box::new(buf_reader),
        }
    };

    let mut reader = events::reader::ProcessEventReader::new(input)?;

    let mut watcher;
    let follow_events = if args.follow {
        let (tx, rx) = std::sync::mpsc::channel();
        watcher = notify::recommended_watcher(move |event: notify::Result<notify::Event>| {
            let result = match event {
                Ok(_) => Ok(()),
                Err(err) => Err(anyhow::anyhow!(err)),
            };
            let _ = tx.send(result);
        })?;

        watcher.watch(&args.recording, notify::RecursiveMode::NonRecursive)?;

        Some(rx)
    } else {
        None
    };

    events::display::display_events(
        &mut reader,
        events::display::DisplayEventsOptions {
            limit: args.limit,
            reverse: args.reverse,
            follow_events,
        },
    )?;

    Ok(())
}

const ZSTD_FRAME_MAGIC: &[u8] = &[0x28, 0xB5, 0x2F, 0xFD];
const ZSTD_SKIPPABLE_FRAME_MAGIC: &[u8] = &[0x2A, 0x4D, 0x18];

trait ReadSeek: std::io::Read + std::io::Seek {}
impl<T: std::io::Read + std::io::Seek> ReadSeek for T {}

fn detect_format(reader: &mut impl std::io::BufRead) -> anyhow::Result<LogFileFormat> {
    let buf = reader.fill_buf()?;

    let process_event_magic = events::PROCESS_EVENT_MAGIC.as_bytes();
    let process_event_magic_partial_len = process_event_magic.len().min(buf.len());
    let process_event_magic_partial = &process_event_magic[0..process_event_magic_partial_len];
    if buf.starts_with(process_event_magic_partial) {
        return Ok(LogFileFormat::Bin);
    }

    let zstd_frame_magic_partial_len = ZSTD_FRAME_MAGIC.len().min(buf.len());
    let zstd_frame_magic_partial = &ZSTD_FRAME_MAGIC[0..zstd_frame_magic_partial_len];
    if buf.starts_with(zstd_frame_magic_partial) {
        return Ok(LogFileFormat::Zstd);
    }

    let zstd_skippable_frame_magic_partial_len = ZSTD_SKIPPABLE_FRAME_MAGIC.len().min(buf.len());
    let zstd_skippable_frame_magic_partial =
        &ZSTD_SKIPPABLE_FRAME_MAGIC[0..zstd_skippable_frame_magic_partial_len];
    if buf.starts_with(zstd_skippable_frame_magic_partial) {
        return Ok(LogFileFormat::Zstd);
    }

    anyhow::bail!("could not detect log file format");
}

#[derive(Debug, Clone, Copy)]
enum LogFileFormat {
    Zstd,
    Bin,
}
