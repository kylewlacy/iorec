use std::{borrow::Cow, collections::VecDeque, fmt::Write};

use bstr::ByteSlice;

use crate::{display_duration::DisplayDuration, output_buffer::OutputBuffer};

use super::{reader::ProcessEventReader, ProcessEvent, ProcessStream};

pub struct DisplayEventsOptions {
    pub reverse: bool,
    pub limit: Option<usize>,
    pub follow_events: Option<std::sync::mpsc::Receiver<anyhow::Result<()>>>,
}

pub fn display_events<R>(
    reader: &mut ProcessEventReader<R>,
    options: DisplayEventsOptions,
) -> anyhow::Result<()>
where
    R: std::io::Read + std::io::Seek,
{
    let mut initial_events = VecDeque::new();
    let mut spawned_at = std::time::Duration::ZERO;

    // Read the first two events first to look for the "spawned" event so
    // we can get adjust the "elapsed" durations relative to the spawn time
    // instead of the initial time. If reading forward, we queue these
    // events to avoid seeking back to the beginning (if reading reverse,
    // then those events will be read again later on).
    for _ in 0..2 {
        let event = reader.read_next_event();

        if let Ok(Some(ProcessEvent::Spawned(event))) = &event {
            spawned_at = event.elapsed;
        }

        if !options.reverse {
            initial_events.push_back(event);
        }
    }

    if options.reverse {
        reader.seek_to_end()?;
    }

    let mut output = OutputBuffer::<ProcessStream>::with_unlimited_capacity();
    let mut limit = options.limit;
    let mut reached_exited_event = false;
    loop {
        if limit == Some(0) {
            break;
        }

        // Try reading the next event (or previous if we're reading backwards)
        let pos = reader.pos();
        let event = if options.reverse {
            reader.read_previous_event()
        } else if let Some(event) = initial_events.pop_front() {
            event
        } else {
            reader.read_next_event()
        };

        // Get the event, or break or retry depending on the configured
        // options
        let event = match event {
            Ok(Some(event)) => event,
            Ok(None) => {
                // No next event, meaning we reached EOF

                // If we've already seen the "exited" event, then we're done
                if reached_exited_event {
                    break;
                }

                if let Some(follow_events) = &options.follow_events {
                    // If `--follow` was used, wait for the next notification,
                    // then retry
                    follow_events.recv()??;
                    continue;
                } else {
                    // We're at end of file, so we're done
                    break;
                }
            }
            Err(error) if error.is_unexpected_eof() => {
                // We got an "unexpected EOF" error

                if let Some(follow_events) = &options.follow_events {
                    // If `--follow` was used, wait for the next notification
                    follow_events.recv()??;

                    // Seek to the position we were at before trying to read
                    // the next event
                    reader.seek_to_pos(pos)?;

                    // Retry the read
                    continue;
                } else {
                    // Otherwise, just bubble up the error
                    return Err(error.into());
                }
            }
            Err(error) => {
                // For other kinds of errors, bubble it up
                return Err(error.into());
            }
        };

        match event {
            ProcessEvent::Description(description) => {
                if options.reverse {
                    println!();
                }

                println!("command:");
                println!();
                println!("```sh");
                let program_escaped = shell_quoted_string(&description.program.0);
                let program_separator = if description.args.is_empty() {
                    ""
                } else {
                    " \\"
                };
                println!("{program_escaped}{program_separator}");
                let num_args = description.args.len();
                for (n, arg) in description.args.iter().enumerate() {
                    let arg_escaped = shell_quoted_string(&arg.0);
                    let arg_separator = if n + 1 == num_args { "" } else { " \\" };
                    println!("  {arg_escaped}{arg_separator}");
                }
                println!("```");

                if !options.reverse {
                    println!();
                }

                if let Some(ref mut limit) = limit {
                    *limit = limit.saturating_sub(1);
                }
            }
            ProcessEvent::Spawned(event) => {
                // This should (normally) show as an elapsed duration of zero,
                // since we tried to find the "spawned" event as the basis
                // for durations
                let elapsed = event.elapsed.saturating_sub(spawned_at);
                let elapsed = DisplayDuration(elapsed);

                let preparation_elapsed = DisplayDuration(event.elapsed);

                println!(
                    "[{elapsed}] [spawned process with pid {}, preparation took {preparation_elapsed}]",
                    event.pid
                );

                if let Some(ref mut limit) = limit {
                    *limit = limit.saturating_sub(1);
                }
            }
            ProcessEvent::Data(event) => {
                if options.reverse {
                    output.prepend(event.stream, &*event.content);
                } else {
                    output.append(event.stream, &*event.content);
                }

                loop {
                    let content = if options.reverse {
                        output.pop_back()
                    } else {
                        output.pop_front()
                    };
                    let Some((_, content)) = content else {
                        break;
                    };

                    let elapsed = event.elapsed.saturating_sub(spawned_at);
                    let elapsed = DisplayDuration(elapsed);

                    let stream = match event.stream {
                        ProcessStream::Stdout => "out",
                        ProcessStream::Stderr => "err",
                        ProcessStream::Stdin => "in ",
                    };

                    for line in content.lines() {
                        let line = bstr::BStr::new(line);
                        println!("[{elapsed}] {stream} | {line}");

                        if let Some(ref mut limit) = limit {
                            *limit = limit.saturating_sub(1);
                            if *limit == 0 {
                                break;
                            }
                        }
                    }
                }
            }
            ProcessEvent::Exited(event) => {
                reached_exited_event = true;
                let elapsed = event.elapsed.saturating_sub(spawned_at);
                let elapsed = DisplayDuration(elapsed);

                match event.exit_status {
                    super::ExitStatus::Code(code) => {
                        println!("[{elapsed}] [process exited with code {code}]");
                    }
                    super::ExitStatus::Signal(signal) => {
                        println!("[{elapsed}] [process exited with signal {signal}]");
                    }
                    super::ExitStatus::Other { message } => {
                        println!("[{elapsed}] [process exited: {message}]");
                    }
                }

                if let Some(ref mut limit) = limit {
                    *limit = limit.saturating_sub(1);
                }
            }
        };
    }

    Ok(())
}

fn shell_quoted_string(bytes: &[u8]) -> Cow<str> {
    let Ok(string) = std::str::from_utf8(bytes) else {
        let quoted_string = ansi_shell_quoted_string(bytes);
        return Cow::Owned(quoted_string);
    };

    if string.bytes().all(can_be_unquoted) {
        Cow::Borrowed(string)
    } else if string.bytes().all(can_be_single_quoted) {
        let quoted_string = format!("'{string}'");
        Cow::Owned(quoted_string)
    } else {
        let quoted_string = ansi_shell_quoted_string(string.as_bytes());
        Cow::Owned(quoted_string)
    }
}

fn can_be_unquoted(byte: u8) -> bool {
    matches!(byte, b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'_' | b'+' | b'=' | b':' | b'.' | b',' | b'/' | b'^' | b'@')
}

fn can_be_single_quoted(byte: u8) -> bool {
    can_be_unquoted(byte)
        || matches!(
            byte,
            b'\\'
                | b'"'
                | b'~'
                | b'!'
                | b'#'
                | b'$'
                | b'%'
                | b'&'
                | b'*'
                | b'('
                | b')'
                | b'{'
                | b'}'
                | b'['
                | b']'
                | b'|'
                | b';'
                | b'<'
                | b'>'
                | b'?'
                | b' '
        )
}

fn ansi_shell_quoted_string(bytes: &[u8]) -> String {
    let mut result = "$'".to_string();

    for byte in bytes {
        if *byte == b'\\' {
            result += "\\";
        } else if can_be_single_quoted(*byte) {
            result.push(*byte as char);
        } else {
            write!(result, "\\x{byte:02x}").unwrap();
        }
    }

    result
}
