use std::env;
use std::ffi::CString;
use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, Write};
use std::os::unix::io::{IntoRawFd, RawFd};

use nix::sys::wait::{waitpid, WaitStatus, WaitPidFlag};
use nix::unistd::{close, dup2, execvp, fork, pipe, ForkResult, Pid};

// ─── Data Structures ─────────────────────────────────────────────────────────

/// Represents the fully parsed command line.
#[derive(Debug)]
struct CommandLine {
    /// The individual pipe-separated commands (each as a raw string).
    commands: Vec<String>,
    /// Optional input-redirect filename (only for the first command).
    input_file: Option<String>,
    /// Optional output-redirect filename (only for the last command).
    output_file: Option<String>,
    /// Whether to run the whole pipeline in the background.
    background: bool,
}

/// Possible outcomes of processing one line of input.
enum Status {
    Continue,
    Exit,
}

// ─── Parsing ─────────────────────────────────────────────────────────────────

/// Parse one input line into a `CommandLine`.
fn parse_line(raw: &str) -> CommandLine {
    let mut line = raw.trim().to_string();
    let mut background = false;

    // 1. Check for trailing `&` (background).
    if line.ends_with('&') {
        background = true;
        line = line[..line.len() - 1].trim().to_string();
    }

    // 2. Split on `|`.
    let mut commands: Vec<String> = line
        .split('|')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();

    if commands.is_empty() {
        return CommandLine {
            commands,
            input_file: None,
            output_file: None,
            background,
        };
    }

    // 3. Check last command for output redirection `>`.
    let mut output_file: Option<String> = None;
    if let Some(last) = commands.last_mut() {
        if let Some(pos) = last.find('>') {
            let filename = last[pos + 1..].trim().to_string();
            *last = last[..pos].trim().to_string();
            if !filename.is_empty() {
                output_file = Some(filename);
            }
        }
    }

    // 4. Check first command for input redirection `<`.
    let mut input_file: Option<String> = None;
    if let Some(first) = commands.first_mut() {
        if let Some(pos) = first.find('<') {
            let filename = first[pos + 1..].trim().to_string();
            *first = first[..pos].trim().to_string();
            if !filename.is_empty() {
                input_file = Some(filename);
            }
        }
    }

    CommandLine {
        commands,
        input_file,
        output_file,
        background,
    }
}

// ─── Helpers ─────────────────────────────────────────────────────────────────

/// Convert a command string into a Vec<CString> suitable for `execvp`.
fn externalize(command: &str) -> Vec<CString> {
    command
        .split_whitespace()
        .map(|s| CString::new(s).unwrap())
        .collect()
}

/// Print the current working directory prompt.
fn print_prompt() {
    let cwd = env::current_dir()
        .map(|p| p.display().to_string())
        .unwrap_or_else(|_| "?".to_string());
    print!("vssh {}$ ", cwd);
    io::stdout().flush().ok();
}

// ─── Execution ───────────────────────────────────────────────────────────────

/// Execute a single command (no pipes) with optional fd redirects.
/// `input_fd`  – raw fd to use as stdin  (or -1 to leave unchanged).
/// `output_fd` – raw fd to use as stdout (or -1 to leave unchanged).
/// This function is called from inside the child after fork.
fn exec_command(command: &str, input_fd: RawFd, output_fd: RawFd) {
    // Redirect input if needed.
    if input_fd != libc::STDIN_FILENO {
        if let Err(e) = dup2(input_fd, libc::STDIN_FILENO) {
            eprintln!("vssh: dup2 stdin: {}", e);
            std::process::exit(1);
        }
        let _ = close(input_fd);
    }

    // Redirect output if needed.
    if output_fd != libc::STDOUT_FILENO {
        if let Err(e) = dup2(output_fd, libc::STDOUT_FILENO) {
            eprintln!("vssh: dup2 stdout: {}", e);
            std::process::exit(1);
        }
        let _ = close(output_fd);
    }

    let args = externalize(command);
    if args.is_empty() {
        std::process::exit(0);
    }

    // `execvp` will never return on success. If it returns, it's an error.
    let e = execvp::<CString>(&args[0], &args).unwrap_err();
    eprintln!("vssh: {}: {}", command.split_whitespace().next().unwrap_or(""), e);
    std::process::exit(1);
}

/// Execute a pipeline stage: forks a child that runs `command` writing to
/// `output_fd`, while the parent (which will run earlier commands) reads from
/// the returned read-end of a new pipe.
///
/// Returns the read-end fd that the preceding command should write into
/// (i.e., the new "current input" for the next stage to the left).
fn pipeline_stage(command: &str, output_fd: RawFd) -> anyhow::Result<RawFd> {
    // `pipe()` returns `OwnedFd`s, which are wrappers that auto-close.
    let (pipe_read, pipe_write) = pipe()?;

    match unsafe { fork()? } {
        ForkResult::Parent { child: _ } => {
            // This is the parent process, which is responsible for setting up
            // the *preceding* command in the pipeline (the one to the left).
            // The child will read from `pipe_read`, so the parent doesn't need it.
            drop(pipe_read);
            // Return the raw fd for the write-end, relinquishing ownership.
            // The caller is now responsible for this fd.
            Ok(pipe_write.into_raw_fd())
        }
        ForkResult::Child => {
            // Child executes the current command.
            drop(pipe_write); // This child doesn't write to the pipe.
            exec_command(command, pipe_read.into_raw_fd(), output_fd);
            unreachable!()
        }
    }
}

/// Run the full pipeline described by `cmd_line`.
/// This is called from within a forked child of the shell.
fn run_pipeline(cmd_line: &CommandLine) {
    let cmds = &cmd_line.commands;
    if cmds.is_empty() {
        std::process::exit(0);
    }

    // Determine the initial input fd.
    let initial_input_fd: RawFd = if let Some(ref path) = cmd_line.input_file {
        match File::open(path) {
            Ok(f) => f.into_raw_fd(),
            Err(e) => {
                eprintln!("vssh: {}: {}", path, e);
                std::process::exit(1);
            }
        }
    } else {
        libc::STDIN_FILENO
    };

    // Determine the final output fd.
    let final_output_fd: RawFd = if let Some(ref path) = cmd_line.output_file {
        match OpenOptions::new().write(true).create(true).truncate(true).open(path) {
            Ok(f) => f.into_raw_fd(),
            Err(e) => {
                eprintln!("vssh: {}: {}", path, e);
                std::process::exit(1);
            }
        }
    } else {
        libc::STDOUT_FILENO
    };

    if cmds.len() == 1 {
        // Simple case: no pipes.
        exec_command(&cmds[0], initial_input_fd, final_output_fd);
        unreachable!();
    }

    // Multiple commands – build the pipeline right-to-left.
    // `current_output` starts as the final output fd.
    let mut current_output = final_output_fd;

    // Iterate from the last command down to index 1 (not index 0).
    for i in (1..cmds.len()).rev() {
        match pipeline_stage(&cmds[i], current_output) {
            Ok(new_write_end) => {
                // The write-end of the pipe becomes the output for the preceding cmd.
                current_output = new_write_end;
            }
            Err(e) => {
                eprintln!("vssh: fork: {}", e);
                std::process::exit(1);
            }
        }
    }

    // Now handle the first command (index 0) directly in this process.
    exec_command(&cmds[0], initial_input_fd, current_output);
    unreachable!();
}

/// Fork and run the pipeline; wait (or not) depending on background flag.
fn execute(cmd_line: &CommandLine) -> anyhow::Result<()> {
    match unsafe { fork()? } {
        ForkResult::Parent { child } => {
            if cmd_line.background {
                println!("Starting background process {}", child);
            } else {
                // Block until the child process terminates.
                if let Err(e) = waitpid(child, None) {
                    eprintln!("vssh: waitpid: {}", e);
                }
            }
        }
        ForkResult::Child => {
            run_pipeline(cmd_line);
            unreachable!();
        }
    }
    Ok(())
}

// ─── Main Loop ───────────────────────────────────────────────────────────────

/// Process one line of input and return whether to continue or exit.
fn process_next_line(line: &str) -> anyhow::Result<Status> {
    let trimmed = line.trim();

    if trimmed.is_empty() {
        return Ok(Status::Continue);
    }

    if trimmed == "exit" {
        return Ok(Status::Exit);
    }

    // Handle `cd [dir]`
    if trimmed == "cd" || trimmed.starts_with("cd ") {
        let dir = trimmed[2..].trim();
        let target = if dir.is_empty() {
            env::var("HOME").unwrap_or_else(|_| "/".to_string())
        } else {
            dir.to_string()
        };
        if let Err(e) = env::set_current_dir(&target) {
            eprintln!("vssh: cd: {}: {}", target, e);
        }
        return Ok(Status::Continue);
    }

    // Reap any finished background children (best-effort, non-blocking).
    loop {
        match waitpid(Pid::from_raw(-1), Some(WaitPidFlag::WNOHANG)) {
            Ok(WaitStatus::StillAlive) | Err(_) => break,
            Ok(_) => continue,
        }
    }

    let cmd_line = parse_line(trimmed);
    if cmd_line.commands.is_empty() {
        return Ok(Status::Continue);
    }

    execute(&cmd_line)?;
    Ok(Status::Continue)
}

fn main() {
    let stdin = io::stdin();
    let mut lines = stdin.lock().lines();

    loop {
        print_prompt();

        match lines.next() {
            None => break, // EOF
            Some(Ok(line)) => match process_next_line(&line) {
                Ok(Status::Exit) => break,
                Ok(Status::Continue) => {}
                Err(e) => eprintln!("vssh: {}", e),
            },
            Some(Err(e)) => {
                eprintln!("vssh: read error: {}", e);
                break;
            }
        }
    }
}

// ─── libc constants (avoid pulling in the full libc crate) ───────────────────
mod libc {
    pub const STDIN_FILENO: i32 = 0;
    pub const STDOUT_FILENO: i32 = 1;
}
