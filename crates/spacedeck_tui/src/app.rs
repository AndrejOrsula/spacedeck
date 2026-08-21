//! Cockpit state, and every transition it can make.
//!
//! Deliberately free of both ratatui and any transport: the state machine is
//! plain data, so a test can drive it with key presses and assert on what it
//! became without a terminal or a fleet. Rendering reads this and nothing else.

use crate::ops::{JobRow, LogChunk, RunRow, SyncRow};
use spacedeck::telemetry::HostSample;

/// The five screens.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum View {
    /// Host grid: reachability, load, memory, disk, GPU.
    #[default]
    Fleet,
    /// Queue, active and recent jobs.
    Jobs,
    /// One job's output, tailed by offset.
    Logs,
    /// Interactive fan-out.
    Run,
    /// Sync profiles.
    Sync,
}

impl View {
    /// Every view, in tab order.
    pub const ALL: [Self; 5] = [Self::Fleet, Self::Jobs, Self::Logs, Self::Run, Self::Sync];

    /// The tab label.
    #[must_use]
    pub fn title(self) -> &'static str {
        match self {
            Self::Fleet => "Fleet",
            Self::Jobs => "Jobs",
            Self::Logs => "Logs",
            Self::Run => "Run",
            Self::Sync => "Sync",
        }
    }

    /// The next view, wrapping.
    #[must_use]
    pub fn next(self) -> Self {
        let index = Self::ALL.iter().position(|v| *v == self).unwrap_or(0);
        Self::ALL[(index + 1) % Self::ALL.len()]
    }

    /// The previous view, wrapping.
    #[must_use]
    pub fn previous(self) -> Self {
        let index = Self::ALL.iter().position(|v| *v == self).unwrap_or(0);
        Self::ALL[(index + Self::ALL.len() - 1) % Self::ALL.len()]
    }
}

/// What the cockpit wants done, after a key press.
///
/// The event loop performs these; the state machine only ever *asks*. Keeping
/// the two apart is what makes every key binding testable without a fleet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Effect {
    /// Nothing to do.
    None,
    /// Leave.
    Quit,
    /// Re-read the fleet snapshot.
    RefreshFleet,
    /// Re-read the job table.
    RefreshJobs,
    /// Read more of the selected job's log.
    FetchLogs,
    /// Run the typed command on the typed host set.
    Run {
        /// The host-set expression.
        host_set: String,
        /// The command, split on whitespace.
        command: Vec<String>,
    },
    /// Stop the selected job.
    Cancel {
        /// Which job.
        job: String,
    },
}

/// Which field the run view is typing into.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RunField {
    /// The host-set expression.
    #[default]
    Hosts,
    /// The command.
    Command,
}

/// The whole cockpit.
#[derive(Debug, Default)]
pub struct App {
    /// Which screen is showing.
    pub view: View,
    /// The last fleet snapshot.
    pub hosts: Vec<HostSample>,
    /// The last job table.
    pub jobs: Vec<JobRow>,
    /// The configured sync profiles.
    pub profiles: Vec<SyncRow>,
    /// The last fan-out's folded answers.
    pub run_results: Vec<RunRow>,
    /// Selected row in the jobs view.
    pub job_cursor: usize,
    /// Selected row in the fleet view.
    pub host_cursor: usize,
    /// The job whose log is showing.
    pub log_job: Option<String>,
    /// That log's accumulated text.
    pub log_text: String,
    /// Where to read the log from next.
    pub log_offset: u64,
    /// The generation the accumulated text belongs to.
    pub log_generation: u64,
    /// Whether the log view follows new output.
    pub follow: bool,
    /// The run view's host-set field.
    pub run_hosts: String,
    /// The run view's command field.
    pub run_command: String,
    /// Which run field has focus.
    pub run_field: RunField,
    /// The message on the status line.
    pub status: String,
    /// Whether a request is outstanding.
    pub busy: bool,
    /// Set when the cockpit should exit.
    pub quit: bool,
}

impl App {
    /// A cockpit showing the fleet, with nothing loaded yet.
    #[must_use]
    pub fn new(profiles: Vec<SyncRow>) -> Self {
        Self {
            profiles,
            run_hosts: "@all".to_owned(),
            follow: true,
            status: "loading".to_owned(),
            ..Self::default()
        }
    }

    /// The job under the cursor.
    #[must_use]
    pub fn selected_job(&self) -> Option<&JobRow> {
        self.jobs.get(self.job_cursor)
    }

    /// Applies a key press, returning what the event loop should do.
    ///
    /// The run view swallows printable characters, because a cockpit where
    /// typing `q` into a command field quits is a cockpit that eats work.
    pub fn on_key(&mut self, key: Key) -> Effect {
        if self.view == View::Run && Self::handles_text(key) {
            return self.type_into_run(key);
        }
        match key {
            Key::Char('q') | Key::Esc => {
                self.quit = true;
                Effect::Quit
            }
            Key::Tab => {
                self.view = self.view.next();
                self.on_enter_view()
            }
            Key::BackTab => {
                self.view = self.view.previous();
                self.on_enter_view()
            }
            Key::Char(digit @ '1'..='5') => {
                let index = digit as usize - '1' as usize;
                self.view = View::ALL[index];
                self.on_enter_view()
            }
            Key::Down | Key::Char('j') => {
                self.move_cursor(1);
                Effect::None
            }
            Key::Up | Key::Char('k') => {
                self.move_cursor(-1);
                Effect::None
            }
            Key::Char('r') => self.on_enter_view(),
            Key::Char('f') if self.view == View::Logs => {
                self.follow = !self.follow;
                let label = if self.follow { "following" } else { "paused" };
                label.clone_into(&mut self.status);
                Effect::None
            }
            Key::Char('c') if self.view == View::Jobs => match self.selected_job() {
                Some(job) => Effect::Cancel {
                    job: job.id.clone(),
                },
                None => Effect::None,
            },
            Key::Enter => self.on_enter(),
            _ => Effect::None,
        }
    }

    /// Whether this key is text the run view should capture.
    fn handles_text(key: Key) -> bool {
        matches!(key, Key::Char(_) | Key::Backspace)
    }

    fn type_into_run(&mut self, key: Key) -> Effect {
        let field = match self.run_field {
            RunField::Hosts => &mut self.run_hosts,
            RunField::Command => &mut self.run_command,
        };
        match key {
            Key::Char(c) => field.push(c),
            Key::Backspace => {
                field.pop();
            }
            _ => {}
        }
        Effect::None
    }

    /// What entering a view should load.
    fn on_enter_view(&mut self) -> Effect {
        match self.view {
            View::Fleet => Effect::RefreshFleet,
            View::Jobs => Effect::RefreshJobs,
            View::Logs => {
                if self.log_job.is_some() {
                    Effect::FetchLogs
                } else {
                    "no job selected — pick one on the Jobs tab and press Enter"
                        .clone_into(&mut self.status);
                    Effect::None
                }
            }
            View::Run | View::Sync => Effect::None,
        }
    }

    fn on_enter(&mut self) -> Effect {
        match self.view {
            View::Jobs => match self.selected_job() {
                Some(job) => {
                    let id = job.id.clone();
                    // A different job means a different log, so the accumulated
                    // text and the offset both start over — appending the new
                    // job's output to the old job's is the obvious bug here.
                    if self.log_job.as_deref() != Some(id.as_str()) {
                        self.log_text.clear();
                        self.log_offset = 0;
                        self.log_generation = 0;
                    }
                    self.log_job = Some(id);
                    self.view = View::Logs;
                    Effect::FetchLogs
                }
                None => Effect::None,
            },
            View::Run => {
                let command: Vec<String> = self
                    .run_command
                    .split_whitespace()
                    .map(ToOwned::to_owned)
                    .collect();
                if command.is_empty() {
                    "type a command first".clone_into(&mut self.status);
                    return Effect::None;
                }
                Effect::Run {
                    host_set: self.run_hosts.clone(),
                    command,
                }
            }
            _ => Effect::None,
        }
    }

    fn move_cursor(&mut self, delta: isize) {
        let (cursor, len) = match self.view {
            View::Jobs => (&mut self.job_cursor, self.jobs.len()),
            View::Fleet => (&mut self.host_cursor, self.hosts.len()),
            _ => return,
        };
        if len == 0 {
            *cursor = 0;
            return;
        }
        // Saturating rather than wrapping: a list that jumps from the bottom to
        // the top on one keypress is how an operator cancels the wrong job.
        let next = isize::try_from(*cursor).unwrap_or(0) + delta;
        let clamped = next.clamp(0, isize::try_from(len - 1).unwrap_or(0));
        *cursor = usize::try_from(clamped).unwrap_or(0);
    }

    /// Switches focus between the run view's two fields.
    pub fn toggle_run_field(&mut self) {
        self.run_field = match self.run_field {
            RunField::Hosts => RunField::Command,
            RunField::Command => RunField::Hosts,
        };
    }

    /// Folds a fetched log slice into the accumulated text.
    ///
    /// A changed generation means the log was trimmed at its cap or the payload
    /// truncated its own file, so the accumulated text and the offset both mean
    /// nothing. Saying so and starting over beats splicing new bytes onto stale
    /// ones and rendering a log that never existed.
    pub fn absorb_logs(&mut self, chunk: &LogChunk) {
        if chunk.generation != self.log_generation && !self.log_text.is_empty() {
            self.log_text.clear();
            self.log_offset = 0;
            "the log was trimmed; showing it from the start".clone_into(&mut self.status);
        }
        self.log_generation = chunk.generation;
        self.log_text.push_str(&chunk.text);
        self.log_offset = chunk.next_offset;
    }

    /// Records a fleet snapshot, keeping the cursor inside the list.
    pub fn absorb_fleet(&mut self, hosts: Vec<HostSample>) {
        self.hosts = hosts;
        self.host_cursor = self.host_cursor.min(self.hosts.len().saturating_sub(1));
    }

    /// Records a job table, keeping the cursor inside the list.
    pub fn absorb_jobs(&mut self, jobs: Vec<JobRow>) {
        self.jobs = jobs;
        self.job_cursor = self.job_cursor.min(self.jobs.len().saturating_sub(1));
    }
}

/// The key presses the cockpit understands.
///
/// A small enum rather than crossterm's own type, so the state machine can be
/// driven from a test — and so a WASM build with a different event source has
/// something to map onto.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Key {
    /// A printable character.
    Char(char),
    /// Enter.
    Enter,
    /// Escape.
    Esc,
    /// Tab.
    Tab,
    /// Shift-Tab.
    BackTab,
    /// Backspace.
    Backspace,
    /// Arrow up.
    Up,
    /// Arrow down.
    Down,
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    fn job(id: &str) -> JobRow {
        JobRow {
            id: id.to_owned(),
            host: "edge".to_owned(),
            tag: None,
            manifest: None,
            status: spacedeck::job::JobStatus::Running,
        }
    }

    fn app() -> App {
        let mut app = App::new(Vec::new());
        app.jobs = vec![job("sd-a"), job("sd-b"), job("sd-c")];
        app
    }

    #[test]
    fn tab_cycles_through_every_view_and_comes_back() {
        let mut app = app();
        let mut seen = vec![app.view];
        for _ in 0..View::ALL.len() {
            app.on_key(Key::Tab);
            seen.push(app.view);
        }
        assert_eq!(seen.first(), seen.last());
        assert_eq!(seen.len() - 1, View::ALL.len());
    }

    #[test]
    fn the_cursor_stops_at_the_ends_rather_than_wrapping() {
        // A list that jumps from the bottom to the top on one keypress is how
        // an operator cancels the wrong job.
        let mut app = app();
        app.view = View::Jobs;
        for _ in 0..10 {
            app.on_key(Key::Down);
        }
        assert_eq!(app.job_cursor, 2);
        for _ in 0..10 {
            app.on_key(Key::Up);
        }
        assert_eq!(app.job_cursor, 0);
    }

    #[test]
    fn typing_in_the_run_view_does_not_quit() {
        // The bug this exists for: a cockpit where typing `q` into a command
        // field exits and eats what you were writing.
        let mut app = app();
        app.view = View::Run;
        for c in "uname -sq".chars() {
            app.on_key(Key::Char(c));
        }
        assert!(!app.quit);
        assert_eq!(app.run_command, "");
        app.toggle_run_field();
        for c in "hostname".chars() {
            app.on_key(Key::Char(c));
        }
        assert_eq!(app.run_command, "hostname");
        assert_eq!(app.run_hosts, "@alluname -sq");
    }

    #[test]
    fn q_quits_everywhere_else() {
        for view in View::ALL {
            if view == View::Run {
                continue;
            }
            let mut app = app();
            app.view = view;
            assert_eq!(app.on_key(Key::Char('q')), Effect::Quit, "{view:?}");
        }
    }

    #[test]
    fn enter_on_a_job_opens_its_log_and_resets_the_offset() {
        let mut app = app();
        app.view = View::Jobs;
        app.job_cursor = 1;
        app.log_job = Some("sd-a".to_owned());
        app.log_text = "old output".to_owned();
        app.log_offset = 400;

        assert_eq!(app.on_key(Key::Enter), Effect::FetchLogs);
        assert_eq!(app.view, View::Logs);
        assert_eq!(app.log_job.as_deref(), Some("sd-b"));
        // A different job means a different log; appending one to the other is
        // the obvious bug here.
        assert!(app.log_text.is_empty());
        assert_eq!(app.log_offset, 0);
    }

    #[test]
    fn reopening_the_same_job_keeps_what_was_already_read() {
        let mut app = app();
        app.view = View::Jobs;
        app.log_job = Some("sd-a".to_owned());
        app.log_text = "already here".to_owned();
        app.log_offset = 12;
        app.on_key(Key::Enter);
        assert_eq!(app.log_text, "already here");
        assert_eq!(app.log_offset, 12);
    }

    #[test]
    fn a_log_slice_appends_and_advances_the_offset() {
        let mut app = app();
        app.absorb_logs(&LogChunk {
            text: "first\n".to_owned(),
            next_offset: 6,
            generation: 0,
        });
        app.absorb_logs(&LogChunk {
            text: "second\n".to_owned(),
            next_offset: 13,
            generation: 0,
        });
        assert_eq!(app.log_text, "first\nsecond\n");
        assert_eq!(app.log_offset, 13);
    }

    #[test]
    fn a_rotated_log_starts_over_instead_of_splicing() {
        // Splicing new bytes onto stale ones renders a log that never existed.
        let mut app = app();
        app.absorb_logs(&LogChunk {
            text: "old\n".to_owned(),
            next_offset: 4,
            generation: 0,
        });
        app.absorb_logs(&LogChunk {
            text: "new\n".to_owned(),
            next_offset: 4,
            generation: 1,
        });
        assert_eq!(app.log_text, "new\n");
        assert!(app.status.contains("trimmed"), "{}", app.status);
    }

    #[test]
    fn cancel_names_the_selected_job_and_nothing_else() {
        let mut app = app();
        app.view = View::Jobs;
        app.job_cursor = 2;
        assert_eq!(
            app.on_key(Key::Char('c')),
            Effect::Cancel {
                job: "sd-c".to_owned()
            }
        );
        // And it is inert on views where there is no job to mean.
        app.view = View::Fleet;
        assert_eq!(app.on_key(Key::Char('c')), Effect::None);
    }

    #[test]
    fn an_empty_command_is_refused_rather_than_run() {
        let mut app = app();
        app.view = View::Run;
        app.run_command = "   ".to_owned();
        assert_eq!(app.on_key(Key::Enter), Effect::None);
        assert!(app.status.contains("command"), "{}", app.status);
    }

    #[test]
    fn a_shrinking_job_table_does_not_leave_the_cursor_past_the_end() {
        let mut app = app();
        app.job_cursor = 2;
        app.absorb_jobs(vec![job("sd-a")]);
        assert_eq!(app.job_cursor, 0);
        app.absorb_jobs(Vec::new());
        assert_eq!(app.job_cursor, 0);
        assert!(app.selected_job().is_none());
    }

    #[test]
    fn number_keys_jump_straight_to_a_view() {
        let mut app = app();
        app.on_key(Key::Char('3'));
        assert_eq!(app.view, View::Logs);
        app.on_key(Key::Char('1'));
        assert_eq!(app.view, View::Fleet);
    }

    #[test]
    fn opening_logs_with_no_job_selected_says_so_rather_than_showing_nothing() {
        let mut app = App::new(Vec::new());
        app.on_key(Key::Char('3'));
        assert_eq!(app.view, View::Logs);
        assert!(app.status.contains("no job selected"), "{}", app.status);
    }
}
