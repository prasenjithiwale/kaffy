//! Kerberos (SASL/GSSAPI) support.
//!
//! The brokers' tickets come from the user's ticket cache (`kinit` before starting
//! kaffy), or, when the profile names a keytab, from a `kinit` that kaffy runs
//! itself: once before connecting, then every half hour while it runs.
//!
//! kaffy runs `kinit` rather than letting librdkafka do it
//! (`sasl.kerberos.kinit.cmd`) for three reasons: librdkafka passes the principal
//! and keytab through `sh -c`, so a hostile value would run as a command; its
//! output goes straight to the terminal and would corrupt the screen; and a
//! failure there is invisible, where here it becomes an error message. The profile
//! turns librdkafka's own refresh off (see `kaffy-config`).
//!
//! The GSSAPI code itself is in Cyrus SASL, linked in by the `gssapi` and
//! `gssapi-vendored` features. Builds without them refuse Kerberos profiles.

use std::ffi::OsStr;
use std::io::Read;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use kaffy_config::{KerberosLogin, Profile};
use tokio::sync::mpsc;

use crate::{Error, Event};

/// Whether this build can speak GSSAPI.
pub const SUPPORTED: bool = cfg!(feature = "gssapi");

/// Tickets usually live for hours; a keytab login is cheap, so renew well within that.
const RELOGIN_EVERY: Duration = Duration::from_secs(30 * 60);
const TICKET_CHECK_EVERY: Duration = Duration::from_secs(60);
/// A KDC that doesn't answer shouldn't hold kaffy up for kinit's own long timeouts.
const KINIT_TIMEOUT: Duration = Duration::from_secs(30);

/// Fails with a clear message when the profile needs Kerberos and this build has none.
pub fn check_supported(profile: &Profile) -> Result<(), Error> {
    if profile.uses_gssapi() && !SUPPORTED {
        return Err(Error::Auth(
            "this build of kaffy doesn't include Kerberos support (SASL/GSSAPI). Use the release \
             download, or build it yourself with `cargo install kaffy --features gssapi` \
             (needs the libsasl2 development files; see the README)"
                .to_owned(),
        ));
    }
    Ok(())
}

/// Whether the credential cache holds a valid ticket, by `klist -s` (both MIT and Heimdal
/// have it). `None` when `klist` isn't installed, so the check can't be made.
pub fn has_ticket() -> Option<bool> {
    Command::new("klist")
        .arg("-s")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .ok()
        .map(|status| status.success())
}

const NO_TICKET: &str = "no valid Kerberos ticket found (`klist` shows none): run `kinit <your principal>` \
    first, or add principal and keytab to the profile's [sasl] so kaffy logs in itself";

/// For a ticket-cache profile: fails now, in plain words, when there is no ticket.
/// Without this the first sign would be an opaque "broker transport failure".
pub fn require_ticket(profile: &Profile) -> Result<(), Error> {
    if uses_ticket_cache(profile) && has_ticket() == Some(false) {
        return Err(Error::Auth(NO_TICKET.to_owned()));
    }
    Ok(())
}

/// A GSSAPI profile that relies on tickets the user got. A custom kinit command is the
/// user's own way to get them, so kaffy doesn't second-guess those.
pub fn uses_ticket_cache(profile: &Profile) -> bool {
    profile.uses_gssapi()
        && profile.kerberos_login().is_none()
        && !profile.librdkafka.contains_key("sasl.kerberos.kinit.cmd")
}

/// Logs in with the keytab, with `kinit` found on `$PATH`.
pub fn login(login: &KerberosLogin) -> Result<(), String> {
    run_kinit(OsStr::new("kinit"), login, KINIT_TIMEOUT)
}

/// Runs `<program> -k -t <keytab> <principal>` directly, without a shell, and
/// turns a failure into a message that includes what kinit said.
fn run_kinit(program: &OsStr, login: &KerberosLogin, timeout: Duration) -> Result<(), String> {
    let mut child = Command::new(program)
        .arg("-k")
        .arg("-t")
        .arg(&login.keytab)
        .arg(&login.principal)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| match e.kind() {
            std::io::ErrorKind::NotFound => {
                "Kerberos login needs the `kinit` command, which isn't installed \
                 (krb5-user or krb5-workstation). Install it, or log in yourself and remove \
                 principal and keytab from the profile's [sasl]"
                    .to_owned()
            }
            _ => format!("could not run kinit: {e}"),
        })?;
    let start = Instant::now();
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if start.elapsed() > timeout => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!(
                    "kinit for {} didn't finish in {}s: is the KDC reachable?",
                    login.principal,
                    timeout.as_secs()
                ));
            }
            Ok(None) => std::thread::sleep(Duration::from_millis(20)),
            Err(e) => return Err(format!("waiting for kinit: {e}")),
        }
    };
    if status.success() {
        return Ok(());
    }
    let mut said = String::new();
    if let Some(mut stderr) = child.stderr.take() {
        let _ = stderr.read_to_string(&mut said);
    }
    if said.trim().is_empty() {
        if let Some(mut stdout) = child.stdout.take() {
            let _ = stdout.read_to_string(&mut said);
        }
    }
    let said = said.trim();
    Err(format!(
        "kinit for {} with keytab {} failed ({status}){}{said}",
        login.principal,
        display_path(&login.keytab),
        if said.is_empty() { "" } else { ": " },
    ))
}

fn display_path(path: &Path) -> String {
    path.display().to_string()
}

/// For a ticket-cache profile: tells the UI when the ticket runs out (once), and when it is
/// back. librdkafka picks up a new ticket on its next connection by itself.
pub async fn watch_ticket(events: mpsc::Sender<Event>) {
    let mut had_ticket = true;
    loop {
        tokio::time::sleep(TICKET_CHECK_EVERY).await;
        let Ok(Some(has)) = tokio::task::spawn_blocking(has_ticket).await else {
            continue;
        };
        if has == had_ticket {
            continue;
        }
        had_ticket = has;
        if !has {
            let message = format!("the Kerberos ticket has expired: {NO_TICKET}");
            tracing::warn!("{message}");
            if events.send(Event::Error(message)).await.is_err() {
                return;
            }
        }
    }
}

/// Logs in again every [`RELOGIN_EVERY`] and reports a failure as an error event,
/// until the UI goes away.
pub async fn keep_logged_in(login: KerberosLogin, events: mpsc::Sender<Event>) {
    let mut ticker = tokio::time::interval(RELOGIN_EVERY);
    ticker.tick().await; // the first tick is immediate; spawn() already logged in
    loop {
        ticker.tick().await;
        let login = login.clone();
        let result = tokio::task::spawn_blocking(move || self::login(&login)).await;
        let message = match result {
            Ok(Ok(())) => continue,
            Ok(Err(message)) => message,
            Err(e) => format!("kinit task failed: {e}"),
        };
        tracing::warn!("Kerberos login failed: {message}");
        if events.send(Event::Error(message)).await.is_err() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;

    use super::*;

    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("kaffy-krb-{name}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// A stand-in for `kinit`: a shell script with the given body.
    fn fake_kinit(dir: &Path, body: &str) -> PathBuf {
        let path = dir.join("kinit");
        std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    fn login_for(keytab: &str) -> KerberosLogin {
        KerberosLogin {
            principal: "kaffy@EXAMPLE.COM".to_owned(),
            keytab: PathBuf::from(keytab),
        }
    }

    #[test]
    fn passes_arguments_without_a_shell() {
        let dir = scratch("args");
        let record = dir.join("args.txt");
        let kinit = fake_kinit(
            &dir,
            &format!("printf '%s\\n' \"$@\" > '{}'", record.display()),
        );
        // A path full of shell syntax must arrive as one literal argument.
        let nasty = format!(
            "{}/a b';touch pwned;'$(touch pwned2)`touch pwned3`",
            dir.display()
        );
        run_kinit(kinit.as_os_str(), &login_for(&nasty), KINIT_TIMEOUT).unwrap();
        let args = std::fs::read_to_string(&record).unwrap();
        assert_eq!(
            args.lines().collect::<Vec<_>>(),
            ["-k", "-t", nasty.as_str(), "kaffy@EXAMPLE.COM"]
        );
        for marker in ["pwned", "pwned2", "pwned3"] {
            assert!(!Path::new(marker).exists() && !dir.join(marker).exists());
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn failure_includes_what_kinit_said() {
        let dir = scratch("fail");
        let kinit = fake_kinit(
            &dir,
            "echo 'kinit: Keytab contains no suitable keys for kaffy@EXAMPLE.COM' >&2; exit 1",
        );
        let err = run_kinit(kinit.as_os_str(), &login_for("/k.keytab"), KINIT_TIMEOUT).unwrap_err();
        assert!(err.contains("kaffy@EXAMPLE.COM"), "{err}");
        assert!(err.contains("/k.keytab"), "{err}");
        assert!(err.contains("Keytab contains no suitable keys"), "{err}");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_missing_kinit_says_how_to_fix_it() {
        let err = run_kinit(
            OsStr::new("/nonexistent/kinit"),
            &login_for("/k"),
            KINIT_TIMEOUT,
        )
        .unwrap_err();
        assert!(err.contains("`kinit` command"), "{err}");
    }

    #[test]
    fn a_hanging_kinit_times_out() {
        let dir = scratch("hang");
        let kinit = fake_kinit(&dir, "sleep 30");
        let start = Instant::now();
        let err = run_kinit(
            kinit.as_os_str(),
            &login_for("/k"),
            Duration::from_millis(300),
        )
        .unwrap_err();
        assert!(err.contains("KDC"), "{err}");
        assert!(start.elapsed() < Duration::from_secs(5));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn builds_without_the_feature_refuse_kerberos_profiles() {
        let config = kaffy_config::Config::from_toml_str(
            "[profiles.k]\nbootstrap_servers = \"b:9094\"\nsecurity_protocol = \"sasl_ssl\"\nsasl = { mechanism = \"GSSAPI\" }\n\
             [profiles.p]\nbootstrap_servers = \"b:9092\"\n",
        )
        .unwrap();
        let kerberos = check_supported(config.profile(Some("k")).unwrap());
        if SUPPORTED {
            assert!(kerberos.is_ok());
        } else {
            let message = kerberos.unwrap_err().to_string();
            assert!(
                message.contains("doesn't include Kerberos support"),
                "{message}"
            );
        }
        assert!(check_supported(config.profile(Some("p")).unwrap()).is_ok());
    }
}
