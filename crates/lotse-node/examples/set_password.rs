//! Sets a user's password as an admin with a client certificate, retrying until the cluster answers: how
//! `tests/kafka-clients/run.sh` makes the users its Kafka clients sign in as. The user gets both SCRAM credentials,
//! SCRAM-SHA-512's and SCRAM-SHA-256's (the second kept from cluster version 0.5, ADR 0157), so it signs in with
//! SCRAM-SHA-512, SCRAM-SHA-256 or PLAIN. The `lotse` binary has no command for it; the console and the client
//! libraries set passwords.
//!
//! usage: set_password --config <cluster.toml> --cert <file> --key <file> --user <name>, the password in
//! LOTSE_PASSWORD.

use std::path::PathBuf;
use std::time::Duration;

use lotse_node::config::ClusterFile;

/// How many times it asks, a second apart: the cluster may take a while to elect its metadata group's leader.
const ATTEMPTS: u32 = 120;

fn main() -> Result<(), String> {
    let mut args = std::env::args().skip(1);
    let (mut config, mut cert, mut key, mut user) = (None, None, None, None);
    while let Some(flag) = args.next() {
        let value = args.next().ok_or_else(|| format!("{flag} needs a value"))?;
        match flag.as_str() {
            "--config" => config = Some(PathBuf::from(value)),
            "--cert" => cert = Some(PathBuf::from(value)),
            "--key" => key = Some(PathBuf::from(value)),
            "--user" => user = Some(value),
            other => return Err(format!("unknown argument {other}")),
        }
    }
    let usage = "usage: set_password --config <cluster.toml> --cert <file> --key <file> --user <name>";
    let (config, cert, key, user) = match (config, cert, key, user) {
        (Some(c), Some(ce), Some(k), Some(u)) => (c, ce, k, u),
        _ => return Err(usage.into()),
    };
    let password = std::env::var("LOTSE_PASSWORD").map_err(|_| "LOTSE_PASSWORD is not set")?;
    let file = ClusterFile::load(&config).map_err(|e| e.to_string())?;
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().map_err(|e| e.to_string())?;
    rt.block_on(async {
        let client = lotse_node::admin_client(&file, Some((cert, key)), None).map_err(|e| e.to_string())?;
        let mut attempt = 0;
        loop {
            attempt += 1;
            match client.set_user_password(&user, &password).await {
                Ok(()) => {
                    println!("user {user}: password set");
                    return Ok(());
                }
                Err(e) if attempt < ATTEMPTS => {
                    eprintln!("user {user}: not yet: {e}");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                Err(e) => return Err(format!("user {user}: {e}")),
            }
        }
    })
}
