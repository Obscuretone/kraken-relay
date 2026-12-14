use std::io;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;
use tokio::sync::mpsc;
use tokio::time::timeout;

pub(super) async fn start(executable: &Path) -> io::Result<mpsc::Sender<()>> {
    let mut child = Command::new(executable)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .env_remove("ECE_KEYLOG")
        .env_remove("NODE_DEBUG")
        .kill_on_drop(true)
        .spawn()?;
    let mut input = child.stdin.take().expect("private push stdin is piped");
    let mut output = child.stdout.take().expect("private push stdout is piped");
    if timeout(Duration::from_secs(5), output.read_u8())
        .await
        .ok()
        .and_then(Result::ok)
        != Some(b'R')
    {
        return Err(io::Error::other(
            "Private notification sender did not start",
        ));
    }
    let (sender, mut receiver) = mpsc::channel(32);
    tokio::spawn(async move {
        loop {
            tokio::select! {
                status = child.wait() => {
                    if status.is_err() || status.is_ok_and(|status| !status.success()) {
                        eprintln!("Kraken private notification sender stopped.");
                    }
                    return;
                }
                signal = receiver.recv() => {
                    if signal.is_none() { return; }
                }
            }
            let acknowledgement = timeout(Duration::from_secs(10), async {
                input.write_u8(1).await?;
                output.read_u8().await
            })
            .await;
            if acknowledgement.ok().and_then(Result::ok) != Some(b'A') {
                eprintln!("Kraken private notification sender did not acknowledge an update.");
                return;
            }
        }
    });
    Ok(sender)
}
