//! Small helpers shared by the cluster's TCP servers.

use std::future::Future;
use std::io;
use std::time::Duration;

use bytes::Bytes;
use micro_redis::Frame;
use tokio::net::{TcpListener, TcpStream};

/// Accept connections forever, serving each one in its own task with `handle`.
///
/// `handle` gets the socket and returns the future that serves it, for
/// example `move |socket| serve(socket, state.clone())`.
pub async fn accept_loop<F, Fut>(listener: TcpListener, mut handle: F) -> io::Result<()>
where
    F: FnMut(TcpStream) -> Fut,
    Fut: Future<Output = io::Result<()>> + Send + 'static,
{
    loop {
        let socket = match listener.accept().await {
            Ok((socket, _)) => socket,
            Err(e) => {
                // Usually "too many open files". Back off and keep going.
                eprintln!("accept failed: {e}");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        let _ = socket.set_nodelay(true);
        let serving = handle(socket);
        tokio::spawn(async move {
            if let Err(e) = serving.await {
                if !matches!(
                    e.kind(),
                    io::ErrorKind::ConnectionReset
                        | io::ErrorKind::BrokenPipe
                        | io::ErrorKind::UnexpectedEof
                ) {
                    eprintln!("connection error: {e}");
                }
            }
        });
    }
}

/// A request's arguments, if it is an array of bulk strings.
pub fn request_args(request: &Frame) -> Option<Vec<Bytes>> {
    let Frame::Array(items) = request else {
        return None;
    };
    items
        .iter()
        .map(|item| match item {
            Frame::Bulk(arg) => Some(arg.clone()),
            _ => None,
        })
        .collect()
}

/// A request's command name, upper-cased (`"GET"`, `"NODE.KEYCOUNT"`, ...).
pub fn command_name(request: &Frame) -> Option<String> {
    let Frame::Array(items) = request else {
        return None;
    };
    match items.first() {
        Some(Frame::Bulk(name)) => Some(String::from_utf8_lossy(name).to_ascii_uppercase()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn req(args: &[&str]) -> Frame {
        Frame::Array(args.iter().map(|a| Frame::bulk(a.to_string())).collect())
    }

    #[test]
    fn names_and_args() {
        let r = req(&["node.keycount", "x"]);
        assert_eq!(command_name(&r).as_deref(), Some("NODE.KEYCOUNT"));
        assert_eq!(request_args(&r).map(|a| a.len()), Some(2));
        assert_eq!(command_name(&Frame::Integer(1)), None);
        assert_eq!(request_args(&Frame::Array(vec![Frame::Integer(1)])), None);
    }
}
