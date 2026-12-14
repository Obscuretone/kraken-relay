// Private lab only. No provider, external network, proxy process or installed service.
use super::*;
use futures_util::{SinkExt, StreamExt};
use kraken::{client_protocol::Request, device_access};
use serde_json::{Value, json};
use std::fs::{DirBuilder, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;
use tokio::time::timeout;
use tokio_tungstenite::{
    WebSocketStream, client_async,
    tungstenite::{Message as Frame, client::IntoClientRequest},
};

const ORIGIN: &str = "https://gateway.example.test";
type Viewer = WebSocketStream<UnixStream>;

struct Lab(PathBuf);
impl Drop for Lab {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

async fn session(socket: &Path, auth: &str, lease: Option<Uuid>) -> u16 {
    let mut stream = UnixStream::connect(socket).await.unwrap();
    let (method, extra) = match lease {
        None => ("GET", String::new()),
        Some(id) => (
            "POST",
            format!("Origin: {ORIGIN}\r\nX-Kraken-Socket-Lease: {id}\r\nContent-Length: 0\r\n"),
        ),
    };
    let request = format!(
        "{method} /session HTTP/1.1\r\nHost: gateway.example.test\r\n{auth}{extra}Connection: close\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    response.split_whitespace().nth(1).unwrap().parse().unwrap()
}

async fn connect(socket: &Path, proxy: &str, lease: Uuid) -> Viewer {
    let mut req = "ws://gateway.example.test/v1/socket"
        .into_client_request()
        .unwrap();
    for (key, value) in [
        ("origin", ORIGIN),
        ("x-kraken-proxy-key", proxy),
        ("x-kraken-subject", "fixture-owner"),
        (
            "sec-websocket-protocol",
            &format!("{PROTOBUF_PROTOCOL}, kraken.lease.{lease}"),
        ),
    ] {
        req.headers_mut().insert(key, value.parse().unwrap());
    }
    let (viewer, response) = client_async(req, UnixStream::connect(socket).await.unwrap())
        .await
        .unwrap();
    assert_eq!(
        response.headers()["sec-websocket-protocol"],
        PROTOBUF_PROTOCOL
    );
    viewer
}

async fn command(viewer: &mut Viewer, id: &str, command: Value) -> Value {
    let req: Request =
        serde_json::from_value(json!({"version":1, "request_id":id, "command":command})).unwrap();
    viewer
        .send(Frame::Binary(sync_proto::encode_request(&req).into()))
        .await
        .unwrap();
    loop {
        match viewer.next().await.unwrap().unwrap() {
            Frame::Binary(data) => {
                let frame =
                    serde_json::to_value(sync_proto::decode_server_frame(&data).unwrap()).unwrap();
                if frame["request_id"] == id {
                    return frame;
                }
            }
            Frame::Ping(_) => continue,
            frame => panic!("unexpected frame {frame:?}"),
        }
    }
}

#[tokio::test]
async fn local_gateway_preserves_identity_leases_and_per_device_cutoff() {
    timeout(Duration::from_secs(10), exercise()).await.unwrap();
}

async fn exercise() {
    let base = env::temp_dir()
        .canonicalize()
        .unwrap()
        .join(format!("kg-{}", &Uuid::new_v4().simple().to_string()[..12]));
    DirBuilder::new().mode(0o700).create(&base).unwrap();
    let _cleanup = Lab(base.clone());
    let workspace = base.join("workspace");
    std::fs::create_dir(&workspace).unwrap();
    let catalog = base.join("catalog.json");
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&catalog)
        .unwrap();
    write!(
        file,
        "{}",
        json!({"projects":[{"id":"studio","title":"Studio","folder":workspace}]})
    )
    .unwrap();
    let mut workspaces =
        WorkspaceChats::open(&catalog, &base.join("state"), None, None, None, None, None)
            .await
            .unwrap();
    workspaces.desktop = Arc::new(DesktopClient::new(base.join("unused.sock")).unwrap());
    let chat = workspaces.store.entries()[0].chat.chat_id.clone();
    let devices = workspaces.devices.clone();
    let proxy = Uuid::new_v4().simple().to_string().repeat(2);
    let app = App {
        origin: ORIGIN.parse().unwrap(),
        auth: Auth::NtkaProxy {
            proxy_key: Sha256::digest(proxy.as_bytes()).into(),
            owner_subject: "fixture-owner".parse().unwrap(),
        },
        installation: None,
        connections: Arc::new(Semaphore::new(8)),
        leases: Default::default(),
        native_sign_in: Default::default(),
        conversations: Conversations::Workspaces(Arc::new(workspaces)),
        audited: false,
        operations: Default::default(),
        push: None,
    };
    let socket = base.join("gateway.sock");
    let (listener, _guard) = edge_socket::bind(&socket).unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, gateway_routes(app)).await.unwrap();
    });
    let auth = format!("X-Kraken-Proxy-Key: {proxy}\r\nX-Kraken-Subject: fixture-owner\r\n");
    assert_eq!(session(&socket, "", None).await, 401);
    assert_eq!(
        session(&socket, &auth.replace("fixture-owner", "guest"), None).await,
        403
    );
    assert_eq!(session(&socket, &auth, None).await, 204);
    let identity =
        |key: &str| json!({"type":"identify_frontend","identity":{"key":key,"name":"Lab"}});
    let key = || Uuid::new_v4().simple().to_string().repeat(2);
    let (lost, kept) = (key(), key());
    let handle = |key: &str| format!("{:x}", Sha256::digest(key.as_bytes()))[..32].to_owned();
    let open = || json!({"type":"open_chat","chat_id":chat});
    let mut unapproved = connect(&socket, &proxy, Uuid::new_v4()).await;
    assert_eq!(
        command(&mut unapproved, "identify", identity(&lost)).await["code"],
        "device_pending"
    );
    for device in [&lost, &kept] {
        device_access::administer(
            &devices,
            true,
            &["approve".into(), handle(device), "Lab".into()],
        )
        .unwrap();
    }
    let (one, two) = (Uuid::new_v4(), Uuid::new_v4());
    let mut first = connect(&socket, &proxy, one).await;
    let mut second = connect(&socket, &proxy, two).await;
    for (viewer, device, id) in [(&mut first, &lost, one), (&mut second, &kept, two)] {
        assert_eq!(
            command(viewer, "identify", identity(device)).await["result"]["type"],
            "accepted"
        );
        assert_eq!(session(&socket, &auth, Some(id)).await, 204);
    }
    device_access::administer(&devices, true, &["disown".into(), handle(&lost)]).unwrap();
    let frame = first.next().await.unwrap().unwrap();
    assert!(matches!(frame, Frame::Close(Some(close)) if u16::from(close.code)==4003));
    let mut retry = connect(&socket, &proxy, Uuid::new_v4()).await;
    assert_eq!(
        command(&mut retry, "identify", identity(&lost)).await["code"],
        "device_revoked"
    );
    assert_eq!(session(&socket, &auth, Some(one)).await, 404);
    assert_eq!(session(&socket, &auth, Some(two)).await, 204);
    assert_eq!(
        command(&mut second, "open", open()).await["result"]["type"],
        "opened"
    );
    server.abort();
    let _ = server.await;
}
