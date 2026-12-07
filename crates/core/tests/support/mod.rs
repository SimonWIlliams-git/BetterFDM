use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

#[derive(Debug, Clone)]
pub struct RecordedRequest {
    pub method: String,
    pub path: String,
    pub headers: HashMap<String, String>,
    pub range: Option<String>,
}

#[derive(Clone)]
pub enum MockAction {
    Serve {
        payload: Arc<Vec<u8>>,
        accept_ranges: bool,
        etag: Option<String>,
        alt_svc: Option<String>,
        content_disposition: Option<String>,
        initial_fast_bytes: usize,
        chunk_size: usize,
        chunk_delay: Option<Duration>,
        truncate_after_bytes: Option<usize>,
        after_first_chunk: Option<Arc<tokio::sync::Notify>>,
    },
    Status {
        code: u16,
        reason: &'static str,
        headers: Vec<(String, String)>,
        body: Vec<u8>,
    },
    Redirect {
        code: u16,
        location: String,
    },
}

pub type HandlerFn = Arc<dyn Fn(&RecordedRequest, usize) -> MockAction + Send + Sync>;

pub struct MockServer {
    addr: std::net::SocketAddr,
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
    task: JoinHandle<()>,
}

impl MockServer {
    pub async fn start(handler: HandlerFn) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let reqs_clone = Arc::clone(&requests);
        let counter = Arc::new(AtomicUsize::new(0));

        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let handler = Arc::clone(&handler);
                let reqs = Arc::clone(&reqs_clone);
                let counter = Arc::clone(&counter);
                tokio::spawn(async move {
                    let _ = handle_connection(stream, handler, reqs, counter).await;
                });
            }
        });

        Self {
            addr,
            requests,
            task,
        }
    }

    pub fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub fn requests(&self) -> Vec<RecordedRequest> {
        self.requests.lock().unwrap().clone()
    }

    pub fn clear_requests(&self) {
        self.requests.lock().unwrap().clear();
    }
}

impl Drop for MockServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn handle_connection(
    stream: TcpStream,
    handler: HandlerFn,
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
    counter: Arc<AtomicUsize>,
) -> std::io::Result<()> {
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    let mut request_line = String::new();
    let n = reader.read_line(&mut request_line).await?;
    if n == 0 {
        return Ok(());
    }
    let parts: Vec<&str> = request_line.split_whitespace().collect();
    if parts.len() < 2 {
        return Ok(());
    }
    let method = parts[0].to_owned();
    let path = parts[1].to_owned();

    let mut headers = HashMap::new();
    loop {
        let mut line = String::new();
        let read = reader.read_line(&mut line).await?;
        if read == 0 || line == "\r\n" || line == "\n" {
            break;
        }
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
        }
    }

    let req = RecordedRequest {
        method: method.clone(),
        path,
        range: headers.get("range").cloned(),
        headers,
    };
    requests.lock().unwrap().push(req.clone());
    let idx = counter.fetch_add(1, Ordering::Relaxed);

    let action = handler(&req, idx);
    match action {
        MockAction::Status {
            code,
            reason,
            headers,
            body,
        } => {
            let mut resp = format!(
                "HTTP/1.1 {code} {reason}\r\nContent-Length: {}\r\nConnection: close\r\n",
                body.len()
            );
            for (k, v) in headers {
                resp.push_str(&format!("{k}: {v}\r\n"));
            }
            resp.push_str("\r\n");
            write_half.write_all(resp.as_bytes()).await?;
            if method != "HEAD" && !body.is_empty() {
                write_half.write_all(&body).await?;
            }
            write_half.flush().await?;
        }
        MockAction::Redirect { code, location } => {
            let resp = format!(
                "HTTP/1.1 {code} Found\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
            write_half.write_all(resp.as_bytes()).await?;
            write_half.flush().await?;
        }
        MockAction::Serve {
            payload,
            accept_ranges,
            etag,
            alt_svc,
            content_disposition,
            initial_fast_bytes,
            chunk_size,
            chunk_delay,
            truncate_after_bytes,
            after_first_chunk,
        } => {
            let total = payload.len();
            let (status_line, start, end_inclusive, content_range_hdr) = if accept_ranges
                && let Some(range_hdr) = req.range.as_deref()
            {
                if let Some((s, e)) = parse_http_range(range_hdr, total) {
                    (
                        "HTTP/1.1 206 Partial Content",
                        s,
                        e,
                        Some(format!("bytes {s}-{e}/{total}")),
                    )
                } else {
                    let resp = format!(
                        "HTTP/1.1 416 Range Not Satisfiable\r\nContent-Range: bytes */{total}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    );
                    write_half.write_all(resp.as_bytes()).await?;
                    write_half.flush().await?;
                    return Ok(());
                }
            } else if total == 0 {
                ("HTTP/1.1 200 OK", 0, 0, None)
            } else {
                ("HTTP/1.1 200 OK", 0, total - 1, None)
            };

            let slice_len = if total == 0 {
                0
            } else {
                end_inclusive - start + 1
            };
            let mut hdr = format!(
                "{status_line}\r\nContent-Length: {slice_len}\r\nAccept-Ranges: {}\r\nConnection: close\r\n",
                if accept_ranges { "bytes" } else { "none" }
            );
            if let Some(cr) = content_range_hdr {
                hdr.push_str(&format!("Content-Range: {cr}\r\n"));
            }
            if let Some(et) = etag {
                hdr.push_str(&format!("ETag: {et}\r\n"));
            }
            if let Some(asvc) = alt_svc {
                hdr.push_str(&format!("Alt-Svc: {asvc}\r\n"));
            }
            if let Some(cd) = content_disposition {
                hdr.push_str(&format!("Content-Disposition: {cd}\r\n"));
            }
            hdr.push_str("\r\n");

            write_half.write_all(hdr.as_bytes()).await?;
            if method == "HEAD" || slice_len == 0 {
                write_half.flush().await?;
                return Ok(());
            }

            let body_slice = &payload[start..start + slice_len];
            let send_limit =
                truncate_after_bytes.map_or(body_slice.len(), |lim| lim.min(body_slice.len()));
            let to_send = &body_slice[..send_limit];
            let csize = chunk_size.max(1024);
            let mut sent = 0usize;
            let mut notified = false;

            while sent < to_send.len() {
                let next_end = (sent + csize).min(to_send.len());
                if write_half
                    .write_all(&to_send[sent..next_end])
                    .await
                    .is_err()
                {
                    break;
                }
                let _ = write_half.flush().await;
                sent = next_end;

                if !notified && sent >= initial_fast_bytes {
                    notified = true;
                    if let Some(notify) = &after_first_chunk {
                        notify.notify_waiters();
                    }
                }

                if sent >= initial_fast_bytes
                    && let Some(delay) = chunk_delay
                {
                    tokio::time::sleep(delay).await;
                }
            }
            let _ = write_half.shutdown().await;
        }
    }

    Ok(())
}

fn parse_http_range(header: &str, total: usize) -> Option<(usize, usize)> {
    let spec = header.strip_prefix("bytes=")?;
    let (s_str, e_str) = spec.split_once('-')?;
    if total == 0 {
        return None;
    }
    let start = s_str.parse::<usize>().ok()?;
    let end = if e_str.is_empty() {
        total - 1
    } else {
        e_str.parse::<usize>().ok()?.min(total - 1)
    };
    if start > end || start >= total {
        None
    } else {
        Some((start, end))
    }
}
