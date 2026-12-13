//! Lightweight HTTP/1.1 server built on `std::net::TcpListener` with
//! request/response framing and REST routing for NexusFlow.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::csv_codec::CsvOptions;
use crate::dag::{DagGraph, DagNode, EdgeCondition};
use crate::json_codec::{parse_json, to_json};
use crate::query::{parse_filter_expr, QueryPlan, SortDirection, SortKey};
use crate::types::{EngineError, EngineResult, Record, Value};
use crate::Engine;

const MAX_HEADER_BYTES: usize = 64 * 1024;
const MAX_BODY_BYTES: usize = 16 * 1024 * 1024;

/// Parsed HTTP/1.1 request.
#[derive(Debug, Clone)]
pub struct HttpRequest {
    pub method: String,
    pub path: String,
    pub query_params: BTreeMap<String, String>,
    pub headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
}

impl HttpRequest {
    /// Returns the request body decoded as UTF-8.
    pub fn body_str(&self) -> EngineResult<&str> {
        std::str::from_utf8(&self.body)
            .map_err(|_| EngineError::ProtocolError("request body is not valid UTF-8".into()))
    }
}

/// Outgoing HTTP/1.1 response.
#[derive(Debug, Clone)]
pub struct HttpResponse {
    pub status_code: u16,
    pub status_text: String,
    pub headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
}

impl HttpResponse {
    /// Creates a new response with the given status and body bytes.
    pub fn new(status_code: u16, status_text: impl Into<String>, body: Vec<u8>) -> Self {
        let mut headers = BTreeMap::new();
        headers.insert("Connection".into(), "close".into());
        headers.insert("Server".into(), "NexusFlow/0.1".into());
        Self {
            status_code,
            status_text: status_text.into(),
            headers,
            body,
        }
    }

    /// Creates a `200 OK` JSON response.
    pub fn ok_json(value: &Value) -> Self {
        let body = to_json(value).into_bytes();
        let mut resp = Self::new(200, "OK", body);
        resp.headers
            .insert("Content-Type".into(), "application/json; charset=utf-8".into());
        resp
    }

    /// Creates a `200 OK` plain-text response.
    pub fn ok_text(text: String) -> Self {
        let mut resp = Self::new(200, "OK", text.into_bytes());
        resp.headers
            .insert("Content-Type".into(), "text/plain; charset=utf-8".into());
        resp
    }

    /// Creates a JSON error response with the specified HTTP status code.
    pub fn json_error(status_code: u16, status_text: &str, message: &str) -> Self {
        let mut err_obj = BTreeMap::new();
        err_obj.insert("error".into(), Value::Str(message.to_string()));
        err_obj.insert("status".into(), Value::Int(status_code as i64));
        let body = to_json(&Value::Object(err_obj)).into_bytes();
        let mut resp = Self::new(status_code, status_text, body);
        resp.headers
            .insert("Content-Type".into(), "application/json; charset=utf-8".into());
        resp
    }

    /// `400 Bad Request` JSON response.
    pub fn bad_request(message: &str) -> Self {
        Self::json_error(400, "Bad Request", message)
    }

    /// `404 Not Found` JSON response.
    pub fn not_found(message: &str) -> Self {
        Self::json_error(404, "Not Found", message)
    }

    /// `405 Method Not Allowed` JSON response.
    pub fn method_not_allowed(message: &str) -> Self {
        Self::json_error(405, "Method Not Allowed", message)
    }

    /// `500 Internal Server Error` JSON response.
    pub fn internal_error(message: &str) -> Self {
        Self::json_error(500, "Internal Server Error", message)
    }

    /// Serializes the response into raw HTTP/1.1 wire bytes.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(128 + self.body.len());
        let status_line = format!("HTTP/1.1 {} {}\r\n", self.status_code, self.status_text);
        out.extend_from_slice(status_line.as_bytes());
        for (k, v) in &self.headers {
            if !k.eq_ignore_ascii_case("content-length") {
                out.extend_from_slice(format!("{k}: {v}\r\n").as_bytes());
            }
        }
        out.extend_from_slice(format!("Content-Length: {}\r\n\r\n", self.body.len()).as_bytes());
        out.extend_from_slice(&self.body);
        out
    }
}

/// Parses a single HTTP/1.1 request from `stream`.
pub fn parse_http_request(stream: &mut impl Read) -> EngineResult<HttpRequest> {
    let mut raw = Vec::with_capacity(1024);
    let mut buf = [0u8; 2048];
    let header_end;

    loop {
        if let Some(pos) = find_header_end(&raw) {
            header_end = pos;
            break;
        }
        if raw.len() >= MAX_HEADER_BYTES {
            return Err(EngineError::ProtocolError("HTTP headers exceed limit".into()));
        }
        let n = stream.read(&mut buf)?;
        if n == 0 {
            return Err(EngineError::ProtocolError(
                "unexpected EOF while reading HTTP headers".into(),
            ));
        }
        raw.extend_from_slice(&buf[..n]);
    }

    let header_str = std::str::from_utf8(&raw[..header_end])
        .map_err(|_| EngineError::ProtocolError("non-UTF-8 HTTP headers".into()))?;
    let mut lines = header_str.split("\r\n");
    let request_line = lines
        .next()
        .ok_or_else(|| EngineError::ProtocolError("missing HTTP request line".into()))?;
    let mut req_parts = request_line.split_whitespace();
    let method = req_parts
        .next()
        .ok_or_else(|| EngineError::ProtocolError("missing HTTP method".into()))?
        .to_ascii_uppercase();
    let target = req_parts
        .next()
        .ok_or_else(|| EngineError::ProtocolError("missing HTTP target".into()))?;

    let (path, query_params) = split_target(target);

    let mut headers = BTreeMap::new();
    for line in lines {
        if line.is_empty() {
            continue;
        }
        if let Some((name, val)) = line.split_once(':') {
            headers.insert(name.trim().to_ascii_lowercase(), val.trim().to_string());
        }
    }

    let content_length: usize = headers
        .get("content-length")
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(0);

    if content_length > MAX_BODY_BYTES {
        return Err(EngineError::ProtocolError("HTTP body exceeds limit".into()));
    }

    let already_read = &raw[header_end + 4..];
    let mut body = Vec::with_capacity(content_length);
    let take_now = already_read.len().min(content_length);
    body.extend_from_slice(&already_read[..take_now]);

    while body.len() < content_length {
        let remaining = content_length - body.len();
        let to_read = remaining.min(buf.len());
        let n = stream.read(&mut buf[..to_read])?;
        if n == 0 {
            return Err(EngineError::ProtocolError(
                "unexpected EOF while reading HTTP body".into(),
            ));
        }
        body.extend_from_slice(&buf[..n]);
    }

    Ok(HttpRequest {
        method,
        path,
        query_params,
        headers,
        body,
    })
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

fn split_target(target: &str) -> (String, BTreeMap<String, String>) {
    let mut params = BTreeMap::new();
    match target.split_once('?') {
        Some((path, query)) => {
            for pair in query.split('&') {
                if pair.is_empty() {
                    continue;
                }
                if let Some((k, v)) = pair.split_once('=') {
                    params.insert(percent_decode(k), percent_decode(v));
                } else {
                    params.insert(percent_decode(pair), String::new());
                }
            }
            (path.to_string(), params)
        }
        None => (target.to_string(), params),
    }
}

fn percent_decode(s: &str) -> String {
    let mut out = Vec::with_capacity(s.len());
    let bytes = s.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
        } else if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                out.push((hi << 4) | lo);
                i += 3;
                continue;
            }
            out.push(bytes[i]);
            i += 1;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Lightweight HTTP/1.1 server exposing NexusFlow endpoints.
pub struct HttpServer {
    listener: TcpListener,
    engine: Arc<Engine>,
    shutdown: Arc<AtomicBool>,
}

impl HttpServer {
    /// Binds an HTTP/1.1 server to `addr` (e.g., `"127.0.0.1:8080"`).
    pub fn bind(addr: &str, engine: Arc<Engine>) -> EngineResult<Self> {
        let listener = TcpListener::bind(addr)?;
        Ok(Self {
            listener,
            engine,
            shutdown: Arc::new(AtomicBool::new(false)),
        })
    }

    /// Returns the bound local socket address.
    pub fn local_addr(&self) -> EngineResult<SocketAddr> {
        Ok(self.listener.local_addr()?)
    }

    /// Returns a handle that can be set to `true` to stop `serve_forever`.
    pub fn shutdown_handle(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.shutdown)
    }

    /// Accepts and handles a single incoming HTTP connection synchronously.
    pub fn serve_once(&self) -> EngineResult<()> {
        let (stream, _) = self.listener.accept()?;
        self.handle_connection(stream);
        Ok(())
    }

    /// Runs the accept loop until [`HttpServer::shutdown_handle`] is signaled.
    pub fn serve_forever(&self) -> EngineResult<()> {
        self.listener.set_nonblocking(true)?;
        while !self.shutdown.load(Ordering::SeqCst) {
            match self.listener.accept() {
                Ok((stream, _)) => {
                    let _ = stream.set_nonblocking(false);
                    let engine = Arc::clone(&self.engine);
                    std::thread::spawn(move || {
                        handle_stream(stream, &engine);
                    });
                }
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(e) => return Err(EngineError::from(e)),
            }
        }
        Ok(())
    }

    fn handle_connection(&self, stream: TcpStream) {
        handle_stream(stream, &self.engine);
    }
}

fn handle_stream(mut stream: TcpStream, engine: &Engine) {
    let start = Instant::now();
    let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));

    let resp = match parse_http_request(&mut stream) {
        Ok(req) => route_request(&req, engine),
        Err(err) => HttpResponse::bad_request(&err.to_string()),
    };

    let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
    engine.metrics().inc_counter("http_requests_total", 1);
    engine
        .metrics()
        .observe_histogram("http_request_duration_ms", elapsed_ms);

    let _ = stream.write_all(&resp.to_bytes());
    let _ = stream.flush();
}

/// Dispatches a parsed [`HttpRequest`] to the appropriate NexusFlow endpoint handler.
pub fn route_request(req: &HttpRequest, engine: &Engine) -> HttpResponse {
    match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/health") => HttpResponse::ok_json(&engine.health_status()),
        ("POST", "/api/v1/ingest") => handle_ingest(req, engine),
        ("POST", "/api/v1/query") => handle_query(req, engine),
        ("POST", "/api/v1/dag") => handle_dag(req, engine),
        ("GET", "/api/v1/metrics") => handle_metrics(req, engine),
        (_, "/health" | "/api/v1/ingest" | "/api/v1/query" | "/api/v1/dag" | "/api/v1/metrics") => {
            HttpResponse::method_not_allowed(&format!(
                "method '{}' not allowed for '{}'",
                req.method, req.path
            ))
        }
        _ => HttpResponse::not_found(&format!("unknown route '{}'", req.path)),
    }
}

fn handle_ingest(req: &HttpRequest, engine: &Engine) -> HttpResponse {
    let body_str = match req.body_str() {
        Ok(s) => s,
        Err(e) => return HttpResponse::bad_request(&e.to_string()),
    };
    let payload = match parse_json(body_str) {
        Ok(v) => v,
        Err(e) => return HttpResponse::bad_request(&e.to_string()),
    };
    let Some(obj) = payload.as_object() else {
        return HttpResponse::bad_request("ingest payload must be a JSON object");
    };
    let table = obj
        .get("table")
        .and_then(|v| v.as_str())
        .unwrap_or("default");

    let count_res = if let Some(records_val) = obj.get("records") {
        match records_val.as_array() {
            Some(items) => {
                let mut recs = Vec::with_capacity(items.len());
                for item in items {
                    match Record::from_value(item) {
                        Ok(r) => recs.push(r),
                        Err(e) => return HttpResponse::bad_request(&e.to_string()),
                    }
                }
                engine.ingest_records(table, recs).map(|ids| ids.len())
            }
            None => return HttpResponse::bad_request("'records' must be a JSON array"),
        }
    } else if let Some(data_str) = obj.get("data").and_then(|v| v.as_str()) {
        let format = obj.get("format").and_then(|v| v.as_str()).unwrap_or("json");
        match format {
            "csv" => engine.ingest_csv(table, data_str, &CsvOptions::default()),
            "json" | "ndjson" => engine.ingest_json(table, data_str),
            other => {
                return HttpResponse::bad_request(&format!("unsupported ingest format '{other}'"))
            }
        }
    } else {
        return HttpResponse::bad_request("ingest payload requires 'records' or 'data'");
    };

    match count_res {
        Ok(ingested) => {
            let mut out = BTreeMap::new();
            out.insert("status".into(), Value::Str("ok".into()));
            out.insert("table".into(), Value::Str(table.to_string()));
            out.insert("ingested".into(), Value::Int(ingested as i64));
            HttpResponse::ok_json(&Value::Object(out))
        }
        Err(e) => HttpResponse::internal_error(&e.to_string()),
    }
}

fn handle_query(req: &HttpRequest, engine: &Engine) -> HttpResponse {
    let body_str = match req.body_str() {
        Ok(s) => s,
        Err(e) => return HttpResponse::bad_request(&e.to_string()),
    };
    let payload = match parse_json(body_str) {
        Ok(v) => v,
        Err(e) => return HttpResponse::bad_request(&e.to_string()),
    };
    let Some(obj) = payload.as_object() else {
        return HttpResponse::bad_request("query payload must be a JSON object");
    };
    let table = match obj.get("table").and_then(|v| v.as_str()) {
        Some(t) => t,
        None => return HttpResponse::bad_request("query payload requires 'table'"),
    };

    let mut plan = QueryPlan::new();
    if let Some(filter_str) = obj.get("filter").and_then(|v| v.as_str()) {
        match parse_filter_expr(filter_str) {
            Ok(pred) => plan = plan.filter(pred),
            Err(e) => return HttpResponse::bad_request(&e.to_string()),
        }
    }
    if let Some(proj) = obj.get("project").and_then(|v| v.as_array()) {
        let fields: Vec<String> = proj
            .iter()
            .filter_map(|v| v.as_str().map(String::from))
            .collect();
        if !fields.is_empty() {
            plan = plan.project(fields);
        }
    }
    if let Some(sort_arr) = obj.get("sort").and_then(|v| v.as_array()) {
        let mut keys = Vec::new();
        for item in sort_arr {
            if let Some(so) = item.as_object() {
                if let Some(field) = so.get("field").and_then(|v| v.as_str()) {
                    let dir = match so.get("dir").and_then(|v| v.as_str()) {
                        Some("desc") | Some("DESC") => SortDirection::Desc,
                        _ => SortDirection::Asc,
                    };
                    keys.push(SortKey {
                        field: field.to_string(),
                        direction: dir,
                    });
                }
            }
        }
        if !keys.is_empty() {
            plan = plan.sort(keys);
        }
    }
    if let Some(offset) = obj.get("offset").and_then(|v| v.as_i64()) {
        if offset >= 0 {
            plan = plan.offset(offset as usize);
        }
    }
    if let Some(limit) = obj.get("limit").and_then(|v| v.as_i64()) {
        if limit >= 0 {
            plan = plan.limit(limit as usize);
        }
    }

    match engine.query(table, &plan) {
        Ok(res) => {
            let mut out = BTreeMap::new();
            out.insert(
                "records".into(),
                Value::Array(res.records.iter().map(Record::to_value).collect()),
            );
            out.insert("rows_scanned".into(), Value::Int(res.rows_scanned as i64));
            out.insert("rows_returned".into(), Value::Int(res.rows_returned as i64));
            out.insert(
                "execution_time_us".into(),
                Value::Int(res.execution_time_us as i64),
            );
            HttpResponse::ok_json(&Value::Object(out))
        }
        Err(EngineError::NotFound(msg)) => HttpResponse::not_found(&msg),
        Err(e) => HttpResponse::bad_request(&e.to_string()),
    }
}

fn handle_dag(req: &HttpRequest, engine: &Engine) -> HttpResponse {
    let body_str = match req.body_str() {
        Ok(s) => s,
        Err(e) => return HttpResponse::bad_request(&e.to_string()),
    };
    let payload = match parse_json(body_str) {
        Ok(v) => v,
        Err(e) => return HttpResponse::bad_request(&e.to_string()),
    };
    let Some(obj) = payload.as_object() else {
        return HttpResponse::bad_request("DAG payload must be a JSON object");
    };

    let mut graph = DagGraph::new();
    if let Some(nodes) = obj.get("nodes").and_then(|v| v.as_array()) {
        for n in nodes {
            let Some(no) = n.as_object() else {
                return HttpResponse::bad_request("each DAG node must be an object");
            };
            let Some(id) = no.get("id").and_then(|v| v.as_str()) else {
                return HttpResponse::bad_request("DAG node missing 'id'");
            };
            let name = no.get("name").and_then(|v| v.as_str()).unwrap_or(id);
            let mut node = DagNode::new(id, name);
            if let Some(params) = no.get("params").and_then(|v| v.as_object()) {
                node.params = params.clone();
            }
            if let Err(e) = graph.add_node(node) {
                return HttpResponse::bad_request(&e.to_string());
            }
        }
    }

    if let Some(edges) = obj.get("edges").and_then(|v| v.as_array()) {
        for edge in edges {
            let Some(eo) = edge.as_object() else {
                return HttpResponse::bad_request("each DAG edge must be an object");
            };
            let Some(from) = eo.get("from").and_then(|v| v.as_str()) else {
                return HttpResponse::bad_request("DAG edge missing 'from'");
            };
            let Some(to) = eo.get("to").and_then(|v| v.as_str()) else {
                return HttpResponse::bad_request("DAG edge missing 'to'");
            };
            let cond = match eo.get("condition").and_then(|v| v.as_str()) {
                Some("always") => EdgeCondition::Always,
                Some("on_failure") => EdgeCondition::OnFailure,
                _ => EdgeCondition::OnSuccess,
            };
            if let Err(e) = graph.add_conditional_edge(from, to, cond) {
                return HttpResponse::bad_request(&e.to_string());
            }
        }
    }

    match engine.run_dag(&graph) {
        Ok(report) => {
            let mut out = BTreeMap::new();
            out.insert("succeeded".into(), Value::Bool(report.succeeded));
            out.insert("outputs".into(), Value::Object(report.outputs));
            let statuses: BTreeMap<String, Value> = report
                .statuses
                .into_iter()
                .map(|(k, v)| (k, Value::Str(v.to_string())))
                .collect();
            out.insert("statuses".into(), Value::Object(statuses));
            out.insert(
                "total_duration_ms".into(),
                Value::Int(report.total_duration_ms as i64),
            );
            HttpResponse::ok_json(&Value::Object(out))
        }
        Err(e) => HttpResponse::bad_request(&e.to_string()),
    }
}

fn handle_metrics(req: &HttpRequest, engine: &Engine) -> HttpResponse {
    if req.query_params.get("format").map(String::as_str) == Some("prometheus") {
        HttpResponse::ok_text(engine.metrics().export_prometheus())
    } else {
        HttpResponse::ok_json(&engine.metrics().export_json())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn http_server_roundtrip_health_ingest_query() {
        let engine = Arc::new(Engine::new());
        let server = HttpServer::bind("127.0.0.1:0", Arc::clone(&engine)).unwrap();
        let addr = server.local_addr().unwrap();

        let handle = std::thread::spawn(move || {
            server.serve_once().unwrap();
            server.serve_once().unwrap();
            server.serve_once().unwrap();
        });

        // 1. Health check
        let resp1 = send_raw_http(addr, "GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n");
        assert!(resp1.contains("200 OK"));
        assert!(resp1.contains("\"status\":\"ok\""));

        // 2. Ingest
        let body2 = r#"{"table":"events","records":[{"kind":"click","n":10},{"kind":"view","n":3}]}"#;
        let req2 = format!(
            "POST /api/v1/ingest HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n{}",
            body2.len(),
            body2
        );
        let resp2 = send_raw_http(addr, &req2);
        assert!(resp2.contains("200 OK"));
        assert!(resp2.contains("\"ingested\":2"));

        // 3. Query
        let body3 = r#"{"table":"events","filter":"n >= 5"}"#;
        let req3 = format!(
            "POST /api/v1/query HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n{}",
            body3.len(),
            body3
        );
        let resp3 = send_raw_http(addr, &req3);
        assert!(resp3.contains("200 OK"));
        assert!(resp3.contains("\"rows_returned\":1"));

        handle.join().unwrap();
    }

    fn send_raw_http(addr: SocketAddr, req: &str) -> String {
        let mut stream = TcpStream::connect(addr).unwrap();
        stream.write_all(req.as_bytes()).unwrap();
        stream.flush().unwrap();
        let mut resp = String::new();
        stream.read_to_string(&mut resp).unwrap();
        resp
    }
}
