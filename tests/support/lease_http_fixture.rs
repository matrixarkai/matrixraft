// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;

const SMALL_VALUE: &[u8] = b"committed-value";
const MAX_BODY_BYTES: usize = 8192;

pub fn value() -> &'static [u8] {
    match std::env::var("MATRIXRAFT_BENCH_HTTP_READ_PAYLOAD_BYTES").as_deref() {
        Err(std::env::VarError::NotPresent) | Ok("15") => SMALL_VALUE,
        Ok("4096") => &super::READ_BENCHMARK_VALUE,
        _ => panic!("MATRIXRAFT_BENCH_HTTP_READ_PAYLOAD_BYTES must be 15 or 4096"),
    }
}

fn encode_value(value: &[u8]) -> String {
    let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut encoded = String::with_capacity(value.len().div_ceil(3) * 4);
    for chunk in value.chunks(3) {
        let a = chunk[0];
        let b = chunk.get(1).copied().unwrap_or(0);
        let c = chunk.get(2).copied().unwrap_or(0);
        let indices = [
            a >> 2,
            ((a & 3) << 4) | (b >> 4),
            ((b & 15) << 2) | (c >> 6),
            c & 63,
        ];
        for (position, index) in indices.into_iter().enumerate() {
            encoded.push(if position <= chunk.len() {
                char::from(alphabet[index as usize])
            } else {
                '='
            });
        }
    }
    encoded
}
const KEY_BASE64: &str = "bGVhc2UtY2hlY2s=";
const ROUTE: &str = "POST /KVService/Get HTTP/1.1";

pub fn is_request(stream: &TcpStream) -> bool {
    let mut first = [0; 1];
    stream.peek(&mut first).unwrap() != 0 && first[0] == b'P'
}

pub fn receive_request(stream: &mut TcpStream) {
    let body = receive(stream, ROUTE);
    let request: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(request["key"], KEY_BASE64);
}

pub fn send_response(stream: &mut TcpStream, value: &[u8]) {
    let response = if value.is_empty() {
        json!({"status": "kNotLeader"})
    } else {
        assert_eq!(value, self::value());
        json!({"status": "kOk", "value": encode_value(value)})
    };
    send(
        stream,
        "HTTP/1.1 200 OK",
        &serde_json::to_vec(&response).unwrap(),
    );
}

pub fn read(stream: &mut TcpStream) -> Vec<u8> {
    let body = serde_json::to_vec(&json!({"key": KEY_BASE64})).unwrap();
    send(stream, ROUTE, &body);
    let body = receive(stream, "HTTP/1.1 200 OK");
    let response: Value = serde_json::from_slice(&body).unwrap();
    match response["status"].as_str() {
        Some("kOk") => {
            static EXPECTED: std::sync::OnceLock<String> = std::sync::OnceLock::new();
            assert_eq!(
                response["value"].as_str(),
                Some(EXPECTED.get_or_init(|| encode_value(value())).as_str())
            );
            value().to_vec()
        }
        Some("kNotLeader") => Vec::new(),
        _ => panic!("unexpected lease response {response}"),
    }
}

fn send(stream: &mut TcpStream, start: &str, body: &[u8]) {
    let mut message = format!(
        "{start}\r\nHost: lease-benchmark\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
        body.len()
    )
    .into_bytes();
    message.extend_from_slice(body);
    stream.write_all(&message).unwrap();
}

fn receive(stream: &mut TcpStream, expected_start: &str) -> Vec<u8> {
    // This benchmark uses a strictly sequential exchange, so the next frame
    // cannot arrive while this bounded reader is still borrowing the socket.
    let mut stream = BufReader::with_capacity(1024, stream).take((MAX_BODY_BYTES + 1024) as u64);
    let mut line = String::new();
    stream.read_line(&mut line).unwrap();
    assert_eq!(line.trim_end(), expected_start);
    let mut length = None;
    loop {
        line.clear();
        assert!(stream.read_line(&mut line).unwrap() > 0);
        if line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            if name.eq_ignore_ascii_case("content-length") {
                assert!(length.is_none());
                length = Some(value.trim().parse::<usize>().unwrap());
            }
        }
    }
    let length = length.expect("missing HTTP content length");
    assert!(length <= MAX_BODY_BYTES);
    let mut body = vec![0; length];
    stream.read_exact(&mut body).unwrap();
    body
}
