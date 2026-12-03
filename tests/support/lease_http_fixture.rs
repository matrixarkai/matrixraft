// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;

pub const VALUE: &[u8] = b"committed-value";
const VALUE_BASE64: &str = "Y29tbWl0dGVkLXZhbHVl";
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
        assert_eq!(value, VALUE);
        let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut encoded = String::with_capacity(VALUE_BASE64.len());
        for [a, b, c] in value.as_chunks::<3>().0 {
            for index in [
                a >> 2,
                ((a & 3) << 4) | (b >> 4),
                ((b & 15) << 2) | (c >> 6),
                c & 63,
            ] {
                encoded.push(char::from(alphabet[index as usize]));
            }
        }
        json!({"status": "kOk", "value": encoded})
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
            assert_eq!(response["value"], VALUE_BASE64);
            VALUE.to_vec()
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
    let mut stream = BufReader::with_capacity(1024, stream).take(4096);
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
    assert!(length <= 256);
    let mut body = vec![0; length];
    stream.read_exact(&mut body).unwrap();
    body
}
