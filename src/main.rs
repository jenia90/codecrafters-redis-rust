#![allow(unused_imports)]
use std::collections::HashMap;
use std::io::BufRead;
use std::io::Error;
use std::io::prelude::*;
use std::ops::Add;
use std::string::FromUtf8Error;
use std::sync::Arc;
use std::thread::{JoinHandle, spawn};
use std::time::Duration;
use std::time::SystemTime;
use std::vec;
use std::{
    io::{BufReader, Read, Write},
    net::{TcpListener, TcpStream},
};

#[derive(Debug, PartialEq, Clone)]
enum RespValue {
    Integer(i64),
    SimpleString(String),
    BulkString(String),
    Array(Vec<RespValue>),
}

impl From<RespValue> for Vec<u8> {
    fn from(value: RespValue) -> Self {
        match value {
            RespValue::SimpleString(s) => format!("+{}\r\n", s).into_bytes(),
            RespValue::BulkString(s) => format!("${}\r\n{}\r\n", s.len(), s).into_bytes(),
            _ => todo!(),
        }
    }
}

impl From<&RespValue> for Vec<u8> {
    fn from(value: &RespValue) -> Self {
        value.clone().into()
    }
}

struct RespReader {
    reader: BufReader<TcpStream>,
}

impl RespReader {
    fn new(stream: TcpStream) -> Self {
        Self {
            reader: BufReader::new(stream),
        }
    }
    fn read_byte(&mut self) -> Option<u8> {
        let mut buf = [0; 1];
        if let Ok(_) = self.reader.read_exact(&mut buf) {
            return Some(buf[0]);
        }
        None
    }

    fn read_len(&mut self) -> Result<isize, String> {
        let mut buf = Vec::new();
        self.reader.read_until(b'\n', &mut buf).ok();
        Ok(String::from_utf8_lossy(&buf[..buf.len() - 2])
            .parse::<isize>()
            .ok()
            .unwrap())
    }

    fn read_string(&mut self, is_simple: bool) -> Result<RespValue, FromUtf8Error> {
        if is_simple {
            let mut buf = String::new();
            self.reader
                .read_line(&mut buf)
                .expect("Failed to read simple string");
            let s = buf.trim_end_matches(['\r', '\n']).to_string();
            return Ok(RespValue::SimpleString(s));
        }
        let len = self.read_len().expect("Failed to read string length");
        if len < 0 {
            todo!()
        }
        let mut buf = vec![0; len as usize];
        self.reader.read_exact(&mut buf).ok();
        self.reader.consume(2); // advance CRLF
        match String::from_utf8(buf) {
            Ok(s) => Ok(RespValue::BulkString(s)),
            Err(e) => Err(e),
        }
    }

    fn read_array(&mut self) -> Result<RespValue, String> {
        let len = self.read_len().ok().unwrap();
        if len < 0 {
            todo!()
        }
        let len = len as usize;
        let mut result: Vec<RespValue> = Vec::with_capacity(len);

        for _ in 0..len {
            match self.read() {
                Ok(value) => result.push(value),
                Err(e) => return Err(e),
            }
        }
        Ok(RespValue::Array(result))
    }

    fn read(&mut self) -> Result<RespValue, String> {
        match self.read_byte() {
            Some(b'+') => self.read_string(true).map_err(|e| e.to_string()),
            Some(b'*') => self.read_array().map_err(|e| e.to_string()),
            Some(b'$') => self.read_string(false).map_err(|e| e.to_string()),
            _ => Err("Invalid start byte".to_string()),
        }
    }
}

fn handle_stream(mut stream: TcpStream) {
    let reader_stream = stream.try_clone().unwrap();
    let mut resp_reader = RespReader::new(reader_stream);
    let mut store: HashMap<String, (String, Option<SystemTime>)> = HashMap::new();
    loop {
        if let Ok(resp) = resp_reader.read() {
            match resp {
                RespValue::SimpleString(s) => {
                    if s == "PING" {
                        stream.write_all(b"+PONG\r\n").unwrap();
                    }
                }
                RespValue::Array(arr) => {
                    if arr.len() == 0 {
                        continue;
                    }
                    let (cmd, args) = arr.split_first().unwrap();
                    if let RespValue::BulkString(cmd) = cmd {
                        match cmd.as_str() {
                            "PING" => {
                                stream.write_all(b"+PONG\r\n").unwrap();
                            }
                            "ECHO" => {
                                if let RespValue::BulkString(msg) = &args[0]
                                    && args.len() == 1
                                {
                                    let reply = RespValue::BulkString(msg.clone());
                                    let bytes: Vec<u8> = reply.into();
                                    stream.write_all(&bytes).ok();
                                }
                            }
                            "SET" => {
                                let RespValue::BulkString(key) = args[0].clone() else {
                                    stream.write_all(b"-ERR invalid key\r\n").unwrap();
                                    continue;
                                };
                                let RespValue::BulkString(value) = args[1].clone() else {
                                    stream.write_all(b"-ERR invalid value\r\n").unwrap();
                                    continue;
                                };
                                let mut ttl: Option<SystemTime> = None;
                                if args.len() > 3 {
                                    let [
                                        RespValue::BulkString(precision),
                                        RespValue::BulkString(ttl_str),
                                    ] = [args[2].clone(), args[3].clone()]
                                    else {
                                        stream.write_all(b"-1\r\n").unwrap();
                                        continue;
                                    };
                                    let mut dur = Duration::new(0, 0);
                                    if precision == "EX" {
                                        dur = Duration::from_secs(ttl_str.parse::<u64>().unwrap());
                                    } else if precision == "PX" {
                                        dur =
                                            Duration::from_millis(ttl_str.parse::<u64>().unwrap());
                                    }
                                    ttl = Some(SystemTime::now().add(dur));
                                }

                                store.entry(key).or_insert((value, ttl));
                                stream.write_all(b"+OK\r\n").unwrap();
                            }
                            "GET" => {
                                let RespValue::BulkString(key) = args[0].clone() else {
                                    stream.write_all(b"$-1\r\n").unwrap();
                                    continue;
                                };
                                match store.get(&key) {
                                    Some((value, expiry)) => {
                                        if let Some(ttl) = expiry
                                            && ttl.clone() >= SystemTime::now()
                                        {
                                            return stream.write_all(b"$-1\r\n").unwrap();
                                        }
                                        let value = RespValue::BulkString(value.clone());
                                        let bytes: Vec<u8> = value.into();
                                        stream.write_all(&bytes).unwrap();
                                    }
                                    None => stream.write_all(b"$-1\r\n").unwrap(),
                                }
                            }
                            _ => continue,
                        }
                    }
                }
                _ => todo!(),
            }
        }
    }
}

fn main() {
    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();

    let mut threads: Vec<JoinHandle<()>> = Vec::new();

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                threads.push(std::thread::spawn(move || handle_stream(stream)));
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }

    for t in threads {
        t.join().unwrap();
    }
}
