#![allow(unused_imports)]
use std::collections::HashMap;
use std::io::Error;
use std::ops::{Add, Rem};
use std::sync::{Arc, RwLock};
use std::thread::{JoinHandle, spawn};
use std::time::SystemTime;
use std::time::{Duration, Instant};
use std::vec;
use std::{
    io::Write,
    net::{TcpListener, TcpStream},
};

use codecrafters_redis::range_from_end;
use codecrafters_redis::resp::{RespReader, RespValue};
use codecrafters_redis::store::{DataStore, StoreError, StoreValue, StreamValue};

fn handle_stream(mut stream: TcpStream, data_store: Arc<RwLock<DataStore>>) {
    let reader_stream = stream.try_clone().unwrap();
    let mut resp_reader = RespReader::new(reader_stream);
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
                                let mut ttl: Option<Instant> = None;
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
                                    ttl = Some(Instant::now().add(dur));
                                }

                                let value = StoreValue::String(value);
                                data_store.write().unwrap().set(&key, value, ttl).ok();

                                stream.write_all(b"+OK\r\n").unwrap();
                            }
                            "GET" => {
                                let RespValue::BulkString(key) = args[0].clone() else {
                                    stream.write_all(b"$-1\r\n").unwrap();
                                    continue;
                                };
                                match data_store.read().unwrap().get(&key) {
                                    Ok(StoreValue::String(value)) => {
                                        let value = RespValue::BulkString(value.clone());
                                        let bytes: Vec<u8> = value.into();
                                        stream.write_all(&bytes).unwrap();
                                    }
                                    _ => stream.write_all(b"$-1\r\n").unwrap(),
                                }
                            }
                            "RPUSH" | "LPUSH" => {
                                let mut args_iter = args.iter();
                                let Some(RespValue::BulkString(key)) = args_iter.next() else {
                                    stream.write_all(b"-ERR wrong type\r\n").unwrap();
                                    continue;
                                };
                                let mut values: Vec<String> = Vec::new();
                                while let Some(arg) = args_iter.next() {
                                    if let RespValue::BulkString(value) = arg.clone() {
                                        values.push(value);
                                    };
                                }
                                let len;
                                if cmd == "RPUSH" {
                                    len = data_store.write().unwrap().rpush(key, values).expect(
                                        format!("Failed to {} values to {}", cmd, key).as_str(),
                                    );
                                } else {
                                    len = data_store.write().unwrap().lpush(key, values).expect(
                                        format!("Failed to {} values to {}", cmd, key).as_str(),
                                    );
                                }
                                let len = RespValue::Integer(len as i64);
                                let bytes: Vec<u8> = len.into();
                                stream.write_all(&bytes).unwrap();
                            }
                            "LRANGE" => {
                                let RespValue::BulkString(key) = args[0].clone() else {
                                    stream.write_all(b"-ERR wrong type\r\n").unwrap();
                                    continue;
                                };
                                let (RespValue::BulkString(start), RespValue::BulkString(stop)) =
                                    (args[1].clone(), args[2].clone())
                                else {
                                    stream.write_all(b"-ERR wrong type\r\n").unwrap();
                                    continue;
                                };

                                let start = start.parse::<isize>().unwrap();
                                let stop = stop.parse::<isize>().unwrap();

                                let Ok(list) = data_store.read().unwrap().lrange(&key, start, stop)
                                else {
                                    stream.write_all(b"*0\r\n").unwrap();
                                    continue;
                                };

                                let list: RespValue = list.into();
                                let bytes: Vec<u8> = list.into();
                                stream.write_all(&bytes).unwrap();
                            }
                            "LLEN" => {
                                let RespValue::BulkString(key) = args[0].clone() else {
                                    stream.write_all(b"-ERR wrong type\r\n").unwrap();
                                    continue;
                                };
                                let len = match data_store.read().unwrap().llen(&key) {
                                    Ok(l) => l,
                                    Err(_) => 0,
                                };
                                let len = RespValue::Integer(len as i64);
                                let bytes: Vec<u8> = len.into();
                                stream.write_all(&bytes).unwrap();
                            }
                            "LPOP" => {
                                let RespValue::BulkString(key) = args[0].clone() else {
                                    stream.write_all(b"-ERR wrong type\r\n").unwrap();
                                    continue;
                                };
                                let mut num_elems_to_pop: usize = 1;
                                if let Some(RespValue::BulkString(elems)) = args.get(1) {
                                    num_elems_to_pop = elems.parse().unwrap();
                                };
                                let result = match data_store
                                    .write()
                                    .unwrap()
                                    .lpop(&key, Some(num_elems_to_pop))
                                {
                                    Ok(elems) if elems.len() > 1 => RespValue::Array(
                                        elems
                                            .iter()
                                            .map(|v| RespValue::BulkString(v.clone()))
                                            .collect(),
                                    ),
                                    Ok(elems) if elems.len() == 1 => {
                                        RespValue::BulkString(elems.into_iter().next().unwrap())
                                    }
                                    _ => {
                                        continue;
                                    }
                                };

                                let bytes: Vec<u8> = result.into();
                                stream.write_all(&bytes).unwrap();
                            }
                            "BLPOP" => {
                                let RespValue::BulkString(key) = args[0].clone() else {
                                    stream.write_all(b"-ERR wrong type\r\n").unwrap();
                                    continue;
                                };
                                let timeout: Option<Instant>;
                                if let Some(RespValue::BulkString(value)) = args.get(1)
                                    && value != "0"
                                {
                                    let time = value.parse::<f64>().unwrap();
                                    let dur_msec = Duration::from_millis((time * 1000.0) as u64);

                                    timeout = Some(Instant::now().add(dur_msec));
                                } else {
                                    timeout = None;
                                };

                                loop {
                                    match data_store.write().unwrap().lpop(&key, Some(1)) {
                                        Ok(mut elems) if !elems.is_empty() => {
                                            let value = elems.remove(0);
                                            let result = RespValue::Array(vec![
                                                RespValue::BulkString(key.clone()),
                                                RespValue::BulkString(value),
                                            ]);
                                            let bytes: Vec<u8> = result.into();
                                            stream.write_all(&bytes).unwrap();
                                            break;
                                        }
                                        Ok(_) => {}
                                        Err(StoreError::NotFound) => {}
                                        Err(_) => {
                                            stream.write_all(b"-ERR internal error\r\n").unwrap();
                                            break;
                                        }
                                    }
                                    if let Some(timeout) = timeout {
                                        if timeout <= Instant::now() {
                                            stream.write_all(b"*-1\r\n").unwrap();
                                            break;
                                        }
                                    }

                                    std::thread::sleep(Duration::from_millis(500));
                                }
                            }
                            "TYPE" => {
                                let RespValue::BulkString(key) = args[0].clone() else {
                                    stream.write_all(b"-ERR wrong type\r\n").unwrap();
                                    continue;
                                };

                                let key_type: &str = match data_store.read().unwrap().get(&key) {
                                    Ok(v) => match v {
                                        StoreValue::String(_) => "string",
                                        StoreValue::List(_) => "array",
                                        StoreValue::Set(_) => "set",
                                        StoreValue::Hash(_) => "hash",
                                        StoreValue::Stream(_) => "stream",
                                    },
                                    Err(_) => "none",
                                };

                                let ret = RespValue::SimpleString(key_type.into());
                                let bytes: Vec<u8> = ret.into();
                                stream.write_all(&bytes).unwrap();
                            }
                            "XADD" => {
                                let mut args_iter = args.iter();
                                let Some(RespValue::BulkString(key)) = args_iter.next() else {
                                    stream.write_all(b"-ERR wrong type\r\n").unwrap();
                                    continue;
                                };
                                let Some(RespValue::BulkString(id)) = args_iter.next() else {
                                    stream.write_all(b"-ERR wrong type\r\n").unwrap();
                                    continue;
                                };
                                let mut values: Vec<(String, String)> = Vec::new();
                                while let (Some(k), Some(v)) = (args_iter.next(), args_iter.next())
                                {
                                    let RespValue::BulkString(k) = k.clone() else {
                                        todo!()
                                    };
                                    let RespValue::BulkString(v) = v.clone() else {
                                        todo!()
                                    };
                                    values.push((k, v))
                                }

                                if let Ok(id) = data_store
                                    .write()
                                    .unwrap()
                                    .xadd(key, StreamValue::new(id.clone(), values))
                                {
                                    let ret = RespValue::BulkString(id.into());
                                    let bytes: Vec<u8> = ret.into();
                                    stream.write_all(&bytes).unwrap();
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
    let store = Arc::new(RwLock::new(DataStore::new()));

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let store = Arc::clone(&store);
                threads.push(std::thread::spawn(move || handle_stream(stream, store)));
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
