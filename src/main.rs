#![allow(unused_imports)]
use std::thread::{JoinHandle, spawn};
use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
};

fn handle_stream(mut stream: TcpStream) {
    loop {
        let mut buf = [0; 1024];
        match stream.read(&mut buf) {
            Ok(0) => break,
            Ok(_) => {
                stream.write_all(b"+PONG\r\n").unwrap();
            }
            Err(e) => {
                println!("error: {}", e);
                break;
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
