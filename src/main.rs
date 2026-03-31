#![allow(unused_imports)]
use std::{
    io::{Read, Write},
    net::TcpListener,
};

fn main() {
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    println!("Logs from your program will appear here!");

    // Uncomment the code below to pass the first stage
    //
    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();

    for stream in listener.incoming() {
        match stream {
            Ok(mut stream) => {
                let mut buf = Vec::new();
                let _ = stream.read_to_end(&mut buf);
                let Ok(command) = String::from_utf8(buf) else {
                    eprintln!("Failed to parse");
                    continue;
                };
                match command.as_str() {
                    "PING" => stream.write_all(b"+PONG\r\n").unwrap(),
                    _ => {}
                };
                println!("accepted new connection");
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}
