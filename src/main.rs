#![allow(unused_imports)]
use std::{
    io::{Read, Write},
    net::TcpListener,
};

fn main() {
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    println!("Logs from your program will appear here!");

    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();

    loop {
        for stream in listener.incoming() {
            match stream {
                Ok(mut stream) => loop {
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
                },
                Err(e) => {
                    println!("error: {}", e);
                }
            }
        }
    }
}
