use std::{
    io::{BufRead, BufReader, Read},
    net::TcpStream,
};

#[derive(Debug, PartialEq, Clone)]
pub enum RespValue {
    Integer(i64),
    SimpleString(String),
    BulkString(String),
    Array(Vec<RespValue>),
}

impl From<RespValue> for Vec<u8> {
    fn from(value: RespValue) -> Self {
        String::from(value).into_bytes()
    }
}

impl From<RespValue> for String {
    fn from(value: RespValue) -> Self {
        match value {
            RespValue::SimpleString(s) => format!("+{}\r\n", s),
            RespValue::BulkString(s) => format!("${}\r\n{}\r\n", s.len(), s),
            RespValue::Integer(i) => format!(":{}\r\n", i),
            RespValue::Array(arr) => {
                format!(
                    "*{}\r\n{}",
                    arr.len(),
                    arr.iter()
                        .map(|v| String::from(v))
                        .collect::<Vec<_>>()
                        .join("")
                )
            }
        }
    }
}

impl From<&RespValue> for Vec<u8> {
    fn from(value: &RespValue) -> Self {
        value.clone().into()
    }
}

impl From<&RespValue> for String {
    fn from(value: &RespValue) -> Self {
        String::from(value.clone())
    }
}

impl From<Vec<String>> for RespValue {
    fn from(value: Vec<String>) -> Self {
        RespValue::Array(
            value
                .iter()
                .map(|v| RespValue::BulkString(v.clone()))
                .collect(),
        )
    }
}

pub struct RespReader {
    reader: BufReader<TcpStream>,
}

impl RespReader {
    pub fn new(stream: TcpStream) -> Self {
        Self {
            reader: BufReader::new(stream),
        }
    }
    pub fn read_byte(&mut self) -> Option<u8> {
        let mut buf = [0; 1];
        if let Ok(_) = self.reader.read_exact(&mut buf) {
            return Some(buf[0]);
        }
        None
    }

    pub fn read_int(&mut self) -> Result<RespValue, String> {
        let mut buf = Vec::new();
        self.reader.read_until(b'\n', &mut buf).ok();
        match String::from_utf8_lossy(&buf[..buf.len() - 2]).parse::<i64>() {
            Ok(i) => Ok(RespValue::Integer(i)),
            Err(e) => Err(e.to_string()),
        }
    }

    pub fn read_string(&mut self, is_simple: bool) -> Result<RespValue, String> {
        if is_simple {
            let mut buf = String::new();
            self.reader
                .read_line(&mut buf)
                .expect("Failed to read simple string");
            let s = buf.trim_end_matches(['\r', '\n']).to_string();
            return Ok(RespValue::SimpleString(s));
        }
        let Ok(RespValue::Integer(len)) = self.read_int() else {
            return Err("Failed to parse string length".to_string());
        };
        if len < 0 {
            todo!()
        }
        let mut buf = vec![0; len as usize];
        self.reader.read_exact(&mut buf).ok();
        self.reader.consume(2); // advance CRLF
        match String::from_utf8(buf) {
            Ok(s) => Ok(RespValue::BulkString(s)),
            Err(e) => Err(e.to_string()),
        }
    }

    pub fn read_array(&mut self) -> Result<RespValue, String> {
        let Ok(RespValue::Integer(len)) = self.read_int() else {
            return Err(format!("Failed to get array len"));
        };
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

    pub fn read(&mut self) -> Result<RespValue, String> {
        match self.read_byte() {
            Some(b'+') => self.read_string(true).map_err(|e| e.to_string()),
            Some(b'*') => self.read_array().map_err(|e| e.to_string()),
            Some(b':') => self.read_int(),
            Some(b'$') => self.read_string(false).map_err(|e| e.to_string()),
            _ => Err("Invalid start byte".to_string()),
        }
    }
}
