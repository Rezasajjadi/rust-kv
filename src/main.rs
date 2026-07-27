use std::collections::HashMap;
use std::fs::{OpenOptions, File};
use std::io::{BufRead, BufReader, Write};
use std::sync::{Arc, RwLock};
use serde::{Serialize, Deserialize};
use tokio::net::{TcpListener, TcpStream};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Serialize, Deserialize, Debug)]
enum Command {
    Set { key: String, value: String },
}

#[derive(Clone)]
struct KvStore {
    db: Arc<RwLock<HashMap<String, String>>>,
    log_file: Arc<std::sync::Mutex<File>>,
}

impl KvStore {
    fn new(log_path: &str) -> Self {
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .append(true)
            .open(log_path)
            .expect("Cannot open or create log file");

        let mut store = KvStore {
            db: Arc::new(RwLock::new(HashMap::new())),
            log_file: Arc::new(std::sync::Mutex::new(file)),
        };

        store.load_from_disk(log_path);
        store
    }

    fn set(&self, key: String, value: String) {
        {
            let mut db = self.db.write().unwrap();
            db.insert(key.clone(), value.clone());
        }

        let cmd = Command::Set { key, value };
        let mut log = self.log_file.lock().unwrap();
        let mut json_bytes = serde_json::to_vec(&cmd).unwrap();
        json_bytes.push(b'\n');
        let _ = log.write_all(&json_bytes);
        let _ = log.flush();
    }

    fn get(&self, key: &str) -> Option<String> {
        let db = self.db.read().unwrap();
        db.get(key).cloned()
    }

    fn load_from_disk(&mut self, log_path: &str) {
        if let Ok(f) = File::open(log_path) {
            let reader = BufReader::new(f);
            let mut db = self.db.write().unwrap();
            for line in reader.lines() {
                if let Ok(line_str) = line {
                    if let Ok(Command::Set { key, value }) = serde_json::from_str::<Command>(&line_str) {
                        db.insert(key, value);
                    }
                }
            }
            println!("Database successfully recovered from disk log.");
        }
    }
}

async fn handle_client(mut socket: TcpStream, store: KvStore) {
    let mut buffer = [0; 1024];
    loop {
        let bytes_read = match socket.read(&mut buffer).await {
            Ok(0) => return, // کلاینت دیسکانکت شده است
            Ok(n) => n,
            Err(_) => return,
        };
        let request = String::from_utf8_lossy(&buffer[..bytes_read]);
        let trimmed_req = request.trim();
        let parts: Vec<&str> = trimmed_req.split_whitespace().collect();
        if parts.is_empty() { continue; }
        let response = match parts[0].to_uppercase().as_str() {
            "SET" => {
                if parts.len() >= 3 {
                    let key = parts[1].to_string();
                    let value = parts[2..].join(" ");
                    store.set(key, value);
                    "OK\n".to_string()
                } else {
                    "ERR: Usage: SET <key> <value>\n".to_string()
                }
            }
            "GET" => {
                if parts.len() == 2 {
                    match store.get(parts[1]) {
                        Some(val) => format!("VALUE: {}\n", val),
                        None => "ERR: Key not found\n".to_string(),
                    }
                } else {
                    "ERR: Usage: GET <key>\n".to_string()
                }
            }
            _ => "ERR: Unknown command. Use GET or SET\n".to_string(),
        };
        if socket.write_all(response.as_bytes()).await.is_err() {
            break;
        }
    }
}

#[tokio::main]
async fn main() {
    let log_file_path = "kv_log.json";
    let store = KvStore::new(log_file_path);

    let listener = TcpListener::bind("127.0.0.1:4000").await.unwrap();
    println!("🚀 Rust Key-Value Server is running on 127.0.0.1:4000");

    loop {
        let (socket, _) = listener.accept().await.unwrap();
        let store_clone = store.clone();
        tokio::spawn(async move {
            handle_client(socket, store_clone).await;
        });
    }
}