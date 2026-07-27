use std::collections::HashMap;
use std::fs::{OpenOptions, File};
use std::io::{BufRead, BufReader, Write};
use std::sync::{Arc, RwLock};
use serde::{Serialize, Deserialize};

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

        log.write_all(&json_bytes).expect("Failed to write to log file");
        log.flush().expect("Failed to flush log file to disk");
    }
    fn get(&self, key: &str) -> Option<String> {
        let db = self.db.read().unwrap();
        db.get(key).cloned()
    }
    fn load_from_disk(&mut self, log_path: &str) {
        let file = File::open(log_path);
        if let Ok(f) = file {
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
#[tokio::main]
async fn main() {
    let log_file_path = "kv_log.json";
    println!("--- Starting up the Database ---");
    let store = KvStore::new(log_file_path);
    if let Some(val) = store.get("project") {
        println!("Recovered key 'project': {}", val);
    } else {
        println!("Key 'project' not found. Creating it now...");
        store.set("project".to_string(), "Rust Key-Value Store".to_string());
    }
    store.set("status".to_string(), "Persistent Mode Active".to_string());
    println!("Data saved. Try running 'cargo run' again to see crash recovery in action!");
}