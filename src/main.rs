use std::collections::HashMap;
use std::sync::{Arc, RwLock};

#[derive(Clone)]
struct KvStore {

    db: Arc<RwLock<HashMap<String, String>>>,
}

impl KvStore {
    fn new() -> Self {
        KvStore {
            db: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    fn set(&self, key: String, value: String) {
        let mut db = self.db.write().unwrap();
        db.insert(key, value);
    }


    fn get(&self, key: &str) -> Option<String> {

        let db = self.db.read().unwrap();
        db.get(key).cloned()
    }
}

#[tokio::main]
async fn main() {
    let store = KvStore::new();

    let store_clone1 = store.clone();
    let handle1 = tokio::spawn(async move {
        store_clone1.set("course".to_string(), "Advanced Programming".to_string());
        println!("Thread 1: Saved 'course' data.");
    });

    let store_clone2 = store.clone();
    let handle2 = tokio::spawn(async move {
        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
        if let Some(value) = store_clone2.get("course") {
            println!("Thread 2: Read 'course' and got: '{}'", value);
        } else {
            println!("Thread 2: Data not found!");
        }
    });

    let _ = tokio::join!(handle1, handle2);
}