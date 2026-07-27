use tokio::net::TcpStream;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use std::io::{self, Write};

#[tokio::main]
async fn main() {
    let mut stream = TcpStream::connect("127.0.0.1:4000")
        .await
        .expect("❌ Could not connect to the Rust KV-Server. Is the server running?");

    println!("⚡ Connected to Rust Key-Value Store!");
    println!("Available commands: SET <key> <value> | GET <key> | exit\n");

    let mut input = String::new();

    loop {
        print!("kv-store> ");
        io::stdout().flush().unwrap();

        input.clear();
        io::stdin().read_line(&mut input).expect("Failed to read line");

        let trimmed = input.trim();
        if trimmed.to_lowercase() == "exit" {
            println!("Goodbye!");
            break;
        }

        if trimmed.is_empty() { continue; }
        if stream.write_all(trimmed.as_bytes()).await.is_err() {
            println!("❌ Connection to server lost.");
            break;
        }
        let mut buffer = [0; 1024];
        match stream.read(&mut buffer).await {
            Ok(0) => {
                println!("❌ Server closed the connection.");
                break;
            }
            Ok(n) => {
                let response = String::from_utf8_lossy(&buffer[..n]);
                print!("{}", response);
            }
            Err(_) => {
                println!("❌ Error reading response from server.");
                break;
            }
        }
    }
}