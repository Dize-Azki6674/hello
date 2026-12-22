use hello::ThreadPool;

use std::fs::{self, File};
use std::io::{self, prelude::*};
use std::net::{TcpListener, TcpStream};

use std::sync::mpsc;
use std::thread;
use std::time::Duration;


fn main() -> io::Result<()> {
    let (sender, receiver) = mpsc::channel();

    let thread = thread::spawn(move || {
        let mut buffer = String::new();
        loop {
            println!("Enter 'exit' to terminate");
            io::stdin().read_line(&mut buffer).expect("Failed to read line");

            if buffer.trim() == "exit" {
                sender.send(true).unwrap();
                break;
            }

            buffer.clear();
        }
    });

    let mut pool = ThreadPool::new(4);
    let listener = TcpListener::bind("127.0.0.1:7878").unwrap();
    listener.set_nonblocking(true)?;

    for (id, stream) in listener.incoming().enumerate() {
        if receiver.try_recv().unwrap_or(false) {
            break;
        }

        match stream {
            Ok(s) => {
                pool.execute(move || -> (usize, io::Result<()>) {
                    //panic!("意図的なパニック")
                    (id, handle_connection(s))
                }).expect("No threads left alive in the pool");
            },
            Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(100));
                continue;
            },
            Err(e) => return Err(e),
        }
        
    }

    let results = pool.terminate();
    println!("ThreadPool terminated.");

    thread.join().unwrap();
    println!("stdin thread terminated.");

    fs::create_dir_all("output")?;
    let mut file = File::create("output/output.csv").unwrap();
    writeln!(file, "job_id, result")?;

    for (id, result) in results.expect("First terminate should be successed").iter() {
        writeln!(file, "{}, {:?}", id, result)?;
    }

    Ok(())
}

fn handle_connection(mut stream: TcpStream) -> io::Result<()> {
    let mut buffer = [0; 1024];
    stream.read(&mut buffer)?;
    // println!("Request: {}", String::from_utf8_lossy(&buffer[..]));

    let get = b"GET / HTTP/1.1\r\n";
    let sleep = b"GET /sleep HTTP/1.1\r\n";

    let (status_line, filename) = if buffer.starts_with(get) {
        ("HTTP/1.1 200 OK\r\n\r\n", "hello.html")
    } else if buffer.starts_with(sleep) {
        thread::sleep(Duration::from_secs(5));
        ("HTTP/1.1 200 OK\r\n\r\n", "hello.html")
    } else {
        ("HTTP/1.1 404 NOT FOUND\r\n\r\n", "404.html")
    };

    let mut file = File::open(filename)?;
    let mut contents = String::new();
    file.read_to_string(&mut contents)?;

    let response = format!("{}{}", status_line, contents);

    stream.write(response.as_bytes())?;
    stream.flush()?;

    Ok(())
}