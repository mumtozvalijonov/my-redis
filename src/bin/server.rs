use core::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;

use ahash::{AHashMap, RandomState};
use bytes::Bytes;
use mini_redis::Command::{self, Get, Set};
use mini_redis::Frame;
use monoio::net::{TcpListener, TcpStream};
use my_redis::connection::Connection;

type Db = std::rc::Rc<std::cell::RefCell<AHashMap<Arc<str>, Bytes, RandomState>>>;

#[monoio::main]
async fn main() {
    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();
    let db = Rc::new(RefCell::new(AHashMap::new()));

    loop {
        let (socket, _) = listener.accept().await.unwrap();
        let db = db.clone();
        monoio::spawn(async move {
            process(socket, db).await;
        });
    }
}

async fn process(socket: TcpStream, db: Db) {
    let _ = socket.set_nodelay(true);
    let mut connection = Connection::new(socket);

    loop {
        match connection.read_frame().await {
            Ok(Some(frame)) => {
                let response = match Command::from_frame(frame) {
                    Ok(Set(cmd)) => {
                        db.borrow_mut()
                            .insert(Arc::from(cmd.key()), cmd.value().clone());
                        Frame::Simple("OK".to_string())
                    }
                    Ok(Get(cmd)) => {
                        if let Some(v) = db.borrow().get(cmd.key()) {
                            Frame::Bulk(v.clone())
                        } else {
                            Frame::Null
                        }
                    }
                    Ok(other) => {
                        eprintln!("unimplemented {other:?}");
                        Frame::Null
                    }
                    Err(e) => {
                        eprintln!("bad frame: {e}");
                        break; // malformed request; drop connection
                    }
                };

                if let Err(e) = connection.write_frame(&response).await {
                    eprintln!("write error (closing conn): {e}");
                    break;
                }
            }
            Ok(None) => break, // clean EOF
            Err(e) => {
                eprintln!("read error (closing conn): {e}");
                break; // includes ConnectionReset
            }
        }
    }
}
