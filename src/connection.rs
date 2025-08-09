use bytes::{Buf, BufMut, Bytes, BytesMut};
use itoa::Buffer;
use mini_redis::{Frame, Result};
use monoio::{
    io::{AsyncReadRent, AsyncWriteRent, AsyncWriteRentExt, BufReader, BufWriter, Splitable},
    net::{
        TcpStream,
        tcp::{TcpOwnedReadHalf, TcpOwnedWriteHalf},
    },
};

pub struct Connection {
    reader: BufReader<TcpOwnedReadHalf>,
    writer: BufWriter<TcpOwnedWriteHalf>,
    acc: BytesMut,
    slab: BytesMut,
    out: BytesMut,
    itoa: Buffer,
}

impl Connection {
    pub fn new(stream: TcpStream) -> Self {
        let (r, w) = stream.into_split();
        Self {
            reader: BufReader::new(r),
            writer: BufWriter::new(w),
            acc: BytesMut::with_capacity(8 * 1024),
            slab: BytesMut::with_capacity(4 * 1024),
            out: BytesMut::with_capacity(128),
            itoa: Buffer::new(),
        }
    }

    pub async fn read_frame(&mut self) -> mini_redis::Result<Option<mini_redis::Frame>> {
        loop {
            if let Some(f) = self.try_parse()? {
                return Ok(Some(f));
            }

            let (res, b) = self.reader.read(std::mem::take(&mut self.slab)).await;
            self.slab = b;
            let n = res?;
            if n == 0 {
                return if self.acc.is_empty() {
                    Ok(None)
                } else {
                    Err("connection reset by peer".into())
                };
            }
            self.acc.extend_from_slice(&self.slab[..n]);
            self.slab.clear();
        }
    }

    fn try_parse(&mut self) -> Result<Option<Frame>> {
        use mini_redis::frame::Error::Incomplete;
        use std::io::Cursor;

        let mut cur = Cursor::new(&self.acc[..]);
        match Frame::parse(&mut cur) {
            Ok(frame) => {
                let consumed = cur.position() as usize;
                self.acc.advance(consumed); // O(1) drop prefix
                Ok(Some(frame))
            }
            Err(Incomplete) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    pub async fn write_frame(&mut self, frame: &Frame) -> Result<()> {
        match frame {
            Frame::Simple(val) => {
                self.out.clear();
                self.out.put_u8(b'+');
                self.out.extend_from_slice(val.as_bytes());
                self.out.extend_from_slice(b"\r\n");
                self.writer.write_all(self.out.split().freeze()).await.0?;
            }
            Frame::Error(val) => {
                self.out.clear();
                self.out.put_u8(b'-');
                self.out.extend_from_slice(val.as_bytes());
                self.out.extend_from_slice(b"\r\n");
                self.writer.write_all(self.out.split().freeze()).await.0?;
            }
            Frame::Integer(val) => {
                self.out.clear();
                self.out.put_u8(b':');
                self.out
                    .extend_from_slice(self.itoa.format(*val).as_bytes());
                self.out.extend_from_slice(b"\r\n");
                self.writer.write_all(self.out.split().freeze()).await.0?;
            }
            Frame::Null => {
                self.writer.write_all(b"$-1\r\n").await.0?;
            }
            Frame::Bulk(val) => {
                let len = val.len();
                self.out.clear();
                self.out.put_u8(b'$');
                self.out
                    .extend_from_slice(self.itoa.format(len as u64).as_bytes());
                self.out.extend_from_slice(b"\r\n");

                self.writer.write_all(self.out.split().freeze()).await.0?;
                self.writer.write_all(val.clone()).await.0?;
                self.writer.write_all(Bytes::from_static(b"\r\n")).await.0?;
            }
            Frame::Array(_val) => unimplemented!(),
        }
        self.writer.flush().await?;
        Ok(())
    }
}
