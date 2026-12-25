use sark_fiber::run;
use std::{io, net, path};

/// a server in a thread of this program, which can hold one
pub struct Door(pub net::SocketAddr);

impl Door {
    /// `run` is the server's own; its door is open when this returns
    pub fn open(
        run: impl FnOnce(net::SocketAddr) -> Result<(), run::Error> + Send + 'static,
    ) -> Self {
        use std::thread::spawn;
        let [addr] = dope_test::Server::free().expect("a free door");
        let server = spawn(move || run(addr).expect("serve"));
        while net::TcpStream::connect(addr).is_err() {
            assert!(!server.is_finished(), "the server has ended");
            use std::{thread::sleep, time::Duration};
            sleep(Duration::from_millis(1));
        }
        Self(addr)
    }

    /// a folder for its files, of this run alone and until it ends
    pub fn home(name: &str) -> io::Result<path::PathBuf> {
        use dope_test::Dir;
        use std::mem::forget;
        let dir = Dir::new(env!("CARGO_TARGET_TMPDIR"), name);
        let home = dir.to_path_buf();
        forget(dir);
        Ok(home)
    }

    pub fn dial(&self) -> io::Result<net::TcpStream> {
        dope_test::Server::reach(self.0)
    }
}
