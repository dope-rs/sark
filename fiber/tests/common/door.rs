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

    /// a folder for its files, empty at the start of each run
    pub fn home(name: &str) -> io::Result<path::PathBuf> {
        use std::{fs::create_dir_all, path::Path};
        let home = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
        if home.exists() {
            use std::fs::remove_dir_all;
            remove_dir_all(&home)?;
        }
        create_dir_all(&home)?;
        Ok(home)
    }

    pub fn dial(&self) -> io::Result<net::TcpStream> {
        dope_test::Server::reach(self.0)
    }
}
