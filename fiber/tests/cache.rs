use dope::timer;
use dope_fiber::resource::store;
use dope_test::http;
use sark_fiber::run;
use std::{
    cell, collections, fmt, io, net,
    sync::{self, atomic},
    thread,
};

pub mod common;

const LIFE: std::time::Duration = std::time::Duration::from_millis(900);
const SLOW: std::time::Duration = std::time::Duration::from_millis(150);
const STUCK: std::time::Duration = std::time::Duration::from_secs(20);
const WILD: usize = 14;
const TRIP: std::time::Duration = std::time::Duration::from_millis(1);

struct Ear {
    name: String,
    news: collections::VecDeque<Option<String>>,
}

enum Cell {
    Mark(u32),
    Text(Vec<u8>),
}

struct Book {
    cells: collections::BTreeMap<String, (Cell, std::time::Instant)>,
    ears: Vec<Ear>,
    is_cut: bool,
    marks: u32,
    reads: u32,
    fills: u32,
    stored: [u32; 16],
    loads: [u32; 16],
}

static BOOK: sync::Mutex<Book> = sync::Mutex::new(Book {
    cells: collections::BTreeMap::new(),
    ears: Vec::new(),
    is_cut: false,
    marks: 0,
    reads: 0,
    fills: 0,
    stored: [1; 16],
    loads: [0; 16],
});

fn book() -> sync::MutexGuard<'static, Book> {
    BOOK.lock().expect("book")
}

impl Book {
    fn roll(&mut self) -> u32 {
        self.marks += 1;
        self.marks.wrapping_mul(0x9e37_79b1) >> 30
    }

    fn tell(&mut self, name: &str, key: &str) {
        for ear in &mut self.ears {
            if ear.name == name && !self.is_cut {
                ear.news.push_back(Some(key.to_owned()));
            }
        }
    }

    fn cut(&mut self, is_cut: bool) {
        self.is_cut = is_cut;
        for ear in &mut self.ears {
            ear.news.push_back(None);
        }
    }
}

fn trip() -> sark_fiber::time::Sleep {
    sark_fiber::time::sleep(TRIP * book().roll())
}

#[derive(Clone, Copy)]
struct Stand;

struct Keys {
    name: String,
    ear: cell::OnceCell<usize>,
}

impl Keys {
    fn whole(&self, key: impl fmt::Display) -> String {
        format!("{}:{key}", self.name)
    }
}

impl<K: fmt::Display + std::str::FromStr> store::Behind<K> for Stand {
    type Keys = Keys;
    type Mark = (String, u32);

    fn is_heard(keys: &Keys) -> bool {
        keys.ear.get().is_some() && !book().is_cut
    }

    fn news(keys: &Keys) -> Option<store::News<K>> {
        let key = book().ears[*keys.ear.get()?].news.pop_front()?;
        let key = key.and_then(|key| key.parse().ok());
        Some(key.map_or(store::News::Lost, store::News::Gone))
    }

    #[dope_fiber::fiber]
    async fn read(keys: &Keys, key: &K) -> store::Read<(String, u32)> {
        keys.ear.get_or_init(|| {
            let ears = &mut book().ears;
            ears.push(Ear {
                name: keys.name.clone(),
                news: collections::VecDeque::new(),
            });
            ears.len() - 1
        });
        if !<Self as store::Behind<K>>::is_heard(keys) {
            return store::Read::Away;
        }
        trip().await;
        let found = {
            let (book, now) = (&mut *book(), std::time::Instant::now());
            book.reads += 1;
            book.marks += 1;
            let mark = book.marks;
            book.cells.retain(|_key, (_, end)| *end > now);
            let whole = keys.whole(key);
            let cell = book.cells.entry(whole.clone());
            match cell.or_insert((Cell::Mark(mark), now + STUCK)) {
                (Cell::Mark(mark), _) => store::Read::Vacant((whole, *mark)),
                (Cell::Text(text), end) => {
                    let left = (*end - now).as_millis() as u64;
                    store::Read::Found(text.clone(), timer::Span::ms(left))
                }
            }
        };
        trip().await;
        found
    }

    #[dope_fiber::fiber]
    async fn fill(_: &Keys, mark: (String, u32), bytes: &[u8], life: timer::Span) {
        trip().await;
        let book = &mut *book();
        book.fills += 1;
        if let Some(cell) = book.cells.get_mut(&mark.0)
            && matches!(cell.0, Cell::Mark(seen) if seen == mark.1)
        {
            let end = std::time::Instant::now() + std::time::Duration::from_millis(life.get());
            *cell = (Cell::Text(bytes.to_vec()), end);
        }
    }
}

impl<K: fmt::Display + std::str::FromStr> store::Store<K> for Stand {
    type Error = io::Error;

    fn keys(self, name: &str) -> Keys {
        Keys {
            name: name.to_owned(),
            ear: cell::OnceCell::new(),
        }
    }

    #[dope_fiber::fiber]
    async fn remove(keys: &Keys, key: &K) -> Result<(), io::Error> {
        trip().await;
        let (book, key) = (&mut *book(), key.to_string());
        if key == "13" {
            return Err(io::Error::other("no store"));
        }
        book.cells.remove(&keys.whole(&key));
        book.tell(&keys.name, &key);
        Ok(())
    }
}

#[derive(sark::Server)]
#[server(inputs = net::SocketAddr, policy = run::Public, h1 = *inputs, workers = 2)]
struct Site {
    #[state(value = sark_fiber::Cache::on(Stand, "cell", 1 << 20, LIFE))]
    cells: sark_fiber::Cache<usize, u32, Stand>,
    #[state(value = sark_fiber::Cache::new(1 << 16, LIFE))]
    near: sark_fiber::Cache<usize, u32>,
    #[state(value = sark_fiber::Cache::new(1 << 16, LIFE))]
    pages: sark_fiber::Cache<usize, String>,
}

#[derive(sark::Headers)]
struct Seen {
    x_cache: &'static str,
}

#[derive(sark::Headers)]
struct Where {
    x_worker: String,
}

impl From<&sark_fiber::Entry> for Seen {
    fn from(entry: &sark_fiber::Entry) -> Self {
        Self {
            x_cache: if entry.is_fresh() { "MISS" } else { "HIT" },
        }
    }
}

#[sark::routes]
impl Site {
    #[get("/worker")]
    fn worker(&self) -> (Where, &str) {
        use std::thread::current;
        let x_worker = format!("{:?}", current().id());
        (Where { x_worker }, "")
    }

    #[get("/cells/:at")]
    async fn cell(&self, at: usize) -> sark::Result<(Seen, sark_fiber::Entry)> {
        let cell = self.cells.try_get_with(at, self.load(at)).await?;
        Ok((Seen::from(&cell), cell))
    }

    #[post("/cells/:at")]
    async fn store(&self, at: usize, #[body] value: u32) -> sark::Result<sark::Text<u32>> {
        let old = self.cells.invalidate(&at, self.write(at, value)).await?;
        Ok(sark::Text(old))
    }

    #[get("/near/:at")]
    async fn near(&self, at: usize) -> sark::Result<(Seen, sark_fiber::Entry)> {
        let cell = self.near.try_get_with(at, self.load(at)).await?;
        Ok((Seen::from(&cell), cell))
    }

    #[get("/pages/:at")]
    async fn page(&self, at: usize) -> sark::Result<sark_fiber::Entry> {
        self.pages.try_get_with(at, self.print(at)).await
    }

    #[get("/loads/:at")]
    fn loads(&self, at: usize) -> sark::Text<u32> {
        sark::Text(book().loads[at])
    }

    #[get("/reads")]
    fn reads(&self) -> sark::Text<u32> {
        sark::Text(book().reads)
    }

    #[get("/fills")]
    fn fills(&self) -> sark::Text<u32> {
        sark::Text(book().fills)
    }

    #[post("/cut")]
    fn cut(&self, #[body] cut: u32) {
        book().cut(cut == 1);
    }

    #[post("/noise")]
    fn noise(&self) {
        book().tell("cell", "no number");
    }

    async fn print(&self, at: usize) -> sark::Result<String> {
        Ok("page ".repeat(at))
    }

    async fn write(&self, at: usize, value: u32) -> sark::Result<u32> {
        use std::mem::replace;
        trip().await;
        if value == 7 {
            return Err(sark::error!(409, "no seven"));
        }
        let book = &mut *book();
        let value = if at < WILD {
            value
        } else {
            value.max(book.stored[at])
        };
        Ok(replace(&mut book.stored[at], value))
    }

    async fn load(&self, at: usize) -> sark::Result<u32> {
        let (value, count) = {
            let book = &mut *book();
            book.loads[at] += 1;
            (book.stored[at], book.loads[at])
        };
        let span = match (at, count) {
            (4, 1) => STUCK,
            (WILD.., _) => TRIP * book().roll(),
            _ => SLOW,
        };
        sark_fiber::time::sleep(span).await;
        if value == 0 {
            return Err(sark::error!(404, "no such cell"));
        }
        Ok(value)
    }
}

struct Peer(net::TcpStream);

type Told = (String, String);

impl Peer {
    fn ask(&mut self, path: &str) -> io::Result<http::Answer> {
        http::Answer::ask(&mut self.0, &format!("GET {path}"), "")
    }

    fn text(&mut self, path: &str) -> io::Result<String> {
        Ok(String::from_utf8(self.ask(path)?.body).expect("text"))
    }

    fn worker(&mut self) -> io::Result<String> {
        let answer = self.ask("/worker")?;
        Ok(answer.head.field("x-worker").expect("worker").to_owned())
    }

    fn seen(&mut self, path: &str) -> io::Result<Told> {
        let answer = self.ask(path)?;
        assert_eq!(answer.status, 200, "{:?}", answer.head);
        let seen = answer.head.field("x-cache").expect("x-cache").to_owned();
        Ok((seen, String::from_utf8(answer.body).expect("text")))
    }

    fn get(&mut self, at: usize) -> io::Result<Told> {
        self.seen(&format!("/cells/{at}"))
    }

    fn post(&mut self, path: &str, body: &str) -> io::Result<http::Answer> {
        http::Answer::send(&mut self.0, &format!("POST {path}"), "", body.as_bytes())
    }

    fn put(&mut self, at: usize, value: u32) -> io::Result<()> {
        let answer = self.post(&format!("/cells/{at}"), &value.to_string())?;
        assert_eq!(answer.status, 200, "{:?}", answer.head);
        Ok(())
    }

    fn loads(&mut self, at: usize) -> io::Result<String> {
        self.text(&format!("/loads/{at}"))
    }

    fn until(&mut self, at: usize) -> io::Result<()> {
        while self.loads(at)? == "0" {
            thread::sleep(TRIP);
        }
        Ok(())
    }
}

/// what a peer of its own has seen
struct Later<T>(thread::JoinHandle<io::Result<T>>);

impl<T: Send + 'static> Later<T> {
    fn new(act: impl FnOnce() -> io::Result<T> + Send + 'static) -> Self {
        use std::thread::spawn;
        Self(spawn(act))
    }

    fn get(self) -> io::Result<T> {
        self.0.join().expect("a peer")
    }
}

fn dial(site: &common::Door, worker: &str, is_same: bool) -> io::Result<(Peer, String)> {
    loop {
        let mut peer = Peer(site.dial()?);
        let name = peer.worker()?;
        if (name == worker) == is_same {
            return Ok((peer, name));
        }
    }
}

fn pair(site: &common::Door) -> io::Result<[Peer; 2]> {
    let (one, name) = dial(site, "", false)?;
    Ok([one, dial(site, &name, false)?.0])
}

fn say(seen: &str, value: &str) -> Told {
    (seen.to_owned(), value.to_owned())
}

fn both(site: &common::Door) -> io::Result<()> {
    let [mut one, mut two] = pair(site)?;
    assert_eq!(one.get(1)?, say("MISS", "1"));
    let reads = one.text("/reads")?;
    assert_eq!(one.get(1)?, say("HIT", "1"));
    assert_eq!(one.text("/reads")?, reads, "a worker asks itself first");
    assert_eq!(two.get(1)?, say("HIT", "1"));
    assert_ne!(two.text("/reads")?, reads, "the other one asks the store");
    assert_eq!(one.loads(1)?, "1");
    one.put(1, 2)?;
    assert_eq!(two.get(1)?, say("MISS", "2"));
    assert_eq!(one.get(1)?, say("HIT", "2"));
    assert_eq!(one.loads(1)?, "2");
    thread::sleep(LIFE);
    assert_eq!(two.get(1)?, say("MISS", "2"));
    Ok(())
}

fn ends(site: &common::Door) -> io::Result<()> {
    let [mut one, mut two] = pair(site)?;
    assert_eq!(one.get(11)?, say("MISS", "1"));
    let filled = std::time::Instant::now();
    thread::sleep(LIFE / 2);
    assert_eq!(two.get(11)?, say("HIT", "1"));
    thread::sleep(LIFE.saturating_sub(filled.elapsed()));
    let seen = [two.get(11)?.0, one.get(11)?.0];
    assert_eq!(
        seen,
        ["MISS", "HIT"],
        "a copy ends with what it was taken from"
    );
    Ok(())
}

fn own(site: &common::Door) -> io::Result<()> {
    let mut peers = pair(site)?;
    let reads = peers[0].text("/reads")?;
    for seen in ["MISS", "HIT"] {
        for peer in &mut peers {
            assert_eq!(peer.seen("/near/6")?, say(seen, "1"));
        }
    }
    let [one, _] = &mut peers;
    assert_eq!(one.text("/reads")?, reads);
    for _ in 0..2 {
        let page = one.ask("/pages/2")?;
        page.check(200, b"page page ");
        let media = page.head.field("content-type");
        assert_eq!(media, Some("text/plain; charset=utf-8"));
    }
    Ok(())
}

/// each worker loads it once for as long as it lives
fn many(site: &common::Door) -> io::Result<()> {
    let begun = std::time::Instant::now();
    let mut later = Vec::new();
    for _ in 0..40 {
        let mut peer = Peer(site.dial()?);
        later.push(Later::new(move || peer.get(2)));
    }
    let mut fresh = 0;
    for peer in later {
        let (seen, value) = peer.get()?;
        assert_eq!(value, "1");
        fresh += u32::from(seen == "MISS");
    }
    let lives = 1 + begun.elapsed().as_millis() / LIFE.as_millis();
    let loads = Peer(site.dial()?).loads(2)?;
    assert_eq!(loads, fresh.to_string());
    assert!(u128::from(fresh) <= 2 * lives, "{fresh} in {lives}");
    Ok(())
}

fn late(site: &common::Door) -> io::Result<()> {
    let (mut one, name) = dial(site, "", false)?;
    let mut near = dial(site, &name, true)?.0;
    let mut far = dial(site, &name, false)?.0;
    let fills: u32 = near.text("/fills")?.parse().expect("fills");
    let slow = Later::new(move || Ok((one.get(3)?, one)));
    near.until(3)?;
    far.put(3, 2)?;
    assert_eq!(near.get(3)?, say("MISS", "2"));
    let (old, mut one) = slow.get()?;
    assert_eq!(
        old,
        say("MISS", "1"),
        "who asked before gets what he asked for"
    );
    assert_eq!(one.get(3)?, say("HIT", "2"));
    assert_eq!(far.get(3)?, say("HIT", "2"));
    assert_eq!(near.text("/fills")?, (fills + 1).to_string());
    Ok(())
}

fn gone(site: &common::Door) -> io::Result<()> {
    use std::io::Write as _;
    let (mut first, name) = dial(site, "", false)?;
    let mut peers = Vec::new();
    for _ in 0..10 {
        peers.push(dial(site, &name, true)?.0);
    }
    first.0.write_all(
        b"GET /reads HTTP/1.1\r\nHost: a\r\n\r\nGET /cells/4 HTTP/1.1\r\nHost: a\r\n\r\n",
    )?;
    Peer(site.dial()?).until(4)?;
    let asks = peers
        .into_iter()
        .map(|mut peer| Later::new(move || peer.get(4)));
    let asks = asks.collect::<Vec<_>>();
    thread::sleep(SLOW / 3);
    drop(first);
    let mut fresh = 0;
    for ask in asks {
        let (seen, value) = ask.get()?;
        assert_eq!(value, "1");
        fresh += u32::from(seen == "MISS");
    }
    assert_eq!(fresh, 1);
    assert_eq!(Peer(site.dial()?).loads(4)?, "2");
    Ok(())
}

fn failed(site: &common::Door) -> io::Result<()> {
    let [mut one, mut two] = pair(site)?;
    one.put(5, 0)?;
    for count in ["1", "2"] {
        one.ask("/cells/5")?.check(404, b"no such cell");
        assert_eq!(one.loads(5)?, count);
    }
    one.put(5, 9)?;
    assert_eq!(two.get(5)?, say("MISS", "9"));
    one.post("/cells/5", "7")?.check(409, b"no seven");
    assert_eq!(
        two.get(5)?,
        say("MISS", "9"),
        "who may have written removes"
    );
    assert_eq!(one.get(13)?, say("MISS", "1"));
    let answer = one.post("/cells/13", "2")?;
    assert_eq!(answer.status, 500, "the store did not hear of it");
    assert_eq!(one.get(13)?.1, "1", "it still holds the old one");
    Ok(())
}

fn deaf(site: &common::Door) -> io::Result<()> {
    let (mut two, name) = dial(site, "", false)?;
    let mut near = dial(site, &name, true)?.0;
    let mut one = dial(site, &name, false)?.0;
    for peer in [&mut one, &mut two] {
        peer.get(8)?;
        assert_eq!(peer.get(8)?, say("HIT", "1"));
    }
    one.post("/cut", "1")?;
    let reads = one.text("/reads")?;
    for count in 2..=4 {
        assert_eq!(two.get(8)?, say("MISS", "1"));
        assert_eq!(two.loads(8)?, count.to_string());
    }
    assert_eq!(
        one.text("/reads")?,
        reads,
        "nobody waits for a store that is away"
    );
    let slow = Later::new(move || Ok((two.get(9)?, two)));
    one.until(9)?;
    one.post("/cut", "0")?;
    near.get(8)?;
    let (seen, mut two) = slow.get()?;
    assert_eq!(seen, say("MISS", "1"));
    assert_eq!(two.get(9)?, say("MISS", "1"), "begun before it stood");
    assert_eq!(two.get(9)?, say("HIT", "1"));
    Ok(())
}

fn noise(site: &common::Door) -> io::Result<()> {
    let mut one = Peer(site.dial()?);
    one.get(10)?;
    let reads = one.text("/reads")?;
    one.post("/noise", "")?;
    assert_eq!(one.get(10)?, say("HIT", "1"));
    assert_ne!(one.text("/reads")?, reads, "read again from the store");
    Ok(())
}

/// what all peers of the storm have written, and been told of
struct Storm {
    last: atomic::AtomicU32,
    told: [atomic::AtomicU32; 2],
}

impl Storm {
    fn act(&self, round: u64, name: usize, peer: &mut Peer) -> io::Result<u32> {
        use dope_test::Dice;
        let until = std::time::Instant::now() + SLOW / 3;
        let mut dice = Dice(1 + 8 * round + name as u64);
        let mut count = 0;
        while std::time::Instant::now() < until {
            let at = dice.roll(2);
            if name == 7 && round % 2 == 1 {
                peer.post("/cut", &dice.roll(2).to_string())?;
                thread::sleep(TRIP * dice.roll(8) as u32);
            } else if dice.roll(8) == 0 {
                let value = 1 + self.last.fetch_add(1, atomic::Ordering::SeqCst);
                peer.put(WILD + at, value)?;
                self.told[at].fetch_max(value, atomic::Ordering::SeqCst);
            } else {
                let floor = self.told[at].load(atomic::Ordering::SeqCst);
                let value: u32 = peer.get(WILD + at)?.1.parse().expect("number");
                assert!(value >= floor, "round {round}: {value} after {floor}");
            }
            count += 1;
        }
        Ok(count)
    }

    fn rest(&self, round: u64, peers: &mut [Peer]) -> io::Result<()> {
        for (at, floor) in self.told.iter().enumerate() {
            let floor = floor.swap(0, atomic::Ordering::SeqCst);
            for peer in &mut *peers {
                let value: u32 = peer.get(WILD + at)?.1.parse().expect("number");
                assert!(
                    value >= floor,
                    "round {round}: {value} at rest, {floor} was written"
                );
            }
        }
        Ok(())
    }
}

fn storm(site: &common::Door) -> io::Result<()> {
    let mut peers = Vec::from(pair(site)?);
    for _ in 0..6 {
        peers.push(Peer(site.dial()?));
    }
    let storm = &Storm {
        last: 100.into(),
        told: [0, 0].map(Into::into),
    };
    let mut count = 0;
    for round in 0..40 {
        count += thread::scope(|scope| {
            let all = peers.iter_mut().enumerate();
            let all = all.map(|(name, peer)| scope.spawn(move || storm.act(round, name, peer)));
            let all: Vec<_> = all.collect();
            all.into_iter()
                .map(|one| one.join().expect("a peer"))
                .sum::<io::Result<u32>>()
        })?;
        peers[0].post("/cut", "0")?;
        storm.rest(round, &mut peers)?;
    }
    assert!(count > 1_000, "{count}");
    Ok(())
}

/// one after the other: they count what the one store is asked
#[test]
fn kept() -> io::Result<()> {
    let site = &common::Door::open(Site::run);
    both(site)?;
    ends(site)?;
    own(site)?;
    many(site)?;
    late(site)?;
    gone(site)?;
    failed(site)?;
    deaf(site)?;
    noise(site)?;
    storm(site)
}
