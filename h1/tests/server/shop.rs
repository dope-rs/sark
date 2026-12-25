use crate::rules;
use dope_manifold::{io, worker};
use sark::{Response as _, head, json, reply, request};
use std::{ops, rc};

static KIND: reply::Media = reply::Media::new("text/html");
const PIECES: &[usize] = &[2, 0, 3];
/// one letter to five for their sizes, and back
pub(super) const SIZES: &[usize] = &[
    1, 15, 16, 255, 2, 256, 4095, 3, 4096, 65_535, 17, 65_536, 1, 70_000,
];

pub(super) struct Shop;

/// how far the page has come that reads or writes in pieces
#[derive(Default)]
pub(super) enum Hold {
    #[default]
    None,
    Reads(String, Vec<u8>, usize),
    Counts(Option<rc::Rc<sark::Link>>),
    Opens(rc::Rc<sark::Link>, Letters),
    Writes(Letters),
}

/// what a page writes: pieces of so many letters, or so many letters as they fit
#[derive(Clone, Copy)]
pub(super) enum Letters {
    Pieces(&'static [usize]),
    All(usize),
}

/// a page of these tests, what they share stands in `Page`
trait Show: Copy {
    const SHAPE: sark::Shape;
    const ECHOES: bool = false;
    const HOLDS: bool = false;

    type Held;
    type Asks<'a>: head::Fields<'a, Held = Self::Held>;

    fn hold(self, _: Self::Held) -> Option<Held> {
        None
    }

    /// its answer, or nothing if `flow` gives it
    fn show<'a, C: reply::Carrier>(
        self,
        hold: &mut Hold,
        request: &request::Request<'a>,
        asks: <Self::Asks<'a> as head::Fields<'a>>::Slots,
        out: reply::Out<'_, C>,
    ) -> Option<reply::Sent>;
}

#[derive(Clone, Copy)]
struct Page<S>(S);

/// what has come, with a body of so many bytes at the most
#[derive(Clone, Copy)]
struct Echo<const MOST: usize>;

/// the body, out of the window it stands in or as a copy, half of it for `?part`
#[derive(Clone, Copy)]
struct Back<const ECHOES: bool>;

/// its body alone, for whose sake no head is kept; `ECHOES`: as a page that may send it back
#[derive(Clone, Copy)]
struct Alone<const MOST: usize, const ECHOES: bool>;

/// which of them waits for its body
pub(super) enum Held {
    Alone(head::Own<()>),
    Few(head::Own<()>),
    Sent(head::Own<()>),
}

/// a query, headers and a cookie by their names
#[derive(Clone, Copy)]
struct Named;

/// every line that the protocol knows, and its conditions if it asks for them
#[derive(Clone, Copy)]
struct Known<const ASKS: bool>;

/// reads its body itself, at least so many bytes at once
#[derive(Clone, Copy)]
struct Flow<const LEAST: usize>;

/// opens its answer, and says of each part of its body how long it was
#[derive(Clone, Copy)]
struct Parts<const MOST: usize>;

/// writes its answer in pieces, and says how long it is if it knows
#[derive(Clone, Copy)]
struct Pour(Letters);

#[derive(Clone, Copy)]
struct Json;

/// one answer of each form
#[derive(Clone, Copy)]
enum Say<const PACKS: bool> {
    Text(&'static str),
    Whole(&'static reply::Whole),
    Fill(usize),
    Load(usize),
    Json(Blind),
    Torn(Torn),
    File,
    Empty(sark::Status),
}

struct Extra;

/// a text of so many letters as JSON, which says that they are no fewer than `least`
#[derive(Clone, Copy)]
struct Blind {
    size: usize,
    least: usize,
}

impl sark::Encode for Blind {
    fn encode(&self, out: &mut json::Writer<'_>) {
        out.string(&"x".repeat(self.size - 2));
    }

    fn least(&self) -> usize {
        self.least
    }
}

/// a text that breaks off behind so many letters, and what is said then
#[derive(Clone, Copy)]
struct Torn(usize, sark::Status);

impl sark::Encode for Torn {
    fn encode(&self, out: &mut json::Writer<'_>) {
        use sark::Error;
        out.string(&"x".repeat(self.0));
        out.fail(Error::literal(self.1, "torn"));
    }

    fn least(&self) -> usize {
        self.0
    }
}

pub(super) struct Told;

impl worker::Host for Hold {
    type Log = ();
}

#[derive(sark::Headers)]
pub(super) struct Names<'a> {
    #[header("x-name")]
    name: Option<&'a [u8]>,
    #[header("x-num")]
    num: Option<u32>,
    #[header("a-name-of-sixtee")]
    sixteen: Option<&'a [u8]>,
    #[header("a-name-of-seventeen-or-so")]
    more: Option<&'a [u8]>,
    #[header("a-name-that-is-longer-than-two-blocks-of-sixteen")]
    long: Option<&'a [u8]>,
}

#[derive(sark::Cookie)]
#[cookie("sid")]
pub(super) struct Sid<'a>(Option<&'a [u8]>);

#[derive(sark::Query)]
pub(super) struct Sum {
    #[query(default = 0)]
    n: i64,
    m: Option<u8>,
}

pub(super) type Asks<'a> = (Sum, (Names<'a>, (Sid<'a>, ())));

pub(super) fn told<'a>(
    request: &request::Request<'a>,
    (sum, (names, (sid, ()))): <Asks<'a> as head::Fields<'a>>::Slots,
) -> Result<String, sark::Refusal> {
    use sark::request::Argument;
    let Sum { n, m } = Sum::take(request, sum)?;
    let names = Names::take(request, names)?;
    let Sid(sid) = Sid::take(request, sid)?;
    let text = |value: Option<&[u8]>| value.map(|value| value.escape_ascii().to_string());
    let [name, sixteen, more, long, sid] =
        [names.name, names.sixteen, names.more, names.long, sid].map(text);
    Ok(format!(
        "{n} {m:?} {name:?} {:?} {sixteen:?} {more:?} {long:?} {sid:?}",
        names.num
    ))
}

fn show(request: &request::Request<'_>, names: &str, body: &[u8]) -> String {
    let head = request.head;
    format!(
        "{:?} {} {} {} [{names}] {}",
        head.verb,
        head.target.path.escape_ascii(),
        head.target.query.escape_ascii(),
        head.host.map_or(&b""[..], |host| host.get()).escape_ascii(),
        body.escape_ascii()
    )
}

const fn shape(most: usize) -> sark::Shape {
    sark::Shape {
        body: if most == 0 {
            None
        } else {
            Some(request::Media::Any)
        },
        most,
        ..sark::Shape::BLANK
    }
}

impl<'a> head::Fields<'a> for Told {
    const NAMES: head::List = head::List::of(&rules::KNOWN);

    type Slots = [String; rules::KNOWN.len()];
    type Held = head::Reads;

    fn file(slots: &mut Self::Slots, at: usize, text: request::Text<'a>) {
        let value = text.raw().escape_ascii();
        slots[at].push_str(&format!("{}={value} ", rules::KNOWN[at]));
    }
}

impl reply::Headers for Extra {
    fn write(&self, lines: &mut reply::Lines<'_, '_>) {
        let name = const {
            use sark::{head::Name, reply::Field};
            &Field::new(Name::answer("x-count"))
        };
        lines.field(name, &42u32);
    }
}

impl<'d, S: Show> sark::Page<'d, Shop> for Page<S> {
    const SHAPE: sark::Shape = S::SHAPE;
    const ROUTE: &'static str = "a page";
    const WAITS: bool = false;
    const HOLDS: bool = S::HOLDS;
    const ECHOES: bool = S::ECHOES;

    type Held = S::Held;
    type Asks<'a> = S::Asks<'a>;

    fn hold(self, held: S::Held) -> Option<Held> {
        self.0.hold(held)
    }

    fn call<'w, 'a, 'o, C: reply::Carrier>(
        self,
        hold: &mut Hold,
        _: impl Into<Option<sark::Seat<'w, 'd, ()>>>,
        request: &request::Request<'a>,
        asks: <S::Asks<'a> as head::Fields<'a>>::Slots,
        out: reply::Out<'o, C>,
    ) -> ops::ControlFlow<sark::Wait, reply::Sent>
    where
        'd: 'w,
    {
        match self.0.show(hold, request, asks, out) {
            Some(sent) => ops::ControlFlow::Continue(sent),
            None => ops::ControlFlow::Break(sark::Wait::NONE),
        }
    }
}

impl<const MOST: usize> Show for Echo<MOST> {
    const SHAPE: sark::Shape = shape(MOST);

    type Held = head::Own<()>;
    type Asks<'a> = ();

    fn show<'a, C: reply::Carrier>(
        self,
        _: &mut Hold,
        request: &request::Request<'a>,
        (): (),
        out: reply::Out<'_, C>,
    ) -> Option<reply::Sent> {
        Some(show(request, "", request.body.get()).send(out))
    }
}

impl<const ECHOES: bool> Show for Back<ECHOES> {
    const SHAPE: sark::Shape = shape(32 << 20);
    const ECHOES: bool = ECHOES;

    type Held = head::Own<()>;
    type Asks<'a> = ();

    fn show<'a, C: reply::Carrier>(
        self,
        _: &mut Hold,
        request: &request::Request<'a>,
        (): (),
        out: reply::Out<'_, C>,
    ) -> Option<reply::Sent> {
        let body = if request.head.target.query == b"part" {
            use sark::request::Body;
            let bytes = request.body.get();
            Body::new(&bytes[..bytes.len() / 2])
        } else {
            request.body
        };
        Some(body.send(out))
    }
}

impl<const MOST: usize, const ECHOES: bool> Show for Alone<MOST, ECHOES> {
    const SHAPE: sark::Shape = shape(MOST);
    const ECHOES: bool = ECHOES;
    const HOLDS: bool = true;

    type Held = head::Own<()>;
    type Asks<'a> = ();

    fn hold(self, held: head::Own<()>) -> Option<Held> {
        Some(match (MOST, ECHOES) {
            (_, true) => Held::Sent(held),
            (8, false) => Held::Few(held),
            _ => Held::Alone(held),
        })
    }

    fn show<'a, C: reply::Carrier>(
        self,
        _: &mut Hold,
        request: &request::Request<'a>,
        (): (),
        out: reply::Out<'_, C>,
    ) -> Option<reply::Sent> {
        Some(request.body.get().escape_ascii().to_string().send(out))
    }
}

impl Show for Named {
    const SHAPE: sark::Shape = shape(1 << 16);

    type Held = <Asks<'static> as head::Fields<'static>>::Held;
    type Asks<'a> = Asks<'a>;

    fn show<'a, C: reply::Carrier>(
        self,
        _: &mut Hold,
        request: &request::Request<'a>,
        asks: <Asks<'a> as head::Fields<'a>>::Slots,
        out: reply::Out<'_, C>,
    ) -> Option<reply::Sent> {
        Some(match told(request, asks) {
            Ok(names) => show(request, &names, request.body.get()).send(out),
            Err(refusal) => refusal.send(out),
        })
    }
}

impl<const ASKS: bool> Show for Known<ASKS> {
    const SHAPE: sark::Shape = sark::Shape {
        terms: ASKS,
        ..shape(1 << 16)
    };

    type Held = head::Reads;
    type Asks<'a> = Told;

    fn show<'a, C: reply::Carrier>(
        self,
        _: &mut Hold,
        request: &request::Request<'a>,
        names: <Told as head::Fields<'a>>::Slots,
        out: reply::Out<'_, C>,
    ) -> Option<reply::Sent> {
        Some(show(request, &names.concat(), request.body.get()).send(out))
    }
}

impl<const LEAST: usize> Show for Flow<LEAST> {
    const SHAPE: sark::Shape = sark::Shape {
        reads: true,
        ..shape(1 << 16)
    };

    type Held = head::Own<()>;
    type Asks<'a> = ();

    fn show<'a, C: reply::Carrier>(
        self,
        hold: &mut Hold,
        request: &request::Request<'a>,
        (): (),
        _: reply::Out<'_, C>,
    ) -> Option<reply::Sent> {
        *hold = Hold::Reads(show(request, "", b""), Vec::new(), LEAST);
        None
    }
}

impl<const MOST: usize> Show for Parts<MOST> {
    const SHAPE: sark::Shape = sark::Shape {
        reads: true,
        writes: true,
        ..shape(MOST)
    };

    type Held = head::Own<()>;
    type Asks<'a> = ();

    fn show<'a, C: reply::Carrier>(
        self,
        hold: &mut Hold,
        request: &request::Request<'a>,
        (): (),
        _: reply::Out<'_, C>,
    ) -> Option<reply::Sent> {
        *hold = Hold::Counts(request.link.cloned());
        None
    }
}

impl Show for Pour {
    const SHAPE: sark::Shape = sark::Shape {
        writes: true,
        ..shape(0)
    };

    type Held = head::Own<()>;
    type Asks<'a> = ();

    fn show<'a, C: reply::Carrier>(
        self,
        hold: &mut Hold,
        request: &request::Request<'a>,
        (): (),
        _: reply::Out<'_, C>,
    ) -> Option<reply::Sent> {
        let link = request.link.expect("a page that writes has a link");
        *hold = Hold::Opens(link.clone(), self.0);
        None
    }
}

impl Show for Json {
    const SHAPE: sark::Shape = sark::Shape {
        body: Some(request::Media::Json),
        ..shape(64)
    };

    type Held = head::Own<()>;
    type Asks<'a> = ();

    fn show<'a, C: reply::Carrier>(
        self,
        _: &mut Hold,
        _: &request::Request<'a>,
        (): (),
        out: reply::Out<'_, C>,
    ) -> Option<reply::Sent> {
        Some("json".send(out))
    }
}

impl<const PACKS: bool> Show for Say<PACKS> {
    const SHAPE: sark::Shape = sark::Shape {
        packs: PACKS,
        ..shape(0)
    };

    type Held = head::Own<()>;
    type Asks<'a> = ();

    fn show<'a, C: reply::Carrier>(
        self,
        _: &mut Hold,
        _: &request::Request<'a>,
        (): (),
        out: reply::Out<'_, C>,
    ) -> Option<reply::Sent> {
        Some(match self {
            Self::Text(text) => text.send(out),
            Self::Whole(text) => out.whole(text),
            Self::Fill(size) => "x".repeat(size).send(out),
            Self::Load(size) => out.load(&KIND, vec![b'y'; size].into()),
            Self::Json(text) => out.json(&text),
            Self::Torn(text) => out.json(&text),
            Self::File => {
                use sark::{files::Asset, reply::Store};
                let text = Store::new(4).shelve(b"a {}".to_vec());
                rc::Rc::new(Asset::new("a.css", 0, text.into(), [None, None])).send(out)
            }
            Self::Empty(status) => out.status(status).with(Extra).blank(),
        })
    }
}

impl<'d> sark::App<'d> for Shop {
    type Host = Hold;
    type Work = ();
    type Held = Held;
    type Around = ();

    const ALT: bool = true;

    fn route<V: sark::Visit<'d, Self>>(
        verb: sark::Verb,
        path: head::Found<'_>,
        visit: V,
    ) -> V::Out {
        use sark::Allow;
        const READ: Allow = Allow::only(sark::Verb::Get).with(sark::Verb::Head);
        let say = match path.text() {
            b"/bare" => return visit.page(Page(Echo::<0>)),
            b"/echo" => return visit.page(Page(Echo::<{ 1 << 16 }>)),
            b"/small" => return visit.page(Page(Echo::<8>)),
            b"/alone" => return visit.page(Page(Alone::<{ 1 << 16 }, false>)),
            b"/few" => return visit.page(Page(Alone::<8, false>)),
            b"/sent" => return visit.page(Page(Alone::<{ 1 << 16 }, true>)),
            b"/back" => return visit.page(Page(Back::<true>)),
            b"/copy" => return visit.page(Page(Back::<false>)),
            b"/names" => return visit.page(Page(Named)),
            b"/flow" => return visit.page(Page(Flow::<1>)),
            b"/hold" => return visit.page(Page(Flow::<50>)),
            b"/known" => return visit.page(Page(Known::<false>)),
            b"/every" => return visit.page(Page(Known::<true>)),
            b"/json" => return visit.page(Page(Json)),
            b"/parts" => return visit.page(Page(Parts::<{ 1 << 16 }>)),
            b"/eight" => return visit.page(Page(Parts::<8>)),
            b"/pour" => return visit.page(Page(Pour(Letters::Pieces(PIECES)))),
            b"/sizes" => return visit.page(Page(Pour(Letters::Pieces(SIZES)))),
            b"/long" => return visit.page(Page(Pour(Letters::All(200_000)))),
            b"/vary" => return visit.page(Page(Say::<true>::Text("ab"))),
            b"/ok" if verb == sark::Verb::Post => return visit.miss(sark::Refusal::Method(READ)),
            b"/ok" => Say::Text("ok"),
            b"/whole" => Say::Whole(const { &reply::Whole::new("ok") }),
            b"/file" => Say::File,
            b"/none" => return visit.miss(sark::Refusal::Missing),
            b"/blank" => Say::Empty(sark::Status::NO_CONTENT),
            b"/fresh" => Say::Empty(sark::Status::NOT_MODIFIED),
            b"/gone" => Say::Empty(sark::Status::NOT_FOUND),
            path => match size(path) {
                Some((b"/fill/", size)) => Say::Fill(size),
                Some((b"/load/", size)) => Say::Load(size),
                Some((b"/zero/", size)) => Say::Json(Blind { size, least: 0 }),
                Some((b"/torn/", size)) => Say::Torn(Torn(size, sark::Status::FORBIDDEN)),
                Some((b"/well/", size)) => Say::Torn(Torn(size, sark::Status::OK)),
                Some((b"/true/", size)) => Say::Json(Blind { size, least: size }),
                Some((b"/high/", size)) => Say::Json(Blind {
                    size,
                    least: 10 * size,
                }),
                _ => return visit.miss(sark::Refusal::Missing),
            },
        };
        visit.page(Page::<Say<false>>(say))
    }

    fn whole<V: sark::Again<'d, Self>>(held: Held, visit: V) -> V::Out {
        match held {
            Held::Alone(held) => visit.page(Page(Alone::<{ 1 << 16 }, false>), held),
            Held::Few(held) => visit.page(Page(Alone::<8, false>), held),
            Held::Sent(held) => visit.page(Page(Alone::<{ 1 << 16 }, true>), held),
        }
    }

    fn flow<'w, O: io::Out<'w, reply::Owed>, P: reply::Plan>(
        hold: &mut Hold,
        (): &mut (),
        wire: &mut io::Io<'w, 'd, O>,
        pen: reply::Pen<'_, P>,
    ) -> ops::ControlFlow<sark::Pause, reply::Sent> {
        use dope_manifold::io::Step;
        let pause = |step: Step| ops::ControlFlow::Break(step.into());
        match hold {
            Hold::Reads(head, body, least) => {
                let size = wire.input.bytes().len();
                if size >= *least || wire.seen.ended {
                    body.extend_from_slice(wire.input.bytes());
                    wire.input.take(size);
                }
                if !wire.seen.ended {
                    return pause(Step::Read);
                }
                let text = format!("{head}{}", body.escape_ascii());
                ops::ControlFlow::Continue(text.send(reply::Out::new(pen, wire.out.space())))
            }
            Hold::Counts(Some(link)) => {
                link.open(&KIND, &Extra);
                *hold = Hold::Counts(None);
                pause(Step::Room)
            }
            Hold::Counts(None) => {
                let size = wire.input.bytes().len();
                if size != 0 {
                    let said = format!("{size};");
                    assert!(wire.out.space().put(said.as_bytes()).is_ok());
                    wire.input.take(size);
                }
                if wire.seen.ended {
                    return ops::ControlFlow::Continue(reply::Sent::Near(0));
                }
                pause(Step::Read)
            }
            Hold::Opens(link, letters) => {
                link.open(&KIND, &Extra);
                *hold = Hold::Writes(*letters);
                pause(Step::Room)
            }
            Hold::Writes(Letters::Pieces([size, rest @ ..])) => {
                assert!(wire.out.space().put("x".repeat(*size).as_bytes()).is_ok());
                *hold = Hold::Writes(Letters::Pieces(rest));
                pause(Step::Room)
            }
            Hold::Writes(Letters::All(left @ 1..)) => {
                *left -= wire.out.space().pour("x".repeat(*left).as_bytes());
                pause(Step::Room)
            }
            Hold::None | Hold::Writes(_) => ops::ControlFlow::Continue(reply::Sent::Near(0)),
        }
    }
}

/// a path of six letters, and the number behind them
fn size(path: &[u8]) -> Option<(&[u8; 6], usize)> {
    use std::str::from_utf8;
    let (path, size) = path.split_first_chunk()?;
    Some((path, from_utf8(size).ok()?.parse().ok()?))
}
