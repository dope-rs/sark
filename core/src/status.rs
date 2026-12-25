use crate::reply;
use o3::proof::{outcome, range};
use std::{fmt, num};

/// what ends a request
///
/// ```compile_fail,E0080
/// sark::Status::fixed::<103>();
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct Status(pub(crate) range::Fitted<num::NonZeroU16, range::Between<200, 599>>);

impl Status {
    pub const OK: Self = Self::fixed::<200>();
    pub const CREATED: Self = Self::fixed::<201>();
    pub const ACCEPTED: Self = Self::fixed::<202>();
    pub const NO_CONTENT: Self = Self::fixed::<204>();
    pub const RESET_CONTENT: Self = Self::fixed::<205>();
    pub const PARTIAL_CONTENT: Self = Self::fixed::<206>();
    pub const MOVED_PERMANENTLY: Self = Self::fixed::<301>();
    pub const FOUND: Self = Self::fixed::<302>();
    pub const SEE_OTHER: Self = Self::fixed::<303>();
    pub const NOT_MODIFIED: Self = Self::fixed::<304>();
    pub const TEMPORARY_REDIRECT: Self = Self::fixed::<307>();
    pub const PERMANENT_REDIRECT: Self = Self::fixed::<308>();
    pub const BAD_REQUEST: Self = Self::fixed::<400>();
    pub const UNAUTHORIZED: Self = Self::fixed::<401>();
    pub const PAYMENT_REQUIRED: Self = Self::fixed::<402>();
    pub const FORBIDDEN: Self = Self::fixed::<403>();
    pub const NOT_FOUND: Self = Self::fixed::<404>();
    pub const METHOD_NOT_ALLOWED: Self = Self::fixed::<405>();
    pub const NOT_ACCEPTABLE: Self = Self::fixed::<406>();
    pub const REQUEST_TIMEOUT: Self = Self::fixed::<408>();
    pub const CONFLICT: Self = Self::fixed::<409>();
    pub const GONE: Self = Self::fixed::<410>();
    pub const PRECONDITION_FAILED: Self = Self::fixed::<412>();
    pub const CONTENT_TOO_LARGE: Self = Self::fixed::<413>();
    pub const UNSUPPORTED_MEDIA_TYPE: Self = Self::fixed::<415>();
    pub const RANGE_NOT_SATISFIABLE: Self = Self::fixed::<416>();
    pub const EXPECTATION_FAILED: Self = Self::fixed::<417>();
    pub const IM_A_TEAPOT: Self = Self::fixed::<418>();
    pub const UNPROCESSABLE_CONTENT: Self = Self::fixed::<422>();
    pub const UPGRADE_REQUIRED: Self = Self::fixed::<426>();
    pub const TOO_MANY_REQUESTS: Self = Self::fixed::<429>();
    pub const REQUEST_HEADER_FIELDS_TOO_LARGE: Self = Self::fixed::<431>();
    pub const INTERNAL_SERVER_ERROR: Self = Self::fixed::<500>();
    pub const NOT_IMPLEMENTED: Self = Self::fixed::<501>();
    pub const BAD_GATEWAY: Self = Self::fixed::<502>();
    pub const SERVICE_UNAVAILABLE: Self = Self::fixed::<503>();
    pub const GATEWAY_TIMEOUT: Self = Self::fixed::<504>();
    pub const HTTP_VERSION_NOT_SUPPORTED: Self = Self::fixed::<505>();

    pub fn from_u16(actual: u16) -> Result<Self, outcome::Diverge<u16, u16>> {
        range::Fitted::try_new(actual).map(Self)
    }

    pub const fn code(self) -> num::NonZero<u16> {
        self.0.get()
    }

    pub const fn digits(self) -> [u8; 3] {
        use o3::proof::decimal::Figures;
        Figures::three(self.code().get() as u64)
    }

    pub const fn is_success(self) -> bool {
        matches!(self.code().get(), 200..=299)
    }

    pub const fn is_error(self) -> bool {
        self.code().get() >= 400
    }

    /// neither a body nor the length of one
    pub const fn is_bare(self) -> bool {
        matches!(self.code().get(), 204 | 304)
    }

    pub(crate) const fn has_body(self) -> bool {
        !matches!(self.code().get(), 204 | 205 | 304)
    }

    #[cold]
    pub fn cause(self, cause: impl fmt::Display) -> crate::Error {
        crate::Error::from(self).cause(cause)
    }

    pub const fn reason(self) -> &'static str {
        match self.code().get() {
            200 => "OK",
            201 => "Created",
            202 => "Accepted",
            203 => "Non-Authoritative Information",
            204 => "No Content",
            205 => "Reset Content",
            206 => "Partial Content",
            207 => "Multi-Status",
            208 => "Already Reported",
            226 => "IM Used",
            300 => "Multiple Choices",
            301 => "Moved Permanently",
            302 => "Found",
            303 => "See Other",
            304 => "Not Modified",
            305 => "Use Proxy",
            307 => "Temporary Redirect",
            308 => "Permanent Redirect",
            400 => "Bad Request",
            401 => "Unauthorized",
            402 => "Payment Required",
            403 => "Forbidden",
            404 => "Not Found",
            405 => "Method Not Allowed",
            406 => "Not Acceptable",
            407 => "Proxy Authentication Required",
            408 => "Request Timeout",
            409 => "Conflict",
            410 => "Gone",
            411 => "Length Required",
            412 => "Precondition Failed",
            413 => "Content Too Large",
            414 => "URI Too Long",
            415 => "Unsupported Media Type",
            416 => "Range Not Satisfiable",
            417 => "Expectation Failed",
            418 => "I'm a teapot",
            421 => "Misdirected Request",
            422 => "Unprocessable Content",
            423 => "Locked",
            424 => "Failed Dependency",
            425 => "Too Early",
            426 => "Upgrade Required",
            428 => "Precondition Required",
            429 => "Too Many Requests",
            431 => "Request Header Fields Too Large",
            451 => "Unavailable For Legal Reasons",
            500 => "Internal Server Error",
            501 => "Not Implemented",
            502 => "Bad Gateway",
            503 => "Service Unavailable",
            504 => "Gateway Timeout",
            505 => "HTTP Version Not Supported",
            506 => "Variant Also Negotiates",
            507 => "Insufficient Storage",
            508 => "Loop Detected",
            510 => "Not Extended",
            511 => "Network Authentication Required",
            _ => "",
        }
    }

    pub const fn fixed<const VALUE: u64>() -> Self {
        Self(range::Fitted::fixed::<VALUE>())
    }
}

const _: () = assert!(size_of::<Option<Status>>() == size_of::<u16>());

impl fmt::Display for Status {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}", self.code(), self.reason())
    }
}

impl reply::Response for Status {
    const MOST: usize = 0;
    const SAYS: bool = true;

    fn send<C: reply::Carrier, H: reply::Headers>(self, out: reply::Out<'_, C, H>) -> reply::Sent {
        out.status(self).blank()
    }
}
