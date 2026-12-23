/* The numbers are part of the ABI: the constants of http.h.crl have to match them. */
#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Method {
    GET = 0,
    POST = 1,
    OPTIONS = 3,
    HEAD = 4,
    DELETE = 5,
    PATCH = 6,
    TRACE = 7,
    PUT = 8,
    CONNECT = 9,
    QUERY = 10,
}

impl Method {
    pub fn from_abi(value: i64) -> Option<Self> {
        Some(match value {
            0 => Self::GET,
            1 => Self::POST,
            3 => Self::OPTIONS,
            4 => Self::HEAD,
            5 => Self::DELETE,
            6 => Self::PATCH,
            7 => Self::TRACE,
            8 => Self::PUT,
            9 => Self::CONNECT,
            10 => Self::QUERY,
            _ => return None,
        })
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::GET => "GET",
            Self::POST => "POST",
            Self::OPTIONS => "OPTIONS",
            Self::HEAD => "HEAD",
            Self::DELETE => "DELETE",
            Self::PATCH => "PATCH",
            Self::TRACE => "TRACE",
            Self::PUT => "PUT",
            Self::CONNECT => "CONNECT",
            Self::QUERY => "QUERY",
        }
    }
}
