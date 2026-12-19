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
    INVALID = 11,
}
