//! The `%` of `printf`, without the `mmap` that each `alloc` of the Carla library makes.

use std::ffi::{CStr, c_char};
use std::io::Write;

/* `string` in strings.crl */
#[repr(C)]
pub struct CarlaString { size: usize, data: *const c_char }

unsafe fn put_bytes(out: &mut Vec<u8>, data: *const c_char, size: usize) {
    if !data.is_null() { out.extend_from_slice(unsafe { std::slice::from_raw_parts(data as *const u8, size) }); }
}

/* Every argument has a slot of 8 bytes. An integer fills it, also a small one; a float is an f64. */
unsafe fn put(out: &mut Vec<u8>, kind: &[u8], slot: *const u8) {
    unsafe {
        let signed = *(slot as *const i64);
        let _ = match kind {
            b"c_strz" => {
                let text = *(slot as *const *const c_char);
                if text.is_null() { out.write_all(b"nil") }
                else { out.write_all(CStr::from_ptr(text).to_bytes()) }
            }
            b"string" | b"heap_string" => {
                let text = *(slot as *const *const CarlaString);
                if !text.is_null() { put_bytes(out, (*text).data, (*text).size); }
                Ok(())
            }
            b"bool" | b"int8" | b"byte" | b"ibyte" => write!(out, "{}", signed as i8),
            b"int16" | b"short" | b"ishort" => write!(out, "{}", signed as i16),
            b"int32" | b"word" | b"iword" => write!(out, "{}", signed as i32),
            b"int" | b"int64" | b"long" | b"ilong" => write!(out, "{signed}"),
            b"uint8" | b"ubyte" | b"char" => write!(out, "{}", signed as u8),
            b"uint16" | b"ushort" => write!(out, "{}", signed as u16),
            b"uint32" | b"uword" => write!(out, "{}", signed as u32),
            b"uint" | b"uint64" | b"ulong" => write!(out, "{}", signed as u64),
            b"float64" | b"double" => write!(out, "{}", f64::from_bits(signed as u64)),
            b"float32" | b"float" | b"float16" | b"half" =>
                write!(out, "{}", f64::from_bits(signed as u64) as f32),
            _ => out.write_all(b"?"),
        };
    }
}

/// `%` is the next argument, `%:2` the third one, and `%%` a percent sign.
///
/// # Safety
/// `types` and `values` are what a `[]dyn` of `count` arguments gives.
pub unsafe fn format(
    out: &mut Vec<u8>, format: &[u8], count: usize, types: *const CarlaString, values: *const u8,
) {
    let mut rest = format;
    let mut next = 0;
    while let Some(at) = rest.iter().position(|c| *c == b'%') {
        out.extend_from_slice(&rest[..at]);
        rest = &rest[at + 1..];
        if rest.first() == Some(&b'%') {
            out.push(b'%');
            rest = &rest[1..];
            continue;
        }
        let digits = rest.strip_prefix(b":")
            .map_or(0, |rest| rest.iter().take_while(|c| c.is_ascii_digit()).count());
        let index = if digits > 0 {
            let index = std::str::from_utf8(&rest[1..=digits]).ok().and_then(|text| text.parse().ok());
            rest = &rest[digits + 1..];
            index.unwrap_or(usize::MAX)
        } else { next += 1; next - 1 };

        if index < count {
            unsafe {
                let kind = &*types.add(index);
                if kind.data.is_null() { continue; }
                let kind = std::slice::from_raw_parts(kind.data as *const u8, kind.size);
                put(out, kind, values.add(index * 8));
            }
        }
    }
    out.extend_from_slice(rest);
}

#[test]
fn formats() {
    let kind = |text: &'static CStr| CarlaString { size: text.count_bytes(), data: text.as_ptr() };
    let text = CarlaString { size: 2, data: c"abc".as_ptr() };
    let types = [kind(c"int"), kind(c"c_strz"), kind(c"string"), kind(c"ubyte"), kind(c"c_strz"), kind(c"float64")];
    let values = [-7i64 as u64, c"x".as_ptr() as u64, &text as *const _ as u64, 0xffff_ffff_ffff_ffc8, 0, 1.5f64.to_bits()];
    let show = |text: &str| {
        let mut out = Vec::new();
        unsafe { format(&mut out, text.as_bytes(), 6, types.as_ptr(), values.as_ptr() as *const u8) };
        String::from_utf8(out).unwrap()
    };
    assert_eq!(show("% % % % % % % end"), "-7 x ab 200 nil 1.5  end");
    assert_eq!(show("100%% %:2%:0 %:99 %:x%"), "100% ab-7  -7:xx");
}
