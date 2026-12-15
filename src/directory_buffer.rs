use crate::error::{NfsError, Result};
use bytes::{Buf, Bytes};

/// Decode an XDR component without imposing a text encoding (RFC 7530 §12.8,
/// RFC 8881 §14.4). Length and padding are validated before slicing.
pub(crate) fn decode_name(data: &mut Bytes) -> Result<Bytes> {
    let name = decode_opaque(data)?;
    crate::path_resolution::validate_name(&name)
        .map_err(|_| NfsError::Xdr("invalid READDIR entry name".into()))?;
    Ok(name)
}

pub(crate) fn decode_opaque(data: &mut Bytes) -> Result<Bytes> {
    if data.remaining() < 4 {
        return Err(NfsError::Xdr(
            "directory entry field length truncated".into(),
        ));
    }
    let len = data.get_u32() as usize;
    let padded = len
        .checked_add(3)
        .ok_or_else(|| NfsError::Xdr("directory entry field length overflow".into()))?
        & !3;
    if data.remaining() < padded {
        return Err(NfsError::Xdr("directory entry field truncated".into()));
    }
    let name = data.split_to(len);
    data.advance(padded - len);
    Ok(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mixed_encoding_names_share_the_response_allocation() {
        let reply =
            Bytes::from_static(b"\0\0\0\x04\xd6\xd0\xce\xc4\0\0\0\x06\xe4\xb8\xad\xe6\x96\x87\0\0");
        let mut page = reply.clone();
        let first = decode_name(&mut page).unwrap();
        let second = decode_name(&mut page).unwrap();
        assert!(page.is_empty());
        drop(page);
        assert_eq!(first.as_ref(), b"\xd6\xd0\xce\xc4");
        assert_eq!(second.as_ref(), "中文".as_bytes());
        assert_eq!(first.as_ptr(), reply[4..].as_ptr());
        assert_eq!(second.as_ptr(), reply[12..].as_ptr());
    }

    #[test]
    fn name_with_truncated_padding_is_an_error() {
        let mut data = Bytes::from_static(b"\0\0\0\x01x");
        assert!(matches!(decode_name(&mut data), Err(NfsError::Xdr(_))));
    }
}
