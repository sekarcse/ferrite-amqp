use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::error::ProtocolError;

/// AMQP 1.0 protocol header (`AMQP\x00\x01\x00\x00`).
pub const AMQP_HEADER_BYTES: [u8; 8] = *b"AMQP\x00\x01\x00\x00";
/// SASL 1.0 protocol header (`AMQP\x03\x01\x00\x00`).
pub const SASL_HEADER_BYTES: [u8; 8] = *b"AMQP\x03\x01\x00\x00";

/// Minimum AMQP frame header length in bytes (8 bytes = 2 * 4-byte words).
pub const MIN_FRAME_HEADER_SIZE: usize = 8;

/// 8-byte AMQP protocol header exchanged before framing begins.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProtocolHeader {
    /// Protocol identifier (`0x00` = AMQP, `0x03` = SASL).
    pub protocol_id: u8,
    /// Protocol major version (1).
    pub major: u8,
    /// Protocol minor version (0).
    pub minor: u8,
    /// Protocol revision (0).
    pub revision: u8,
}

impl ProtocolHeader {
    /// Standard AMQP 1.0 protocol header (`AMQP\x00\x01\x00\x00`).
    pub const AMQP: Self = Self {
        protocol_id: 0x00,
        major: 1,
        minor: 0,
        revision: 0,
    };

    /// Standard SASL 1.0 protocol header (`AMQP\x03\x01\x00\x00`).
    pub const SASL: Self = Self {
        protocol_id: 0x03,
        major: 1,
        minor: 0,
        revision: 0,
    };

    /// Serializes this 8-byte protocol header into `buf`.
    pub fn encode(&self, buf: &mut BytesMut) {
        buf.put_slice(b"AMQP");
        buf.put_u8(self.protocol_id);
        buf.put_u8(self.major);
        buf.put_u8(self.minor);
        buf.put_u8(self.revision);
    }

    /// Parses an 8-byte protocol header from `bytes`.
    pub fn from_bytes(bytes: [u8; 8]) -> Result<Self, ProtocolError> {
        if &bytes[0..4] != b"AMQP" || bytes[5] != 1 || bytes[6] != 0 || bytes[7] != 0 {
            return Err(ProtocolError::InvalidProtocolHeader(bytes));
        }
        if bytes[4] != 0x00 && bytes[4] != 0x03 {
            return Err(ProtocolError::InvalidProtocolHeader(bytes));
        }
        Ok(Self {
            protocol_id: bytes[4],
            major: bytes[5],
            minor: bytes[6],
            revision: bytes[7],
        })
    }

    /// Attempts to decode an 8-byte protocol header from a streaming buffer.
    ///
    /// Returns `Ok(None)` without consuming bytes if fewer than 8 bytes are available.
    pub fn try_decode(buf: &mut BytesMut) -> Result<Option<Self>, ProtocolError> {
        if buf.len() < 8 {
            return Ok(None);
        }
        let header_bytes: [u8; 8] = buf[..8]
            .try_into()
            .map_err(|_| ProtocolError::InvalidProtocolHeader([0; 8]))?;
        let header = Self::from_bytes(header_bytes)?;
        buf.advance(8);
        Ok(Some(header))
    }
}

/// AMQP frame type discriminator (`0x00` AMQP | `0x01` SASL).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum FrameType {
    /// Standard AMQP transport frame (`0x00`).
    Amqp = 0x00,
    /// SASL security frame (`0x01`).
    Sasl = 0x01,
}

impl FrameType {
    /// Converts a wire byte into a [`FrameType`].
    pub fn from_u8(v: u8) -> Result<Self, ProtocolError> {
        match v {
            0x00 => Ok(Self::Amqp),
            0x01 => Ok(Self::Sasl),
            other => Err(ProtocolError::UnknownFrameType(other)),
        }
    }
}

/// 8-byte AMQP frame header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameHeader {
    /// Total frame size in bytes (including header, extended header, and payload).
    pub size: u32,
    /// Data offset in 4-byte words (minimum `2`).
    pub doff: u8,
    /// Frame type (`Amqp` or `Sasl`).
    pub frame_type: FrameType,
    /// Session channel (0 for connection-scoped or SASL frames).
    pub channel: u16,
}

/// Complete AMQP or SASL wire frame with zero-copy payload slicing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    /// Frame type (`Amqp` or `Sasl`).
    pub frame_type: FrameType,
    /// Session channel ID.
    pub channel: u16,
    /// Optional extended header bytes (`doff * 4 - 8` bytes).
    pub extended_header: Bytes,
    /// Frame body payload (empty for heartbeat frames).
    pub payload: Bytes,
}

impl Frame {
    /// Creates a new AMQP frame on `channel` with no extended header.
    pub fn amqp(channel: u16, payload: Bytes) -> Self {
        Self {
            frame_type: FrameType::Amqp,
            channel,
            extended_header: Bytes::new(),
            payload,
        }
    }

    /// Creates a new SASL frame on channel `0` with no extended header.
    pub fn sasl(payload: Bytes) -> Self {
        Self {
            frame_type: FrameType::Sasl,
            channel: 0,
            extended_header: Bytes::new(),
            payload,
        }
    }

    /// Creates an empty AMQP heartbeat frame (`size = 8`).
    pub fn heartbeat() -> Self {
        Self::amqp(0, Bytes::new())
    }

    /// Returns `true` if this is an empty heartbeat frame.
    pub fn is_empty(&self) -> bool {
        self.payload.is_empty()
    }

    /// Encodes this frame into `buf`.
    pub fn encode(&self, buf: &mut BytesMut) -> Result<(), ProtocolError> {
        let ext_len = self.extended_header.len();
        let padding = (4 - (ext_len % 4)) % 4;
        let header_bytes = MIN_FRAME_HEADER_SIZE + ext_len + padding;
        let doff = u8::try_from(header_bytes / 4)
            .map_err(|_| ProtocolError::FrameLengthOverflow(header_bytes))?;
        let total = header_bytes
            .checked_add(self.payload.len())
            .ok_or(ProtocolError::FrameLengthOverflow(usize::MAX))?;
        let size = u32::try_from(total).map_err(|_| ProtocolError::FrameLengthOverflow(total))?;

        buf.reserve(total);
        buf.put_u32(size);
        buf.put_u8(doff);
        buf.put_u8(self.frame_type as u8);
        buf.put_u16(self.channel);
        if !self.extended_header.is_empty() {
            buf.put_slice(&self.extended_header);
        }
        if padding > 0 {
            buf.put_bytes(0, padding);
        }
        if !self.payload.is_empty() {
            buf.put_slice(&self.payload);
        }
        Ok(())
    }

    /// Attempts to decode a single frame from a streaming `BytesMut` buffer.
    ///
    /// Returns `Ok(None)` without consuming bytes if an incomplete frame is buffered.
    pub fn try_decode(
        buf: &mut BytesMut,
        max_frame_size: u32,
    ) -> Result<Option<Self>, ProtocolError> {
        if buf.len() < MIN_FRAME_HEADER_SIZE {
            return Ok(None);
        }

        let size = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
        let doff = buf[4];
        let frame_type = FrameType::from_u8(buf[5])?;
        let channel = u16::from_be_bytes([buf[6], buf[7]]);

        if doff < 2 {
            return Err(ProtocolError::InvalidDataOffset(doff));
        }
        let header_len = u32::from(doff) * 4;
        if size < header_len {
            return Err(ProtocolError::InvalidFrameSize {
                size,
                min: header_len,
            });
        }
        if size > max_frame_size {
            return Err(ProtocolError::FrameTooLarge {
                size,
                max: max_frame_size,
            });
        }

        let total_len = size as usize;
        if buf.len() < total_len {
            return Ok(None);
        }

        let mut frame_bytes = buf.split_to(total_len).freeze();
        frame_bytes.advance(MIN_FRAME_HEADER_SIZE);
        let ext_len = (header_len as usize) - MIN_FRAME_HEADER_SIZE;
        let extended_header = if ext_len > 0 {
            frame_bytes.split_to(ext_len)
        } else {
            Bytes::new()
        };
        let payload = frame_bytes;

        Ok(Some(Self {
            frame_type,
            channel,
            extended_header,
            payload,
        }))
    }
}
