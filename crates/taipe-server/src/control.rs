use std::io::{self, Read, Write};

/// What the starter tells a process over its control channel, one byte
/// each.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Control {
    /// Run, now that the starter has set the process up.
    Start,
    /// Stop as the server shuts down.
    Stop,
}

impl Control {
    const START: u8 = 1;
    const STOP: u8 = 2;

    /// Sends `self` on `channel`.
    ///
    /// # Errors
    ///
    /// Returns the channel's error.
    pub fn send(self, mut channel: impl Write) -> io::Result<()> {
        let byte = match self {
            Self::Start => Self::START,
            Self::Stop => Self::STOP,
        };
        channel.write_all(&[byte])
    }

    /// Returns what the starter sends next on `channel`, or `None` once it
    /// closed it, as when it exited.
    ///
    /// # Errors
    ///
    /// Returns the channel's error, and [`io::ErrorKind::InvalidData`] for a
    /// byte that names nothing.
    pub fn receive(mut channel: impl Read) -> io::Result<Option<Self>> {
        let mut byte = [0];
        let read = loop {
            match channel.read(&mut byte) {
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                read => break read?,
            }
        };
        if read == 0 {
            return Ok(None);
        }
        match byte[0] {
            Self::START => Ok(Some(Self::Start)),
            Self::STOP => Ok(Some(Self::Stop)),
            other => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("control byte {other} names nothing"),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::net::UnixStream;

    use super::*;

    #[test]
    fn each_message_arrives_as_sent_and_a_closed_channel_as_none() {
        let (mut starter, mut child) = UnixStream::pair().unwrap();
        Control::Start.send(&mut starter).unwrap();
        Control::Stop.send(&mut starter).unwrap();
        starter.write_all(&[9]).unwrap();
        drop(starter);
        assert_eq!(Control::receive(&mut child).unwrap(), Some(Control::Start));
        assert_eq!(Control::receive(&mut child).unwrap(), Some(Control::Stop));
        assert_eq!(
            Control::receive(&mut child).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(Control::receive(&mut child).unwrap(), None);
    }
}
