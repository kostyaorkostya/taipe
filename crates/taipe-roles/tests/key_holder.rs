use std::io::Write;
use std::os::unix::net;
use std::thread;

use compio::net::UnixStream;
use taipe_ipc::frame::write_frame;
use taipe_ipc::{Client, Error, IncarnationId, Protocol};
use taipe_roles::key_holder::KeyHolder;

const INCARNATION: IncarnationId = IncarnationId([3; 32]);
const MAX_FRAME: usize = 1 << 16;

#[compio::test]
async fn a_key_holder_greets_its_front_and_ends_once_the_front_closes() {
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let served = thread::spawn(move || KeyHolder::serve(&mut theirs, INCARNATION, MAX_FRAME));
    let (client, driver) =
        Client::<KeyHolder>::connect(UnixStream::from_std(ours).unwrap(), INCARNATION, MAX_FRAME)
            .await
            .unwrap();
    drop(client);
    driver.await.unwrap();
    served.join().unwrap().unwrap();
}

#[test]
fn a_key_holder_decodes_no_request() {
    let (mut ours, mut theirs) = net::UnixStream::pair().unwrap();
    let served = thread::spawn(move || KeyHolder::serve(&mut theirs, INCARNATION, MAX_FRAME));
    let mut out = Vec::new();
    write_frame(&mut out, MAX_FRAME, |out| {
        out.extend_from_slice(&INCARNATION.0);
        out.extend_from_slice(KeyHolder::NAME.as_bytes());
        Ok(())
    })
    .unwrap();
    write_frame(&mut out, MAX_FRAME, |out| {
        out.extend_from_slice(&[1, 0, 0]);
        Ok(())
    })
    .unwrap();
    ours.write_all(&out).unwrap();
    assert!(matches!(served.join().unwrap(), Err(Error::Decode(_))));
}
