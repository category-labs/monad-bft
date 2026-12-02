// Copyright (C) 2025 Category Labs, Inc.
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program.  If not, see <http://www.gnu.org/licenses/>.

use std::{net::IpAddr, time::Duration};

use crate::{error::Result, protocol::messages::CookieReply};

pub struct Cookies {
    nonce_secret: [u8; 32],
    cookie_secret: [u8; 32],
    nonce: u128,
    local_static_public: monad_secp::PubKey,
    local_serialized_public: [u8; monad_secp::COMPRESSED_PUBLIC_KEY_SIZE],
    refresh_duration: Duration,
}

impl Cookies {
    pub fn new<R: secp256k1::rand::Rng + secp256k1::rand::CryptoRng>(
        rng: &mut R,
        local_static_public: monad_secp::PubKey,
        refresh_duration: Duration,
    ) -> Self {
        let mut cookie_secret = [0u8; 32];
        rng.fill_bytes(&mut cookie_secret);

        let mut nonce_secret = [0u8; 32];
        rng.fill_bytes(&mut nonce_secret);

        Self {
            cookie_secret,
            nonce_secret,
            nonce: 0,
            local_static_public,
            local_serialized_public: local_static_public.bytes_compressed(),
            refresh_duration,
        }
    }

    pub fn create<M: crate::protocol::messages::MacMessage>(
        &mut self,
        ip: IpAddr,
        sender_index: u32,
        message: &M,
        duration_since_start: Duration,
    ) -> CookieReply {
        let time_counter = duration_since_start.as_secs() / self.refresh_duration.as_secs();
        let cookie =
            crate::protocol::cookies::generate_cookie(&self.cookie_secret, time_counter, ip);

        let nonce_counter = self.nonce;
        self.nonce += 1;

        crate::protocol::cookies::send_cookie_reply(
            &self.nonce_secret,
            nonce_counter,
            &self.local_static_public,
            sender_index,
            message.mac1().as_ref(),
            &cookie,
        )
    }

    pub fn verify<M: crate::protocol::messages::MacMessage>(
        &self,
        remote_ip: IpAddr,
        message: &M,
        duration_since_start: Duration,
    ) -> Result<()> {
        let time_counter = duration_since_start.as_secs() / self.refresh_duration.as_secs();

        crate::protocol::cookies::verify_cookie(
            &self.cookie_secret,
            time_counter,
            remote_ip,
            &self.local_serialized_public,
            message,
        )
        .map_err(Into::into)
    }
}

#[cfg(test)]
mod tests {
    use std::{net::Ipv4Addr, time::SystemTime};

    use secp256k1::rand::rng;

    use super::*;
    use crate::protocol::handshake::send_handshake_init;

    #[test]
    fn test_sanity() {
        let mut rng = rng();
        let initiator_keypair = monad_secp::KeyPair::generate(&mut rng);
        let responder_keypair = monad_secp::KeyPair::generate(&mut rng);
        let responder_public = responder_keypair.pubkey();
        let refresh_duration = Duration::from_secs(120);

        let mut cookies = Cookies::new(&mut rng, responder_public, refresh_duration);

        let ip: IpAddr = Ipv4Addr::new(192, 168, 1, 100).into();
        let duration_since_start = Duration::from_secs(10);

        let (init_msg, _state) = send_handshake_init(
            &mut rng,
            SystemTime::now(),
            12345,
            &initiator_keypair,
            &responder_public,
            None,
        );

        let mut cookie_reply = cookies.create(ip, 12345, &init_msg, duration_since_start);

        let decrypted_cookie = crate::protocol::cookies::accept_cookie_reply(
            &responder_public,
            &mut cookie_reply,
            init_msg.mac1.as_ref(),
        )
        .unwrap();

        let (init_msg_with_cookie, _state) = send_handshake_init(
            &mut rng,
            SystemTime::now(),
            12346,
            &initiator_keypair,
            &responder_public,
            Some(&decrypted_cookie),
        );

        let verify_result = cookies.verify(ip, &init_msg_with_cookie, duration_since_start);
        assert!(verify_result.is_ok());
    }

    #[test]
    fn test_rotation_invalidates_old_cookie() {
        let mut rng = rng();
        let initiator_keypair = monad_secp::KeyPair::generate(&mut rng);
        let responder_keypair = monad_secp::KeyPair::generate(&mut rng);
        let responder_public = responder_keypair.pubkey();
        let refresh_duration = Duration::from_secs(10);

        let mut cookies = Cookies::new(&mut rng, responder_public, refresh_duration);

        let ip: IpAddr = Ipv4Addr::new(192, 168, 1, 100).into();

        let (init_msg, _state) = send_handshake_init(
            &mut rng,
            SystemTime::now(),
            12345,
            &initiator_keypair,
            &responder_public,
            None,
        );

        let duration_at_time_0 = Duration::from_secs(5);
        let mut cookie_reply = cookies.create(ip, 12345, &init_msg, duration_at_time_0);

        let decrypted_cookie = crate::protocol::cookies::accept_cookie_reply(
            &responder_public,
            &mut cookie_reply,
            init_msg.mac1.as_ref(),
        )
        .unwrap();

        let (init_msg_with_cookie, _state) = send_handshake_init(
            &mut rng,
            SystemTime::now(),
            12346,
            &initiator_keypair,
            &responder_public,
            Some(&decrypted_cookie),
        );

        let verify_before_rotation = cookies.verify(ip, &init_msg_with_cookie, duration_at_time_0);
        assert!(verify_before_rotation.is_ok());

        let duration_after_rotation = Duration::from_secs(25);
        let verify_after_rotation =
            cookies.verify(ip, &init_msg_with_cookie, duration_after_rotation);
        assert!(verify_after_rotation.is_err());
    }

    #[test]
    fn test_cookies_different_after_reset() {
        let mut rng = rng();
        let initiator_keypair = monad_secp::KeyPair::generate(&mut rng);
        let responder_keypair = monad_secp::KeyPair::generate(&mut rng);
        let responder_public = responder_keypair.pubkey();
        let refresh_duration = Duration::from_secs(120);

        let mut cookies1 = Cookies::new(&mut rng, responder_public, refresh_duration);

        let ip: IpAddr = Ipv4Addr::new(192, 168, 1, 100).into();
        let duration_since_start = Duration::from_secs(10);

        let (init_msg, _state) = send_handshake_init(
            &mut rng,
            SystemTime::now(),
            12345,
            &initiator_keypair,
            &responder_public,
            None,
        );

        let cookie_reply_1 = cookies1.create(ip, 12345, &init_msg, duration_since_start);
        let cookie_reply_2 = cookies1.create(ip, 12345, &init_msg, duration_since_start);
        let cookie_reply_3 = cookies1.create(ip, 12345, &init_msg, duration_since_start);

        let mut cookies2 = Cookies::new(&mut rng, responder_public, refresh_duration);

        let cookie_reply_4 = cookies2.create(ip, 12345, &init_msg, duration_since_start);
        let cookie_reply_5 = cookies2.create(ip, 12345, &init_msg, duration_since_start);
        let cookie_reply_6 = cookies2.create(ip, 12345, &init_msg, duration_since_start);

        assert_ne!(
            cookie_reply_1.encrypted_cookie,
            cookie_reply_4.encrypted_cookie
        );
        assert_ne!(
            cookie_reply_2.encrypted_cookie,
            cookie_reply_5.encrypted_cookie
        );
        assert_ne!(
            cookie_reply_3.encrypted_cookie,
            cookie_reply_6.encrypted_cookie
        );
    }
}
