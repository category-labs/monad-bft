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

//! Host-wide port and address-block leases: an flock'd file per port, with
//! the port held bound until it is handed to its user.

use std::{
    fs::{self, File, OpenOptions},
    io,
    net::{Ipv4Addr, UdpSocket},
    path::PathBuf,
};

const PORTS: std::ops::Range<u16> = 31_000..39_000;
const BLOCKS: u8 = 250;

fn lease_dir() -> io::Result<PathBuf> {
    let dir = std::env::temp_dir().join("pq-harness-leases");
    fs::create_dir_all(&dir)?;
    Ok(dir)
}

fn try_lock(name: &str) -> io::Result<Option<File>> {
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(lease_dir()?.join(name))?;
    match file.try_lock() {
        Ok(()) => Ok(Some(file)),
        Err(fs::TryLockError::WouldBlock) => Ok(None),
        Err(fs::TryLockError::Error(error)) => Err(error),
    }
}

pub struct PortLease {
    pub port: u16,
    _lock: File,
    held: Option<UdpSocket>,
}

impl PortLease {
    // releases the bound socket so its user can bind the port; the lock stays
    pub fn hand_off(&mut self) -> u16 {
        self.held = None;
        self.port
    }
}

pub struct BlockLease {
    pub block: u8,
    _lock: File,
}

impl BlockLease {
    pub fn address(&self, index: usize) -> Ipv4Addr {
        let host = u8::try_from(index + 1).expect("at most 254 nodes");
        Ipv4Addr::new(127, 77, self.block, host)
    }
}

pub struct Leases {
    pub collisions_skipped: u64,
}

impl Leases {
    pub fn ports(&mut self, count: usize) -> io::Result<Vec<PortLease>> {
        let start = PORTS.start + (std::process::id() % 997) as u16 * 8;
        let span = PORTS.end - PORTS.start;
        let mut leases = Vec::new();
        for step in 0..span {
            if leases.len() == count {
                break;
            }
            let port = PORTS.start + (start - PORTS.start + step) % span;
            let Some(lock) = try_lock(&format!("port-{port}"))? else {
                continue;
            };
            match UdpSocket::bind((Ipv4Addr::UNSPECIFIED, port)) {
                Ok(socket) => leases.push(PortLease {
                    port,
                    _lock: lock,
                    held: Some(socket),
                }),
                Err(_) => self.collisions_skipped += 1,
            }
        }
        if leases.len() < count {
            return Err(io::Error::other("port lease range exhausted"));
        }
        Ok(leases)
    }

    pub fn block(&mut self) -> io::Result<BlockLease> {
        for block in 1..=BLOCKS {
            if let Some(lock) = try_lock(&format!("block-{block}"))? {
                return Ok(BlockLease { block, _lock: lock });
            }
        }
        Err(io::Error::other("address blocks exhausted"))
    }
}
