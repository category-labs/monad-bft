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

//! What the kernel says: UDP socket binds and drop counts, process CPU time
//! and host load.

use std::fs;

pub struct UdpSocketInfo {
    pub port: u16,
    pub wildcard: bool,
    pub drops: u64,
}

pub fn udp_sockets() -> Vec<UdpSocketInfo> {
    let Ok(table) = fs::read_to_string("/proc/net/udp") else {
        return Vec::new();
    };
    table
        .lines()
        .skip(1)
        .filter_map(|line| {
            let fields: Vec<&str> = line.split_whitespace().collect();
            let (address, port) = fields.get(1)?.split_once(':')?;
            Some(UdpSocketInfo {
                port: u16::from_str_radix(port, 16).ok()?,
                wildcard: address == "00000000",
                drops: fields.last()?.parse().ok()?,
            })
        })
        .collect()
}

pub fn bound_wildcard(port: u16) -> bool {
    udp_sockets().iter().any(|s| s.port == port && s.wildcard)
}

pub fn drops_on(port: u16) -> u64 {
    udp_sockets()
        .iter()
        .filter(|s| s.port == port)
        .map(|s| s.drops)
        .sum()
}

// user + system seconds of a live process
pub fn cpu_seconds(pid: u32) -> Option<f64> {
    cpu_user_system(pid).map(|(user, system)| user + system)
}

// user and system seconds of a live process
pub fn cpu_user_system(pid: u32) -> Option<(f64, f64)> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let rest = stat.rsplit_once(')')?.1;
    let fields: Vec<&str> = rest.split_whitespace().collect();
    let user: f64 = fields.get(11)?.parse().ok()?;
    let system: f64 = fields.get(12)?.parse().ok()?;
    // SAFETY: sysconf has no preconditions
    let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) } as f64;
    Some((user / hz, system / hz))
}

pub fn loadavg() -> String {
    fs::read_to_string("/proc/loadavg")
        .unwrap_or_default()
        .trim()
        .to_string()
}

pub fn cores() -> usize {
    std::thread::available_parallelism().map_or(1, |n| n.get())
}

pub fn threads(pid: u32) -> Option<u64> {
    let status = fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    status
        .lines()
        .find_map(|line| line.strip_prefix("Threads:"))?
        .trim()
        .parse()
        .ok()
}

// user s, system s, voluntary and involuntary context switches of this
// process (all its threads, live and exited) or of its waited-for children
pub fn rusage(children: bool) -> serde_json::Value {
    let who = if children {
        libc::RUSAGE_CHILDREN
    } else {
        libc::RUSAGE_SELF
    };
    // SAFETY: an all-zero rusage is valid, and getrusage only writes it
    let usage = unsafe {
        let mut usage: libc::rusage = std::mem::zeroed();
        libc::getrusage(who, &mut usage);
        usage
    };
    let seconds = |t: libc::timeval| t.tv_sec as f64 + t.tv_usec as f64 / 1e6;
    serde_json::json!({
        "user": seconds(usage.ru_utime),
        "system": seconds(usage.ru_stime),
        "voluntary_ctxt_switches": usage.ru_nvcsw,
        "nonvoluntary_ctxt_switches": usage.ru_nivcsw,
    })
}
