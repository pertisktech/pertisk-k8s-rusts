//! Node pod networks: each node gets one IPv4 /24 (and one IPv6 /64 in a
//! dual-stack cluster) out of the cluster pod range, numbered by the same
//! index so a node's two ranges are easy to tell apart.
//!
//! The range comes from `kube-apiserver --cluster-cidr` (via
//! `PERTISK_CLUSTER_CIDR`); every apiserver of a cluster must get the same one.

use std::net::{Ipv4Addr, Ipv6Addr};

pub const CLUSTER_CIDR_ENV: &str = "PERTISK_CLUSTER_CIDR";
pub const DEFAULT_CLUSTER_CIDR: &str = "10.244.0.0/16,fd00:10:244::/56";

const NODE_MASK_V4: u8 = 24;
const NODE_MASK_V6: u8 = 64;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PodNetwork {
    v4: (u32, u8),
    v6: Option<(u128, u8)>,
}

impl Default for PodNetwork {
    fn default() -> Self {
        Self::parse(DEFAULT_CLUSTER_CIDR).expect("default cluster CIDR")
    }
}

impl PodNetwork {
    /// `v4[,v6]`, e.g. `10.244.0.0/16,fd00:10:244::/56`. The IPv4 range must
    /// be /24 or larger and the IPv6 range /64 or larger.
    pub fn parse(value: &str) -> Result<Self, String> {
        let mut v4 = None;
        let mut v6 = None;
        for cidr in value.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            let (addr, prefix) = cidr
                .split_once('/')
                .ok_or_else(|| format!("cluster CIDR {cidr}: missing /prefix"))?;
            let prefix: u8 = prefix.parse().map_err(|_| format!("cluster CIDR {cidr}: bad prefix"))?;
            if let Ok(addr) = addr.parse::<Ipv4Addr>() {
                if prefix > NODE_MASK_V4 {
                    return Err(format!("cluster CIDR {cidr}: IPv4 range must be /{NODE_MASK_V4} or larger"));
                }
                if v4.replace((u32::from(addr) & mask_v4(prefix), prefix)).is_some() {
                    return Err(format!("cluster CIDR {value}: more than one IPv4 range"));
                }
            } else if let Ok(addr) = addr.parse::<Ipv6Addr>() {
                if prefix > NODE_MASK_V6 {
                    return Err(format!("cluster CIDR {cidr}: IPv6 range must be /{NODE_MASK_V6} or larger"));
                }
                if v6.replace((u128::from(addr) & mask_v6(prefix), prefix)).is_some() {
                    return Err(format!("cluster CIDR {value}: more than one IPv6 range"));
                }
            } else {
                return Err(format!("cluster CIDR {cidr}: not an IP range"));
            }
        }
        let v4 = v4.ok_or_else(|| format!("cluster CIDR {value}: no IPv4 range"))?;
        Ok(Self { v4, v6 })
    }

    /// `PERTISK_CLUSTER_CIDR`, or the default when unset.
    pub fn from_env() -> Self {
        match std::env::var(CLUSTER_CIDR_ENV) {
            Ok(value) if !value.trim().is_empty() => Self::parse(&value).unwrap_or_else(|err| {
                eprintln!("[ipam] {err}; using {DEFAULT_CLUSTER_CIDR}");
                Self::default()
            }),
            _ => Self::default(),
        }
    }

    /// Highest node index. Index 0 is never handed out.
    pub fn max_index(&self) -> u32 {
        let bits_v4 = u32::from(NODE_MASK_V4 - self.v4.1);
        let bits = match self.v6 {
            Some((_, prefix)) => bits_v4.min(u32::from(NODE_MASK_V6 - prefix)),
            None => bits_v4,
        };
        ((1u64 << bits.min(31)) - 1) as u32
    }

    /// The node index an IPv4 node range of this network stands for.
    pub fn index_of(&self, cidr: &str) -> Option<u32> {
        let (addr, prefix) = cidr.split_once('/')?;
        if prefix.parse::<u8>().ok()? != NODE_MASK_V4 {
            return None;
        }
        let addr = u32::from(addr.parse::<Ipv4Addr>().ok()?);
        let (base, net_prefix) = self.v4;
        if addr & mask_v4(net_prefix) != base || addr & !mask_v4(NODE_MASK_V4) != 0 {
            return None;
        }
        let index = (addr - base) >> (32 - NODE_MASK_V4);
        (1..=self.max_index()).contains(&index).then_some(index)
    }

    pub fn lowest_free(&self, used: &std::collections::HashSet<u32>) -> Option<u32> {
        (1..=self.max_index()).find(|n| !used.contains(n))
    }

    /// `[v4]` or `[v4, v6]` for node `index`.
    pub fn node_cidrs(&self, index: u32) -> Vec<String> {
        let (base, _) = self.v4;
        let v4 = Ipv4Addr::from(base + (index << (32 - NODE_MASK_V4)));
        let mut out = vec![format!("{v4}/{NODE_MASK_V4}")];
        if let Some((base, _)) = self.v6 {
            let v6 = Ipv6Addr::from(base + (u128::from(index) << (128 - NODE_MASK_V6)));
            out.push(format!("{v6}/{NODE_MASK_V6}"));
        }
        out
    }

    pub fn describe(&self) -> String {
        let (base, prefix) = self.v4;
        let mut out = format!("{}/{prefix}", Ipv4Addr::from(base));
        if let Some((base, prefix)) = self.v6 {
            out.push_str(&format!(",{}/{prefix}", Ipv6Addr::from(base)));
        }
        out
    }
}

fn mask_v4(prefix: u8) -> u32 {
    if prefix == 0 { 0 } else { u32::MAX << (32 - prefix) }
}

fn mask_v6(prefix: u8) -> u128 {
    if prefix == 0 { 0 } else { u128::MAX << (128 - prefix) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_network_keeps_the_existing_numbering() {
        let net = PodNetwork::default();
        assert_eq!(net.index_of("10.244.112.0/24"), Some(112));
        assert_eq!(net.node_cidrs(112), ["10.244.112.0/24", "fd00:10:244:70::/64"]);
        assert_eq!(net.max_index(), 255);
        assert_eq!(net.index_of("10.244.0.0/24"), None);
        assert_eq!(net.index_of("10.245.1.0/24"), None);
        assert_eq!(net.index_of("10.244.1.0/25"), None);
        assert_eq!(net.index_of("fd00:10:244:70::/64"), None);
    }

    #[test]
    fn configured_ranges_size_the_node_space() {
        let net = PodNetwork::parse("10.42.0.0/16").unwrap();
        assert_eq!(net.node_cidrs(3), ["10.42.3.0/24"]);
        assert_eq!(net.index_of("10.244.3.0/24"), None);

        let net = PodNetwork::parse(" 10.200.0.0/14 , fd12:3456::/48 ").unwrap();
        assert_eq!(net.max_index(), 1023);
        assert_eq!(net.node_cidrs(260), ["10.201.4.0/24", "fd12:3456:0:104::/64"]);
        assert_eq!(net.index_of("10.201.4.0/24"), Some(260));
        assert_eq!(net.describe(), "10.200.0.0/14,fd12:3456::/48");

        // The smaller of the two ranges bounds the node count.
        assert_eq!(PodNetwork::parse("10.0.0.0/8,fd00::/60").unwrap().max_index(), 15);
        let used = (1..=15).collect();
        assert_eq!(PodNetwork::parse("10.0.0.0/8,fd00::/60").unwrap().lowest_free(&used), None);
    }

    #[test]
    fn rejects_ranges_that_cannot_hold_a_node() {
        for bad in ["10.0.0.0/25", "fd00::/56,fd01::/56,10.0.0.0/16", "fd00::/56", "10.0.0.0/16,fd00::/80", "x/16", "10.0.0.0"] {
            assert!(PodNetwork::parse(bad).is_err(), "{bad}");
        }
    }
}
