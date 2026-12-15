use std::fmt::{self, Display, Formatter};

const CPU_TIERS: &[u64] = &[
    100, 250, 500, 1000, 1500, 2000, 3000, 4000, 6000, 8000, 12_000, 16_000, 24_000, 32_000,
    48_000, 64_000,
];
const MEMORY_TIERS: &[u64] = &[
    256, 512, 1024, 1536, 2048, 3072, 4096, 5120, 6144, 8192, 12_288, 16_384, 24_576, 32_768,
    49_152, 65_536,
];
const MIB: u64 = 1 << 20;

/// Rounded resource requirements for a queue bucket.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ResourceSpec {
    cpu_millicores: u64,
    memory_mib: u64,
    gpu_memory_mib: u64,
}

impl ResourceSpec {
    /// Rounds CPU, host memory and single-device GPU memory up to their tiers.
    /// Above the largest listed tier, bucket sizes double.
    pub fn new(cpu_millicores: u64, memory_bytes: u64, gpu_memory_bytes: u64) -> Self {
        Self {
            cpu_millicores: round_up(cpu_millicores, CPU_TIERS),
            memory_mib: round_up(memory_bytes.div_ceil(MIB), MEMORY_TIERS),
            gpu_memory_mib: if gpu_memory_bytes == 0 {
                0
            } else {
                round_up(gpu_memory_bytes.div_ceil(MIB), MEMORY_TIERS)
            },
        }
    }

    pub fn cpu_millicores(self) -> u64 {
        self.cpu_millicores
    }

    pub fn memory_bytes(self) -> u64 {
        self.memory_mib.saturating_mul(MIB)
    }

    pub fn gpu_memory_bytes(self) -> u64 {
        self.gpu_memory_mib.saturating_mul(MIB)
    }

    /// Parses a canonical spec such as `0.25c1.5g` or `1c5g1x16gv`.
    pub fn parse(spec: &str) -> Option<Self> {
        let (cpu, rest) = spec.split_once('c')?;
        let end = rest.find(['m', 'g'])? + 1;
        let (memory, gpu) = rest.split_at(end);
        let cpu_millicores = parse_amount(cpu, 1000)?;
        let memory_mib = parse_memory(memory)?;
        let gpu_memory_mib = if gpu.is_empty() {
            0
        } else {
            parse_memory(gpu.strip_prefix("1x")?.strip_suffix('v')?)?
        };
        let parsed = Self {
            cpu_millicores,
            memory_mib,
            gpu_memory_mib,
        };
        let rounded = Self::new(
            cpu_millicores,
            parsed.memory_bytes(),
            parsed.gpu_memory_bytes(),
        );
        (parsed == rounded && parsed.to_string() == spec).then_some(parsed)
    }
}

impl Display for ResourceSpec {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write_amount(f, self.cpu_millicores, 1000)?;
        f.write_str("c")?;
        write_memory(f, self.memory_mib)?;
        if self.gpu_memory_mib != 0 {
            f.write_str("1x")?;
            write_memory(f, self.gpu_memory_mib)?;
            f.write_str("v")?;
        }
        Ok(())
    }
}

fn round_up(value: u64, tiers: &[u64]) -> u64 {
    tiers
        .iter()
        .copied()
        .find(|&tier| tier >= value)
        .unwrap_or_else(|| {
            let largest = tiers[tiers.len() - 1];
            largest.saturating_mul(value.div_ceil(largest).next_power_of_two())
        })
}

fn write_amount(f: &mut Formatter<'_>, amount: u64, scale: u64) -> fmt::Result {
    write!(f, "{}", amount / scale)?;
    let remainder = amount % scale;
    if remainder != 0 {
        let decimal = format!("{:03}", remainder * 1000 / scale);
        write!(f, ".{}", decimal.trim_end_matches('0'))?;
    }
    Ok(())
}

fn write_memory(f: &mut Formatter<'_>, mib: u64) -> fmt::Result {
    if mib < 1024 {
        write!(f, "{mib}m")
    } else {
        write_amount(f, mib, 1024)?;
        f.write_str("g")
    }
}

fn parse_amount(input: &str, scale: u64) -> Option<u64> {
    let (whole, fraction) = input.split_once('.').unwrap_or((input, ""));
    let whole = whole.parse::<u64>().ok()?.checked_mul(scale)?;
    if fraction.is_empty() {
        return Some(whole);
    }
    let denominator = 10_u64.checked_pow(fraction.len().try_into().ok()?)?;
    let fraction = fraction.parse::<u64>().ok()?.checked_mul(scale)?;
    if !fraction.is_multiple_of(denominator) {
        return None;
    }
    whole.checked_add(fraction / denominator)
}

fn parse_memory(input: &str) -> Option<u64> {
    if let Some(mib) = input.strip_suffix('m') {
        mib.parse().ok()
    } else {
        parse_amount(input.strip_suffix('g')?, 1024)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rounds_up_and_formats_canonical_specs() {
        for (cpu, memory, gpu, expected) in [
            (1000, 5120, 16_384, "1c5g1x16gv"),
            (101, 1025, 0, "0.25c1.5g"),
            (200, 1300, 0, "0.25c1.5g"),
            (1, 1, 1, "0.1c256m1x256mv"),
            (64_001, 65_537, 0, "128c128g"),
        ] {
            let spec = ResourceSpec::new(cpu, memory * MIB, gpu * MIB);
            assert_eq!(spec.to_string(), expected);
            assert_eq!(ResourceSpec::parse(expected), Some(spec));
        }
        assert_eq!(ResourceSpec::parse("0.3c123m"), None);
        assert_eq!(ResourceSpec::parse("1c5g2x16gv"), None);
    }
}
