use std::net::SocketAddr;
use std::time::Instant;

use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tracing::info;

#[derive(Debug, Error)]
pub enum SpeedTestError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("connection timed out")]
    Timeout,
}

#[derive(Debug, Clone)]
pub struct SpeedTestResult {
    /// Measured bandwidth in bytes per second.
    pub bandwidth_bps: u64,
    /// Round-trip latency in microseconds.
    pub latency_us: u64,
}

/// Measure link speed to a remote host by transferring test data over TCP.
///
/// The remote end must have a speed test listener running (part of the agent).
pub async fn measure_link_speed(
    target: SocketAddr,
    test_size: usize,
) -> Result<SpeedTestResult, SpeedTestError> {
    // Measure latency with a small ping
    let lat_start = Instant::now();
    let mut stream = TcpStream::connect(target).await?;
    let latency_us = lat_start.elapsed().as_micros() as u64;

    // Send test data and measure throughput
    let data = vec![0xABu8; test_size];
    let start = Instant::now();
    stream.write_all(&data).await?;
    stream.flush().await?;

    // Wait for echo acknowledgment
    let mut ack = [0u8; 8];
    stream.read_exact(&mut ack).await?;
    let elapsed = start.elapsed();

    let bandwidth_bps = if elapsed.as_secs_f64() > 0.0 {
        (test_size as f64 / elapsed.as_secs_f64()) as u64
    } else {
        0
    };

    info!(bandwidth_bps, latency_us, test_size, "Link speed measured");

    Ok(SpeedTestResult {
        bandwidth_bps,
        latency_us,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn speed_test_result_clone() {
        let result = SpeedTestResult {
            bandwidth_bps: 1_000_000,
            latency_us: 500,
        };
        let cloned = result.clone();
        assert_eq!(cloned.bandwidth_bps, 1_000_000);
        assert_eq!(cloned.latency_us, 500);
    }
}
