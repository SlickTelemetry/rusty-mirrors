pub const STREAM_TOPICS: &[&str] = &[
    "Heartbeat",
    "CarData.z",
    "Position.z",
    "ExtrapolatedClock",
    "TopThree",
    "RcmSeries",
    "TimingStats",
    "TimingAppData",
    "WeatherData",
    "TrackStatus",
    "DriverList",
    "RaceControlMessages",
    "SessionInfo",
    "SessionData",
    "LapCount",
    "TimingData",
];

pub const STREAM_TIMEOUT: u64 = 60;
pub const BROADCAST_CHANNEL_CAPACITY: usize = 100;
pub const SHUTDOWN_SIGNAL_CHANNEL_CAPACITY: usize = 1;
pub const WS_SERVER_ADDR: &str = "127.0.0.1:9000";
pub const MAX_RECONNECT_ATTEMPTS: usize = 5;
