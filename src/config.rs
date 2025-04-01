pub const STREAM_TOPICS: &[&str] = &[
    "ArchiveStatus",
    "AudioStreams",
    "CarData.z",
    "ChampionshipPrediction",
    "ContentStreams",
    "CurrentTyres",
    "DriverList",
    "DriverRaceInfo",
    "DriverScore",
    "ExtrapolatedClock",
    "Heartbeat",
    "LapCount",
    "LapSeries",
    "PitLaneTimeCollection",
    "Position.z",
    "RaceControlMessages",
    "RcmSeries",
    "SessionData",
    "SessionInfo",
    "SessionStatus",
    "SPFeed",
    "TeamRadio",
    "TlaRcm",
    "TimingAppData",
    "TimingData",
    "TimingDataF1",
    "TimingStats",
    "TopThree",
    "TrackStatus",
    "TyreStintSeries",
    "WeatherData",
    "WeatherDataSeries",
];

pub const STREAM_TIMEOUT: u64 = 60;
pub const BROADCAST_CHANNEL_CAPACITY: usize = 100;
pub const SHUTDOWN_SIGNAL_CHANNEL_CAPACITY: usize = 1;
pub const WS_SERVER_ADDR: &str = "127.0.0.1:9000";
pub const MAX_RECONNECT_ATTEMPTS: usize = 5;
