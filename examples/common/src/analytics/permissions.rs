pub enum AnalyticsPermission {
    ReadSignups,
}

impl AnalyticsPermission {
    pub const fn name(self) -> &'static str {
        match self {
            Self::ReadSignups => "analytics.signups.read",
        }
    }
}
