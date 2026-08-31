#[derive(Debug, Clone, Copy, Default)]
struct TimeElement {
    last_update: i64,
    offset: f64,
    drift: f64,
    use_drift: bool,
}

#[derive(Debug, Clone)]
pub struct TimeFilter {
    last_update: i64,
    count: u32,
    offset: f64,
    drift: f64,
    offset_covariance: f64,
    offset_drift_covariance: f64,
    drift_covariance: f64,
    process_variance: f64,
    drift_process_variance: f64,
    forget_variance_factor: f64,
    current: TimeElement,
}

impl Default for TimeFilter {
    fn default() -> Self {
        Self {
            last_update: 0,
            count: 0,
            offset: 0.0,
            drift: 0.0,
            offset_covariance: f64::INFINITY,
            offset_drift_covariance: 0.0,
            drift_covariance: 0.0,
            process_variance: 0.0,
            drift_process_variance: 1e-22,
            forget_variance_factor: 4.0,
            current: TimeElement::default(),
        }
    }
}

impl TimeFilter {
    pub fn update(&mut self, measurement: i64, max_error: i64, time_added: i64) {
        const MAX_ERROR_SCALE: f64 = 0.5;
        const ADAPTIVE_FORGETTING_CUTOFF: f64 = 3.0;
        const DRIFT_SIGNIFICANCE_THRESHOLD_SQUARED: f64 = 4.0;

        if time_added <= self.last_update {
            return;
        }

        let dt = (time_added - self.last_update) as f64;
        self.last_update = time_added;
        let update_std_dev = max_error.max(1) as f64 * MAX_ERROR_SCALE;
        let measurement_variance = update_std_dev * update_std_dev;

        if self.count == 0 {
            self.count = 1;
            self.offset = measurement as f64;
            self.offset_covariance = measurement_variance;
            self.current = TimeElement {
                last_update: self.last_update,
                offset: self.offset,
                drift: 0.0,
                use_drift: false,
            };
            return;
        }

        if self.count == 1 {
            self.count = 2;
            self.drift = (measurement as f64 - self.offset) / dt;
            self.offset = measurement as f64;
            self.drift_covariance = (self.offset_covariance + measurement_variance) / (dt * dt);
            self.offset_covariance = measurement_variance;
            self.current = TimeElement {
                last_update: self.last_update,
                offset: self.offset,
                drift: self.drift,
                use_drift: false,
            };
            return;
        }

        let predicted_offset = self.offset + self.drift * dt;
        let dt2 = dt * dt;
        let mut new_drift_covariance = self.drift_covariance + dt * self.drift_process_variance;
        let mut new_offset_drift_covariance =
            self.offset_drift_covariance + self.drift_covariance * dt;
        let mut new_offset_covariance = self.offset_covariance
            + 2.0 * self.offset_drift_covariance * dt
            + self.drift_covariance * dt2
            + dt * self.process_variance;

        let residual = measurement as f64 - predicted_offset;
        if self.count < 100 {
            self.count += 1;
        } else if residual.abs() > max_error.max(1) as f64 * ADAPTIVE_FORGETTING_CUTOFF {
            new_drift_covariance *= self.forget_variance_factor;
            new_offset_drift_covariance *= self.forget_variance_factor;
            new_offset_covariance *= self.forget_variance_factor;
        }

        let uncertainty = 1.0 / (new_offset_covariance + measurement_variance);
        let offset_gain = new_offset_covariance * uncertainty;
        let drift_gain = new_offset_drift_covariance * uncertainty;

        self.offset = predicted_offset + offset_gain * residual;
        self.drift += drift_gain * residual;
        self.drift_covariance = new_drift_covariance - drift_gain * new_offset_drift_covariance;
        self.offset_drift_covariance =
            new_offset_drift_covariance - drift_gain * new_offset_covariance;
        self.offset_covariance = new_offset_covariance - offset_gain * new_offset_covariance;

        let use_drift =
            self.drift * self.drift > DRIFT_SIGNIFICANCE_THRESHOLD_SQUARED * self.drift_covariance;
        self.current = TimeElement {
            last_update: self.last_update,
            offset: self.offset,
            drift: self.drift,
            use_drift,
        };
    }

    pub fn compute_client_time(&self, server_time: i64) -> i64 {
        let e = self.current;
        let drift = if e.use_drift { e.drift } else { 0.0 };
        ((server_time as f64 - e.offset + drift * e.last_update as f64) / (1.0 + drift)).round()
            as i64
    }

    pub fn has_estimate(&self) -> bool {
        self.count >= 1 && self.offset_covariance.is_finite()
    }

    pub fn synchronized(&self) -> bool {
        self.count >= 2 && self.offset_covariance.is_finite()
    }
}
