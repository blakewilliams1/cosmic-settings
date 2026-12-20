use futures::StreamExt;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, watch};
use zbus::OwnedObjectPath;
use zbus::{Connection, proxy};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EnrollResult {
    Completed,
    Cancelled,
    TimedOut,
    Failed(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EnrollProgress {
    pub stage: u32,
    pub stages_total: u32,
}

#[derive(Debug)]
pub struct FingerprintError(String);

impl FingerprintError {
    fn new(error: impl fmt::Display) -> Self {
        Self(error.to_string())
    }

    fn enrollment_in_progress() -> Self {
        Self("A fingerprint enrollment is already in progress".to_string())
    }
}

impl fmt::Display for FingerprintError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for FingerprintError {}

#[proxy(
    interface = "net.reactivated.Fprint.Manager",
    default_service = "net.reactivated.Fprint",
    default_path = "/net/reactivated/Fprint/Manager"
)]
trait FprintManager {
    fn get_default_device(&self) -> zbus::Result<OwnedObjectPath>;
    fn get_devices(&self) -> zbus::Result<Vec<OwnedObjectPath>>;
}

#[proxy(
    interface = "net.reactivated.Fprint.Device",
    default_service = "net.reactivated.Fprint"
)]
trait FprintDevice {
    fn claim(&self, username: &str) -> zbus::Result<()>;
    fn release(&self) -> zbus::Result<()>;
    fn list_enrolled_fingers(&self, username: &str) -> zbus::Result<Vec<String>>;
    fn enroll_start(&self, finger_name: &str) -> zbus::Result<()>;
    fn enroll_stop(&self) -> zbus::Result<()>;
    fn delete_enrolled_finger(&self, finger_name: &str) -> zbus::Result<()>;

    #[zbus(property)]
    fn num_enroll_stages(&self) -> zbus::Result<i32>;

    #[zbus(signal)]
    fn enroll_status(&self, result: String, done: bool) -> zbus::Result<()>;
}

struct EnrollControl {
    cancel: watch::Sender<bool>,
    finished: watch::Receiver<bool>,
}

#[derive(Clone)]
pub struct FingerprintClient {
    // connection: Connection,
    //device_path: OwnedObjectPath,
    enrollment: Arc<Mutex<Option<EnrollControl>>>,
}

impl FingerprintClient {
    pub fn new() -> Self {
        //   zbus::block_on(async {
        // let connection = match Connection::system().await {
        //     Ok(c) => c,
        //     Err(e) => {
        //         tracing::error!("zbus connection failed: {e}");
        //         return Err(FingerprintError::new(e));
        //     }
        // };

        // let device_path = get_default_reader(&connection).await?;

        Self {
            //    connection,
            //    device_path,
            enrollment: Arc::new(Mutex::new(None)),
        }
        //})
    }

    // TODO: Make this class hold reference to the default fingerprint reader if one exists
    // and update it as devices are connected/disconnected from the system. This method should just return a bool about if the class member is Some.
    pub async fn has_fprint_scanner(&self) -> Result<bool, FingerprintError> {
        let connection = Connection::system().await.map_err(FingerprintError::new)?;
        let manager = FprintManagerProxy::new(&connection)
            .await
            .map_err(FingerprintError::new)?;
        let devices = manager.get_devices().await.map_err(FingerprintError::new)?;
        Ok(!devices.is_empty())
    }

    pub async fn list_fingerprints(&self, username: &str) -> Result<Vec<String>, FingerprintError> {
        let connection = Connection::system().await.map_err(FingerprintError::new)?;
        let device = get_default_device_proxy(&connection).await?;

        device
            .list_enrolled_fingers(username)
            .await
            .map_err(FingerprintError::new)
    }

    pub async fn delete_fingerprint(
        &self,
        username: &str,
        fingerprint_id: &str,
    ) -> Result<(), FingerprintError> {
        let connection = Connection::system().await.map_err(FingerprintError::new)?;
        let device = get_default_device_proxy(&connection).await?;
        device
            .claim(username)
            .await
            .map_err(FingerprintError::new)?;

        let delete_result = device
            .delete_enrolled_finger(fingerprint_id)
            .await
            .map_err(FingerprintError::new);
        let release_result = device.release().await.map_err(FingerprintError::new);

        // match (delete_result, release_result) {
        //     (Ok(()), Ok(())) => Ok(()),
        //     (Err(error), Ok(())) | (Ok(()), Err(error)) => Err(error),
        //     (Err(delete_error), Err(release_error)) => Err(FingerprintError::new(format!(
        //         "{delete_error}; failed to release fingerprint device: {release_error}"
        //     ))),
        // }
        delete_result
    }

    pub async fn start_enroll(
        &self,
        username: impl Into<String>,
        finger_name: impl Into<String>,
        timeout_ms: u64,
        result_callback: impl FnOnce(EnrollResult) + Send + 'static,
        mut progress_callback: impl FnMut(EnrollProgress) + Send + 'static,
    ) -> Result<(), FingerprintError> {
        let mut enrollment = self.enrollment.lock().await;
        if enrollment.is_some() {
            return Err(FingerprintError::enrollment_in_progress());
        }

        let (cancel_sender, cancel_receiver) = watch::channel(false);
        let (finished_sender, finished_receiver) = watch::channel(false);
        *enrollment = Some(EnrollControl {
            cancel: cancel_sender,
            finished: finished_receiver,
        });
        drop(enrollment);

        let connection = Connection::system().await.map_err(FingerprintError::new)?;
        let enrollment = Arc::clone(&self.enrollment);
        let username = username.into();
        let finger_name = finger_name.into();

        tokio::spawn(async move {
            let result = run_enrollment(
                &connection,
                username,
                finger_name,
                Duration::from_millis(timeout_ms),
                cancel_receiver,
                &mut progress_callback,
            )
            .await;

            result_callback(result);

            let mut active_enrollment = enrollment.lock().await;
            active_enrollment.take();
            finished_sender.send_replace(true);
        });

        Ok(())
    }

    pub async fn cancel_ongoing_enroll(&self) -> Result<(), FingerprintError> {
        let control = {
            let enrollment = self.enrollment.lock().await;
            enrollment
                .as_ref()
                .map(|control| (control.cancel.clone(), control.finished.clone()))
        };

        let Some((cancel, mut finished)) = control else {
            return Ok(());
        };

        cancel.send_replace(true);
        while !*finished.borrow_and_update() {
            finished.changed().await.map_err(|error| {
                FingerprintError::new(format!(
                    "Fingerprint enrollment ended before cancellation completed: {error}"
                ))
            })?;
        }
        Ok(())
    }
}

// Private helper methods below to support the public methods on FingerprintClient

async fn get_default_device_proxy(
    connection: &Connection,
) -> Result<FprintDeviceProxy<'static>, FingerprintError> {
    let manager = FprintManagerProxy::new(&connection)
        .await
        .map_err(FingerprintError::new)?;

    let device_path = manager
        .get_default_device()
        .await
        .map_err(FingerprintError::new)?;

    FprintDeviceProxy::builder(&connection)
        .path(device_path)
        .build()
        .await
        .map_err(FingerprintError::new)
}

async fn run_enrollment(
    connection: &Connection,
    username: String,
    finger_name: String,
    timeout: Duration,
    mut cancel: watch::Receiver<bool>,
    progress_callback: &mut impl FnMut(EnrollProgress),
) -> EnrollResult {
    let device = match get_default_device_proxy(connection).await {
        Ok(device) => device,
        Err(error) => return EnrollResult::Failed(error.to_string()),
    };

    if *cancel.borrow() {
        return EnrollResult::Cancelled;
    }

    if let Err(error) = device.claim(&username).await {
        return EnrollResult::Failed(error.to_string());
    }

    let mut enroll_start_attempted = false;
    let operation: Result<EnrollResult, String> = async {
        let stages_total = device
            .num_enroll_stages()
            .await
            .map_err(|error| format!("Failed to get fingerprint enrollment stages: {error}"))?;
        let stages_total = u32::try_from(stages_total)
            .ok()
            .filter(|stages| *stages > 0)
            .ok_or_else(|| "Fingerprint device reported an invalid stage count".to_string())?;
        let mut status_stream = device
            .receive_enroll_status()
            .await
            .map_err(|error| format!("Failed to subscribe to enrollment status: {error}"))?;

        if *cancel.borrow() {
            return Ok(EnrollResult::Cancelled);
        }

        enroll_start_attempted = true;
        device
            .enroll_start(&finger_name)
            .await
            .map_err(|error| format!("Failed to start fingerprint enrollment: {error}"))?;

        let mut stage = 0;
        loop {
            let signal = tokio::select! {
                changed = cancel.changed() => {
                    if changed.is_err() || *cancel.borrow() {
                        return Ok(EnrollResult::Cancelled);
                    }
                    continue;
                }
                timed = tokio::time::timeout(timeout, status_stream.next()) => {
                    match timed {
                        Err(_) => return Ok(EnrollResult::TimedOut),
                        Ok(None) => {
                            return Err("Fingerprint enrollment status stream ended unexpectedly".to_string());
                        }
                        Ok(Some(signal)) => signal,
                    }
                }
            };

            let args = match signal.args() {
                Ok(args) => args,
                Err(error) => {
                    return Err(format!("Failed to read fingerprint enrollment status: {error}"));
                }
            };

            match args.result.as_str() {
                "enroll-stage-passed" => {
                    stage += 1;
                    progress_callback(EnrollProgress {
                        stage,
                        stages_total,
                    });
                    if args.done {
                        return Ok(EnrollResult::Completed);
                    }
                }
                "enroll-completed" => return Ok(EnrollResult::Completed),
                "enroll-retry-scan"
                | "enroll-swipe-too-short"
                | "enroll-too-fast"
                | "enroll-finger-not-centered"
                | "enroll-remove-and-retry" => {
                    if args.done {
                        return Ok(EnrollResult::Failed(args.result.clone()));
                    }
                }
                other => return Ok(EnrollResult::Failed(other.to_string())),
            }
        }
    }
    .await;

    let mut result = match operation {
        Ok(result) => result,
        Err(error) => EnrollResult::Failed(error),
    };

    if enroll_start_attempted {
        if let Err(error) = device.enroll_stop().await {
            result = cleanup_failure(
                result,
                format!("Failed to stop fingerprint enrollment: {error}"),
            );
        }
    }
    if let Err(error) = device.release().await {
        result = cleanup_failure(
            result,
            format!("Failed to release fingerprint device: {error}"),
        );
    }

    result
}

fn cleanup_failure(result: EnrollResult, cleanup_error: String) -> EnrollResult {
    match result {
        EnrollResult::Failed(error) => EnrollResult::Failed(format!("{error}; {cleanup_error}")),
        _ => EnrollResult::Failed(cleanup_error),
    }
}
