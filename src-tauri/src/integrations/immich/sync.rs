use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant, UNIX_EPOCH};
use tauri::{AppHandle, Emitter};

use super::client::{Asset, ImmichClient, MetadataEntry, is_asset_id};
use super::{Session, current_session, registry};
use crate::decode::formats::{is_supported_image_file, is_video_file};

const EDITS_KEY: &str = "rapidraw";
const STATE_FILE: &str = ".immich-sync.json";
const INTERVAL: Duration = Duration::from_secs(5);

#[derive(Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
struct SyncState {
    local_modified_ms: Option<u64>,
    local_hash: Option<String>,
    remote_updated_at: Option<String>,
    rated_asset_id: Option<String>,
    remote_rating: Option<u8>,
    edits_rating: Option<u8>,
    shared_by_others: bool,
}

#[derive(Debug, Clone)]
pub struct RemoteRating {
    asset_id: String,
    listed: u8,
    original: u8,
}

impl RemoteRating {
    pub fn new(listed: &Asset, original: &Asset) -> Option<Self> {
        Some(Self {
            asset_id: listed.id.clone(),
            listed: listed.rating()?,
            original: original.rating()?,
        })
    }

    fn first_seen(&self) -> Option<u8> {
        [self.listed, self.original].into_iter().find(|r| *r > 0)
    }
}

#[derive(Serialize, Clone, Copy, PartialEq, Default)]
#[serde(rename_all = "camelCase")]
pub struct SyncStatus {
    pub offline: bool,
    pub pending: usize,
}

static STATUS: LazyLock<Mutex<SyncStatus>> = LazyLock::new(Default::default);
static SENT: LazyLock<Mutex<HashMap<PathBuf, Instant>>> = LazyLock::new(Default::default);
static WAKE: tokio::sync::Notify = tokio::sync::Notify::const_new();

pub fn status() -> SyncStatus {
    *STATUS.lock().unwrap()
}

pub fn wake() {
    WAKE.notify_one();
}

pub fn mark_offline(app_handle: &AppHandle) {
    let pending = status().pending;
    report(
        app_handle,
        SyncStatus {
            offline: true,
            pending,
        },
    );
}

fn report(app_handle: &AppHandle, status: SyncStatus) {
    let changed = {
        let mut current = STATUS.lock().unwrap();
        let changed = *current != status;
        *current = status;
        changed
    };
    if changed {
        let _ = app_handle.emit("immich-sync", status);
    }
}

fn sidecar_of(source: &Path) -> PathBuf {
    crate::metadata::sidecar::get_primary_sidecar_path(source)
}

fn state_file(source: &Path) -> PathBuf {
    source.with_file_name(STATE_FILE)
}

fn load_state(source: &Path) -> SyncState {
    fs::read_to_string(state_file(source))
        .ok()
        .and_then(|content| serde_json::from_str(&content).ok())
        .unwrap_or_default()
}

fn save_state(source: &Path, state: &SyncState) {
    if let Ok(json) = serde_json::to_string(state) {
        let _ = fs::write(state_file(source), json);
    }
}

fn modified_ms(path: &Path) -> Option<u64> {
    let modified = fs::metadata(path).ok()?.modified().ok()?;
    Some(modified.duration_since(UNIX_EPOCH).ok()?.as_millis() as u64)
}

fn read_sidecar(source: &Path) -> Option<Value> {
    serde_json::from_str(&fs::read_to_string(sidecar_of(source)).ok()?).ok()
}

fn shared(mut value: Value) -> Value {
    if let Some(map) = value.as_object_mut() {
        map.remove("exif");
    }
    value
}

fn rating_of(value: &Value) -> u8 {
    value
        .get("rating")
        .and_then(Value::as_u64)
        .unwrap_or(0)
        .min(5) as u8
}

fn with_rating(mut value: Value, rating: u8) -> Value {
    if let Some(map) = value.as_object_mut() {
        map.insert("rating".to_string(), json!(rating));
    }
    value
}

fn sent_since(source: &Path, asked: Instant) -> bool {
    SENT.lock()
        .unwrap()
        .get(source)
        .is_some_and(|at| *at >= asked)
}

fn fingerprint(value: &Value) -> String {
    blake3::hash(value.to_string().as_bytes())
        .to_hex()
        .to_string()
}

fn is_empty(value: Option<&Value>) -> bool {
    value.is_none_or(|v| {
        v.is_null()
            || v.as_u64() == Some(0)
            || v.as_array().is_some_and(|a| a.is_empty())
            || v.as_object().is_some_and(|o| o.is_empty())
    })
}

fn is_blank(value: &Value) -> bool {
    ["adjustments", "rating", "flag", "tags"]
        .iter()
        .all(|key| is_empty(value.get(key)))
}

fn remember(
    source: &Path,
    modified: Option<u64>,
    local: &Value,
    remote_updated_at: Option<String>,
) {
    let mut state = load_state(source);
    state.local_modified_ms = modified;
    state.local_hash = Some(fingerprint(local));
    if remote_updated_at.is_some() {
        state.remote_updated_at = remote_updated_at;
    }
    save_state(source, &state);
}

fn remember_rating(source: &Path, asset_id: &str, rating: Option<u8>) {
    let mut state = load_state(source);
    if state.rated_asset_id.as_deref() != Some(asset_id) || state.remote_rating != rating {
        state.rated_asset_id = Some(asset_id.to_string());
        state.remote_rating = rating;
        save_state(source, &state);
    }
}

fn remember_edits_rating(source: &Path, rating: u8) {
    let mut state = load_state(source);
    state.edits_rating = Some(rating);
    save_state(source, &state);
}

fn local_changes(source: &Path, state: &SyncState) -> Option<Value> {
    let modified = modified_ms(&sidecar_of(source));
    if state.local_modified_ms == modified {
        return None;
    }
    let local = match modified {
        Some(_) => shared(read_sidecar(source)?),
        None => json!({}),
    };
    let unchanged = state.local_hash.as_deref() == Some(fingerprint(&local).as_str());
    let never_edited = state.local_hash.is_none() && is_blank(&local);
    if unchanged || never_edited {
        remember(source, modified, &local, None);
        return None;
    }
    Some(local)
}

fn write_sidecar(source: &Path, value: &Value) -> Result<(), String> {
    let mut value = value.clone();
    if let (Some(map), Some(exif)) = (
        value.as_object_mut(),
        read_sidecar(source).and_then(|old| old.get("exif").cloned()),
    ) {
        map.insert("exif".to_string(), exif);
    }
    let json = serde_json::to_string_pretty(&value).map_err(|e| e.to_string())?;
    let _layout = crate::metadata::sidecar::SIDECAR_LAYOUT_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    crate::library::file_ops::write_file_atomic(&sidecar_of(source), json.as_bytes())
        .map_err(|e| e.to_string())
}

fn keep_as_virtual_copy(
    app_handle: &AppHandle,
    source: &Path,
    value: &Value,
) -> Result<(), String> {
    if is_video_file(source) {
        return Ok(());
    }
    let file_name = write_virtual_copy(source, value)?;
    let _ = app_handle.emit(
        "immich-edits-conflict",
        json!({ "path": source, "fileName": file_name }),
    );
    Ok(())
}

fn write_virtual_copy(source: &Path, value: &Value) -> Result<String, String> {
    let file_name = source
        .file_name()
        .ok_or("Invalid file name")?
        .to_string_lossy()
        .into_owned();
    let copy_id: String = uuid::Uuid::new_v4()
        .simple()
        .to_string()
        .chars()
        .take(6)
        .collect();
    let json = serde_json::to_string_pretty(value).map_err(|e| e.to_string())?;
    {
        let _layout = crate::metadata::sidecar::SIDECAR_LAYOUT_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        crate::library::file_ops::write_file_atomic(
            &source.with_file_name(format!("{file_name}.{copy_id}.rrdata")),
            json.as_bytes(),
        )
        .map_err(|e| e.to_string())?;
    }
    Ok(file_name)
}

fn resolve_rating(
    state: &SyncState,
    remote: &RemoteRating,
    edits_rating: Option<u8>,
    current: u8,
) -> u8 {
    let previous = state
        .remote_rating
        .filter(|_| state.rated_asset_id.as_deref() == Some(remote.asset_id.as_str()));
    match previous {
        Some(previous) if previous != remote.listed => remote.listed,
        Some(_) => edits_rating
            .filter(|rating| state.edits_rating.is_some_and(|last| last != *rating))
            .unwrap_or(current),
        None if state.rated_asset_id.is_none() && current > 0 => edits_rating.unwrap_or(current),
        None => remote.first_seen().or(edits_rating).unwrap_or(current),
    }
}

async fn fetch_rating(
    client: &ImmichClient,
    asset_id: &str,
    source: &Path,
) -> Result<Option<RemoteRating>, String> {
    let original = client.asset(asset_id).await?;
    match registry::get(source).map(|entry| entry.listed_asset_id) {
        Some(listed) if listed != asset_id => {
            Ok(RemoteRating::new(&client.asset(&listed).await?, &original))
        }
        _ => Ok(RemoteRating::new(&original, &original)),
    }
}

fn is_tracked(source: &Path) -> bool {
    source.exists() || sidecar_of(source).exists() || state_file(source).exists()
}

fn apply_rating(source: &Path, remote: &RemoteRating) -> Result<Option<u8>, String> {
    if let Some(parent) = source.parent() {
        fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    if let Some(local) = local_changes(source, &load_state(source)) {
        let state = load_state(source);
        if state.rated_asset_id.as_deref() != Some(remote.asset_id.as_str()) {
            let unsent = state
                .remote_rating
                .filter(|rating| *rating != rating_of(&local));
            remember_rating(source, &remote.asset_id, unsent);
        }
        return Ok(None);
    }
    let sidecar = sidecar_of(source);
    let local = if sidecar.exists() {
        shared(read_sidecar(source).ok_or("The sidecar cannot be read")?)
    } else {
        json!({})
    };
    let current = rating_of(&local);
    let rating = resolve_rating(&load_state(source), remote, None, current);
    if rating != current {
        let updated = with_rating(local, rating);
        write_sidecar(source, &updated)?;
        remember(source, modified_ms(&sidecar), &updated, None);
    }
    remember_rating(source, &remote.asset_id, Some(remote.listed));
    Ok((rating != current).then_some(rating))
}

pub fn listed_rating(source: &Path, remote: &RemoteRating, asked: Instant) -> u8 {
    if !is_tracked(source) {
        return remote.first_seen().unwrap_or(0);
    }
    let _guard = crate::metadata::sidecar::lock_sidecar(&sidecar_of(source));
    if !sent_since(source, asked)
        && let Err(e) = apply_rating(source, remote)
    {
        log::warn!("Could not apply the rating of {}: {e}", source.display());
    }
    read_sidecar(source).as_ref().map_or(0, rating_of)
}

pub fn seed_rating(source: &Path) {
    let Some(remote) = registry::get(source).and_then(|entry| entry.rating) else {
        return;
    };
    let _guard = crate::metadata::sidecar::lock_sidecar(&sidecar_of(source));
    if sidecar_of(source).exists() || state_file(source).exists() {
        return;
    }
    if let Err(e) = apply_rating(source, &remote) {
        log::warn!("Could not apply the rating of {}: {e}", source.display());
    }
    let mut state = load_state(source);
    state.local_modified_ms = Some(0);
    save_state(source, &state);
}

pub async fn send_rating(client: &ImmichClient, source: &Path, asset_id: &str) {
    let rating = read_sidecar(source).as_ref().map_or(0, rating_of);
    if rating > 0
        && let Err(e) = client.set_rating(&[asset_id.to_string()], rating).await
    {
        log::warn!("Could not set the rating of the export {asset_id}: {e}");
    }
}

fn merge_metadata(state: &SyncState, local: &Value, remote: &Value) -> Option<Value> {
    let rating = rating_of(local);
    let only_rated = state.local_hash.as_deref().is_some_and(|hash| {
        (0..=5).any(|rating| fingerprint(&with_rating(local.clone(), rating)) == hash)
    });
    if only_rated {
        return Some(with_rating(remote.clone(), rating));
    }
    let edited = ["adjustments", "snapshots", "blobs"]
        .iter()
        .any(|key| !is_empty(local.get(key)));
    if edited || state.remote_updated_at.is_some() {
        return None;
    }
    let mut merged = remote.clone();
    let map = merged.as_object_mut()?;
    for (key, value) in local.as_object()? {
        if key == "version" || is_empty(Some(value)) {
            continue;
        }
        let replaceable = key == "rating" || key == "flag" || is_empty(map.get(key));
        if !replaceable && map.get(key) != Some(value) {
            return None;
        }
        map.insert(key.clone(), value.clone());
    }
    if rating == 0 && state.remote_rating.unwrap_or(0) > 0 {
        map.insert("rating".to_string(), json!(0));
    }
    Some(merged)
}

fn write_merged(source: &Path, merged: &Value, remote: &MetadataEntry) -> Result<(), String> {
    write_sidecar(source, merged)?;
    let mut state = load_state(source);
    state.local_modified_ms = None;
    state.local_hash = Some(String::new());
    state.remote_updated_at = Some(remote.updated_at.clone());
    state.edits_rating = Some(rating_of(&remote.value));
    save_state(source, &state);
    Ok(())
}

fn announce(app_handle: &AppHandle, source: &Path, rating: u8, edits_changed: bool) {
    if edits_changed {
        let app = app_handle.clone();
        let path = source.to_string_lossy().into_owned();
        tauri::async_runtime::spawn_blocking(move || {
            let settings = crate::app::settings::load_settings(app.clone()).unwrap_or_default();
            crate::library::thumbnails::regenerate_thumbnails(
                std::iter::once(path),
                &app,
                &settings,
                false,
            );
        });
    }
    let _ = app_handle.emit(
        "immich-edits-fetched",
        json!({
            "path": source,
            "rating": rating,
        }),
    );
}

pub async fn pull(
    app_handle: &AppHandle,
    client: &ImmichClient,
    asset_id: &str,
    source: &Path,
) -> Result<(), String> {
    let asked = Instant::now();
    let remote = client.metadata(asset_id, EDITS_KEY).await?;
    let rating = fetch_rating(client, asset_id, source)
        .await
        .unwrap_or_else(|e| {
            log::warn!("Could not read the rating of {}: {e}", source.display());
            None
        });
    if let Some((rating, edits_changed)) =
        apply_remote(app_handle, source, remote.as_ref(), rating.as_ref(), asked)?
    {
        announce(app_handle, source, rating, edits_changed);
    }
    Ok(())
}

fn apply_remote(
    app_handle: &AppHandle,
    source: &Path,
    remote: Option<&MetadataEntry>,
    remote_rating: Option<&RemoteRating>,
    asked: Instant,
) -> Result<Option<(u8, bool)>, String> {
    let _guard = crate::metadata::sidecar::lock_sidecar(&sidecar_of(source));
    if sent_since(source, asked) {
        return Ok(None);
    }
    let mut state = load_state(source);
    let Some(remote) =
        remote.filter(|r| state.remote_updated_at.as_deref() != Some(r.updated_at.as_str()))
    else {
        return match remote_rating {
            Some(rating) if is_tracked(source) || rating.first_seen().is_some() => {
                Ok(apply_rating(source, rating)?.map(|rating| (rating, false)))
            }
            _ => Ok(None),
        };
    };
    match local_changes(source, &state) {
        Some(local) if local != remote.value => {
            if let Some(merged) = merge_metadata(&state, &local, &remote.value) {
                write_merged(source, &merged, remote)?;
                return Ok(Some((rating_of(&merged), true)));
            }
            keep_as_virtual_copy(app_handle, source, &remote.value)?;
            state.remote_updated_at = Some(remote.updated_at.clone());
            state.edits_rating = Some(rating_of(&remote.value));
            save_state(source, &state);
            Ok(None)
        }
        _ => {
            if let Some(parent) = source.parent() {
                fs::create_dir_all(parent).map_err(|e| e.to_string())?;
            }
            let edits_rating = rating_of(&remote.value);
            let current = read_sidecar(source).as_ref().map_or(0, rating_of);
            let rating = remote_rating.map_or(edits_rating, |rating| {
                resolve_rating(&state, rating, Some(edits_rating), current)
            });
            let target = if rating == edits_rating {
                remote.value.clone()
            } else {
                with_rating(remote.value.clone(), rating)
            };
            write_sidecar(source, &target)?;
            remember(
                source,
                modified_ms(&sidecar_of(source)),
                &target,
                Some(remote.updated_at.clone()),
            );
            remember_edits_rating(source, edits_rating);
            if let Some(remote) = remote_rating {
                remember_rating(source, &remote.asset_id, Some(remote.listed));
            }
            Ok(Some((rating, true)))
        }
    }
}

pub async fn adopt_upload(
    app_handle: &AppHandle,
    client: &ImmichClient,
    asset_id: &str,
    target: &Path,
    local_sidecar: &Path,
    duplicate: bool,
) -> Result<(), String> {
    let local = fs::read_to_string(local_sidecar)
        .ok()
        .and_then(|content| serde_json::from_str::<Value>(&content).ok())
        .map(shared);
    let remote = if duplicate {
        client.metadata(asset_id, EDITS_KEY).await?
    } else {
        None
    };
    match (local, remote) {
        (Some(local), Some(remote))
            if !is_blank(&remote.value) && remote.value != local && !is_video_file(target) =>
        {
            let file_name = write_virtual_copy(target, &local)?;
            let _ = app_handle.emit(
                "immich-upload-kept-copy",
                json!({ "path": target, "fileName": file_name }),
            );
            pull(app_handle, client, asset_id, target).await
        }
        (Some(_), _) => {
            fs::copy(local_sidecar, sidecar_of(target)).map_err(|e| e.to_string())?;
            push(app_handle, client, asset_id, target).await.map(|_| ())
        }
        (None, _) => pull(app_handle, client, asset_id, target).await,
    }
}

pub async fn push(
    app_handle: &AppHandle,
    client: &ImmichClient,
    asset_id: &str,
    source: &Path,
) -> Result<bool, String> {
    let mut state = load_state(source);
    if state.shared_by_others {
        return Ok(false);
    }
    let modified = modified_ms(&sidecar_of(source));
    let Some(local) = local_changes(source, &state) else {
        return Ok(false);
    };
    let rating = rating_of(&local);
    let rating_changed = state.remote_rating.unwrap_or(0) != rating;

    if let Some(remote) = client.metadata(asset_id, EDITS_KEY).await?
        && state.remote_updated_at.as_deref() != Some(remote.updated_at.as_str())
    {
        if remote.value != local {
            let merged = {
                let _guard = crate::metadata::sidecar::lock_sidecar(&sidecar_of(source));
                if modified_ms(&sidecar_of(source)) != modified {
                    return Ok(false);
                }
                let merged = (!source.exists())
                    .then(|| merge_metadata(&state, &local, &remote.value))
                    .flatten();
                if let Some(merged) = &merged {
                    write_merged(source, merged, &remote)?;
                }
                merged
            };
            if let Some(merged) = merged {
                announce(app_handle, source, rating_of(&merged), true);
                wake();
                return Ok(false);
            }
            keep_as_virtual_copy(app_handle, source, &remote.value)?;
            state.remote_updated_at = Some(remote.updated_at);
            state.edits_rating = Some(rating_of(&remote.value));
            save_state(source, &state);
        } else if !rating_changed {
            remember(source, modified, &local, Some(remote.updated_at));
            remember_edits_rating(source, rating);
            return Ok(false);
        }
    }

    let listed_id = registry::get(source)
        .map(|entry| entry.listed_asset_id)
        .filter(|id| id != asset_id)
        .or(state.rated_asset_id)
        .unwrap_or_else(|| asset_id.to_string());
    let sent = async {
        if rating_changed {
            let mut ids = vec![asset_id.to_string()];
            if listed_id != asset_id {
                ids.push(listed_id.clone());
            }
            client.set_rating(&ids, rating).await?;
        }
        client.set_metadata(asset_id, EDITS_KEY, &local).await
    }
    .await;
    let updated_at = match sent {
        Ok(updated_at) => updated_at,
        Err(e) if client.owns(asset_id).await == Ok(false) => {
            log::info!("{} belongs to someone else: {e}", source.display());
            let mut state = load_state(source);
            state.shared_by_others = true;
            save_state(source, &state);
            let _ = app_handle.emit(
                "immich-edits-local",
                json!({
                    "path": source,
                    "fileName": source.file_name().map(|n| n.to_string_lossy()),
                }),
            );
            return Ok(false);
        }
        Err(e) => return Err(e),
    };
    let _guard = crate::metadata::sidecar::lock_sidecar(&sidecar_of(source));
    SENT.lock()
        .unwrap()
        .insert(source.to_path_buf(), Instant::now());
    remember(source, modified, &local, Some(updated_at));
    remember_edits_rating(source, rating);
    if rating_changed {
        remember_rating(source, &listed_id, Some(rating));
    }
    Ok(true)
}

fn unsent_edits(cache_dir: &Path) -> Vec<(String, PathBuf)> {
    let Ok(folders) = fs::read_dir(cache_dir) else {
        return Vec::new();
    };
    folders
        .flatten()
        .filter_map(|folder| {
            let asset_id = folder.file_name().to_str()?.to_string();
            if !is_asset_id(&asset_id) {
                return None;
            }
            let files: Vec<PathBuf> = fs::read_dir(folder.path())
                .ok()?
                .flatten()
                .map(|file| file.path())
                .collect();
            let source = files
                .iter()
                .find(|path| is_supported_image_file(path) || is_video_file(path))
                .cloned()
                .or_else(|| {
                    files.iter().find_map(|path| {
                        let name = path.file_name()?.to_str()?;
                        match crate::library::sidecars::parse_sidecar_name(name) {
                            Some((base, None)) => Some(folder.path().join(base)),
                            _ => None,
                        }
                    })
                })?;
            let state = load_state(&source);
            let changed = modified_ms(&sidecar_of(&source)) != state.local_modified_ms;
            (changed && !state.shared_by_others).then_some((asset_id, source))
        })
        .collect()
}

pub async fn send_unsent(app_handle: &AppHandle, session: &Session) {
    let cache_dir = session.cache_dir.clone();
    let unsent = tauri::async_runtime::spawn_blocking(move || unsent_edits(&cache_dir))
        .await
        .unwrap_or_default();
    let mut pending = unsent.len();
    let mut offline =
        unsent.is_empty() && status().offline && session.client.version_numbers().await.is_err();
    for (asset_id, source) in unsent {
        match push(app_handle, &session.client, &asset_id, &source).await {
            Ok(_) => pending -= 1,
            Err(e) => {
                log::warn!("Could not send edits of {}: {e}", source.display());
                if session.client.version_numbers().await.is_err() {
                    offline = true;
                    break;
                }
            }
        }
    }
    report(app_handle, SyncStatus { offline, pending });
}

pub fn start(app_handle: &AppHandle) {
    static STARTED: AtomicBool = AtomicBool::new(false);
    if STARTED.swap(true, Ordering::SeqCst) {
        return;
    }
    let app_handle = app_handle.clone();
    tauri::async_runtime::spawn(async move {
        loop {
            if tokio::time::timeout(INTERVAL, WAKE.notified())
                .await
                .is_ok()
            {
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            if let Some(session) = current_session() {
                send_unsent(&app_handle, &session).await;
            }
        }
    });
}
