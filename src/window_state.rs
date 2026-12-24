use serde::{Deserialize, Serialize};
use std::{
    fs,
    path::{Path, PathBuf},
    sync::Mutex,
};
use tauri::{
    AppHandle, Manager, PhysicalPosition, PhysicalSize, WebviewWindow, Window, WindowEvent,
};

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
struct Placement {
    x: i32,
    y: i32,
    width: u32,
    height: u32,
}

impl Placement {
    fn valid(&self) -> bool {
        self.width > 0 && self.height > 0
    }
}

pub struct WindowState {
    path: PathBuf,
    placement: Option<Placement>,
}

impl WindowState {
    pub fn open(data: &Path) -> Self {
        let path = data.join("window.json");
        let placement = fs::read(&path)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Placement>(&bytes).ok())
            .filter(Placement::valid);
        Self { path, placement }
    }

    pub fn restore(&self, window: &WebviewWindow) {
        let Some(placement) = self.placement else {
            return;
        };
        let _ = window.set_size(PhysicalSize::new(placement.width, placement.height));
        let monitors = window.available_monitors().map(|monitors| {
            monitors
                .iter()
                .map(|monitor| {
                    (
                        monitor.position().x,
                        monitor.position().y,
                        monitor.size().width,
                        monitor.size().height,
                    )
                })
                .collect::<Vec<_>>()
        });
        if monitors.is_ok_and(|monitors| visible(&placement, &monitors)) {
            let _ = window.set_position(PhysicalPosition::new(placement.x, placement.y));
        }
    }

    fn capture<W: WindowStateWindow>(&mut self, window: &W) {
        if window.is_maximized().unwrap_or(false) || window.is_minimized().unwrap_or(false) {
            return;
        }
        if let (Ok(position), Ok(size)) = (window.outer_position(), window.outer_size()) {
            let placement = Placement {
                x: position.x,
                y: position.y,
                width: size.width,
                height: size.height,
            };
            if placement.valid() {
                self.placement = Some(placement);
            }
        }
    }

    fn store(&self) -> Result<(), String> {
        let Some(placement) = self.placement else {
            return Ok(());
        };
        if let Some(parent) = self.path.parent() {
            fs::create_dir_all(parent).map_err(|err| err.to_string())?;
        }
        let bytes = serde_json::to_vec_pretty(&placement).map_err(|err| err.to_string())?;
        fs::write(&self.path, bytes).map_err(|err| err.to_string())
    }
}

trait WindowStateWindow {
    fn is_maximized(&self) -> tauri::Result<bool>;
    fn is_minimized(&self) -> tauri::Result<bool>;
    fn outer_position(&self) -> tauri::Result<PhysicalPosition<i32>>;
    fn outer_size(&self) -> tauri::Result<PhysicalSize<u32>>;
}

impl WindowStateWindow for Window {
    fn is_maximized(&self) -> tauri::Result<bool> {
        Window::is_maximized(self)
    }
    fn is_minimized(&self) -> tauri::Result<bool> {
        Window::is_minimized(self)
    }
    fn outer_position(&self) -> tauri::Result<PhysicalPosition<i32>> {
        Window::outer_position(self)
    }
    fn outer_size(&self) -> tauri::Result<PhysicalSize<u32>> {
        Window::outer_size(self)
    }
}

impl WindowStateWindow for WebviewWindow {
    fn is_maximized(&self) -> tauri::Result<bool> {
        WebviewWindow::is_maximized(self)
    }
    fn is_minimized(&self) -> tauri::Result<bool> {
        WebviewWindow::is_minimized(self)
    }
    fn outer_position(&self) -> tauri::Result<PhysicalPosition<i32>> {
        WebviewWindow::outer_position(self)
    }
    fn outer_size(&self) -> tauri::Result<PhysicalSize<u32>> {
        WebviewWindow::outer_size(self)
    }
}

fn visible(placement: &Placement, monitors: &[(i32, i32, u32, u32)]) -> bool {
    let left = i64::from(placement.x);
    let top = i64::from(placement.y);
    let right = left + i64::from(placement.width);
    let bottom = top + i64::from(placement.height);
    monitors.iter().any(|(x, y, width, height)| {
        let monitor_left = i64::from(*x);
        let monitor_top = i64::from(*y);
        let monitor_right = monitor_left + i64::from(*width);
        let monitor_bottom = monitor_top + i64::from(*height);
        let width = (right.min(monitor_right) - left.max(monitor_left)).max(0);
        let height = (bottom.min(monitor_bottom) - top.max(monitor_top)).max(0);
        width >= 32 && height >= 32
    })
}

fn save(window: &Window) {
    let state = window.state::<Mutex<WindowState>>();
    let mut state = state.lock().unwrap();
    state.capture(window);
    if let Err(err) = state.store() {
        eprintln!("保存窗口位置失败：{err}");
    }
}

pub fn save_main(app: &AppHandle) {
    let state = app.state::<Mutex<WindowState>>();
    let mut state = state.lock().unwrap();
    if let Some(window) = app.get_webview_window("main") {
        state.capture(&window);
    }
    if let Err(err) = state.store() {
        eprintln!("保存窗口位置失败：{err}");
    };
}

pub fn handle_event(window: &Window, event: &WindowEvent) {
    match event {
        WindowEvent::Moved(_) | WindowEvent::Resized(_) => {
            let state = window.state::<Mutex<WindowState>>();
            let mut state = state.lock().unwrap();
            state.capture(window);
            if let Err(err) = state.store() {
                eprintln!("保存窗口位置失败：{err}");
            }
        }
        WindowEvent::CloseRequested { .. } => save(window),
        _ => (),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn placement_survives_reopening() {
        let temp = tempfile::tempdir().unwrap();
        let expected = Placement {
            x: -120,
            y: 80,
            width: 1200,
            height: 860,
        };
        let state = WindowState::open(temp.path());
        let mut state = state;
        state.placement = Some(expected);
        state.store().unwrap();
        assert_eq!(WindowState::open(temp.path()).placement, Some(expected));
    }

    #[test]
    fn invalid_files_and_empty_sizes_use_defaults() {
        let temp = tempfile::tempdir().unwrap();
        fs::write(temp.path().join("window.json"), "not json").unwrap();
        assert_eq!(WindowState::open(temp.path()).placement, None);
        fs::write(
            temp.path().join("window.json"),
            r#"{"x":0,"y":0,"width":0,"height":600}"#,
        )
        .unwrap();
        assert_eq!(WindowState::open(temp.path()).placement, None);
    }

    #[test]
    fn position_must_overlap_a_current_monitor() {
        let placement = Placement {
            x: -1800,
            y: 100,
            width: 1000,
            height: 700,
        };
        let monitors = [(-1920, 0, 1920, 1080), (0, 0, 2560, 1440)];
        assert!(visible(&placement, &monitors));
        assert!(!visible(&placement, &monitors[1..]));
        assert!(!visible(
            &Placement {
                x: 5000,
                ..placement
            },
            &monitors
        ));
    }
}
