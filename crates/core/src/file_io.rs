use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

#[cfg(any(unix, windows))]
pub fn write_at_pos(file: &File, mut offset: u64, mut data: &[u8]) -> Result<(), String> {
    #[cfg(unix)]
    use std::os::unix::fs::FileExt;
    #[cfg(windows)]
    use std::os::windows::fs::FileExt;
    while !data.is_empty() {
        #[cfg(unix)]
        let result = file.write_at(data, offset);
        #[cfg(windows)]
        let result = file.seek_write(data, offset);
        match result {
            Ok(0) => return Err("暂存文件位置写入返回 0 字节".into()),
            Ok(count) => {
                offset += count as u64;
                data = &data[count..];
            }
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(format!("写入暂存文件失败：{err}")),
        }
    }
    Ok(())
}

#[cfg(not(any(unix, windows)))]
pub fn write_at_pos(mut file: &File, offset: u64, data: &[u8]) -> Result<(), String> {
    use std::io::{Seek, SeekFrom};
    use std::sync::Mutex;
    static SEEK_LOCK: Mutex<()> = Mutex::new(());
    let _guard = SEEK_LOCK.lock().unwrap_or_else(|err| err.into_inner());
    file.seek(SeekFrom::Start(offset)).map_err(|err| format!("定位暂存文件失败：{err}"))?;
    file.write_all(data).map_err(|err| format!("写入暂存文件失败：{err}"))
}

#[cfg(unix)]
pub fn read_at_pos(file: &File, offset: u64, data: &mut [u8]) -> Result<(), String> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(data, offset).map_err(|err| err.to_string())
}

#[cfg(windows)]
pub fn read_at_pos(file: &File, mut offset: u64, mut data: &mut [u8]) -> Result<(), String> {
    use std::os::windows::fs::FileExt;
    while !data.is_empty() {
        match file.seek_read(data, offset) {
            Ok(0) => return Err("基础文件提前结束".into()),
            Ok(count) => {
                offset += count as u64;
                data = &mut data[count..];
            }
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err.to_string()),
        }
    }
    Ok(())
}

#[cfg(not(any(unix, windows)))]
pub fn read_at_pos(mut file: &File, offset: u64, data: &mut [u8]) -> Result<(), String> {
    use std::io::{Seek, SeekFrom};
    static SEEK_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _guard = SEEK_LOCK.lock().unwrap_or_else(|err| err.into_inner());
    file.seek(SeekFrom::Start(offset)).map_err(|err| err.to_string())?;
    file.read_exact(data).map_err(|err| err.to_string())
}

fn buffered_copy(src: &File, dst: &File, len: u64) -> Result<(), String> {
    let mut reader = src;
    let mut writer = dst;
    let mut remaining = len;
    let mut buf = vec![0u8; 4 * 1024 * 1024];
    while remaining > 0 {
        let want = remaining.min(buf.len() as u64) as usize;
        let n = reader.read(&mut buf[..want]).map_err(|err| format!("读取源文件失败：{err}"))?;
        if n == 0 {
            return Err("复制过程中源文件提前结束".into());
        }
        writer.write_all(&buf[..n]).map_err(|err| format!("写入克隆文件失败：{err}"))?;
        remaining -= n as u64;
    }
    Ok(())
}

/// Creates an independent-inode copy of `src` at `dst` using copy-on-write clone
/// (macOS `clonefile` / Linux `FICLONE`) when supported, falling back to a large
/// buffered copy via a temporary file + atomic rename. Never uses hard links so
/// setting mtime or replacing the destination never mutates the basis file.
#[cfg(target_os = "macos")]
fn try_cow_clone(src: &Path, tmp: &Path) -> bool {
    let mut c_src = src.as_os_str().as_encoded_bytes().to_vec();
    c_src.push(0);
    let mut c_dst = tmp.as_os_str().as_encoded_bytes().to_vec();
    c_dst.push(0);
    let rc = unsafe { libc::clonefile(c_src.as_ptr() as *const libc::c_char, c_dst.as_ptr() as *const libc::c_char, 0) };
    rc == 0
}

#[cfg(target_os = "linux")]
fn try_cow_clone(src: &Path, tmp: &Path) -> bool {
    use std::os::fd::AsRawFd;
    let dst_file = match OpenOptions::new().read(true).write(true).create_new(true).open(tmp) {
        Ok(f) => f,
        Err(_) => return false,
    };
    let Ok(src_file) = File::open(src) else { return false };
    let rc = unsafe { libc::ioctl(dst_file.as_raw_fd(), libc::FICLONE, src_file.as_raw_fd()) };
    drop(dst_file);
    if rc != 0 {
        let _ = fs::remove_file(tmp);
        return false;
    }
    true
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn try_cow_clone(_src: &Path, _tmp: &Path) -> bool {
    false
}

pub fn clone_or_copy_file(src: &Path, dst: &Path) -> Result<(), String> {
    static CLONE_SEQ: AtomicU64 = AtomicU64::new(1);
    let seq = CLONE_SEQ.fetch_add(1, Ordering::Relaxed);
    let file_name = dst.file_name().and_then(|s| s.to_str()).unwrap_or("stage.part");
    let tmp = dst.with_file_name(format!(".{file_name}.clone-{}-{seq}", std::process::id()));
    let result = (|| -> Result<(), String> {
        let src_file = File::open(src).map_err(|err| format!("打开秒传基础文件失败：{err}"))?;
        let size = src_file.metadata().map_err(|err| err.to_string())?.len();
        if !try_cow_clone(src, &tmp) {
            let dst_file = OpenOptions::new().read(true).write(true).create_new(true).open(&tmp)
                .map_err(|err| format!("创建复制目标失败：{err}"))?;
            buffered_copy(&src_file, &dst_file, size)?;
        }
        fs::rename(&tmp, dst).map_err(|err| format!("原子替换暂存副本失败：{err}"))
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    result
}
