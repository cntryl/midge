//! Verify the single-device durability domain needed for ordered publication.
use core_foundation::array::CFArray;
use core_foundation::base::{CFType, TCFType};
use core_foundation::boolean::CFBoolean;
use core_foundation::data::CFData;
use core_foundation::dictionary::CFDictionary;
use core_foundation::propertylist::{create_with_data, kCFPropertyListImmutable, CFPropertyList};
use core_foundation::string::CFString;
use core_foundation::ConcreteCFType;
use std::ffi::c_void;
use std::ffi::CStr;
use std::fs::File;
use std::io::Read;
use std::mem::MaybeUninit;
use std::os::fd::AsRawFd;
use std::os::unix::fs::MetadataExt;
use std::process::{Command, Stdio};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

const DATA_VOLUME: &str = "/System/Volumes/Data";
const QUERY_TIMEOUT: Duration = Duration::from_millis(500);
const MAX_PROPERTIES_BYTES: u64 = 16 * 1024;

#[derive(PartialEq, Eq)]
struct Mount {
    volume: u64,
    device: String,
}

struct VerifiedMount {
    // Keep the positively identified mount pinned for the lifetime of the decision.
    _directory: File,
    identity: Mount,
}

pub(super) fn ordered_volume(file: &File) -> Option<u64> {
    static VERIFIED: OnceLock<Arc<OnceLock<Option<VerifiedMount>>>> = OnceLock::new();
    let current = data_mount(file)?;
    let verified = VERIFIED
        .get_or_init(|| {
            let result = Arc::new(OnceLock::new());
            let output = Arc::clone(&result);
            // Continue using full syncs while the optional system query runs.
            let _ = std::thread::Builder::new()
                .name("midge-apple-storage".into())
                .spawn(move || {
                    let _ = output.set(verify_data_mount());
                });
            result
        })
        .get()?
        .as_ref()?;
    (current == verified.identity).then_some(current.volume)
}

fn data_mount(file: &File) -> Option<Mount> {
    let mut status = MaybeUninit::<libc::statfs>::uninit();
    // SAFETY: The file stays open and status points to writable storage.
    if unsafe { libc::fstatfs(file.as_raw_fd(), status.as_mut_ptr()) } != 0 {
        return None;
    }
    // SAFETY: Successful fstatfs initializes status.
    let status = unsafe { status.assume_init() };
    if !status
        .f_fstypename
        .map(|byte| byte.to_ne_bytes()[0])
        .starts_with(b"apfs\0")
        || status.f_flags & u32::try_from(libc::MNT_LOCAL).ok()? == 0
    {
        return None;
    }
    let mounted_at = status.f_mntonname.map(|byte| byte.to_ne_bytes()[0]);
    if CStr::from_bytes_until_nul(&mounted_at)
        .ok()?
        .to_str()
        .ok()?
        != DATA_VOLUME
    {
        return None;
    }
    let mounted_from = status.f_mntfromname.map(|byte| byte.to_ne_bytes()[0]);
    let device = CStr::from_bytes_until_nul(&mounted_from)
        .ok()?
        .to_str()
        .ok()?
        .strip_prefix("/dev/")?;
    if !is_disk_identifier(device) {
        return None;
    }
    Some(Mount {
        volume: file.metadata().ok()?.dev(),
        device: device.to_owned(),
    })
}

fn verify_data_mount() -> Option<VerifiedMount> {
    let directory = File::open(DATA_VOLUME).ok()?;
    let identity = data_mount(&directory)?;
    let volume = disk_info(&identity.device)?;
    let physical = sole_physical_store(&volume, &identity.device)?;
    let inventory = diskutil_properties(&["list", "-plist", "internal", "physical", &physical])?;
    let whole_disk = internal_physical_disk(&inventory, &physical)?;
    let whole = disk_info(&whole_disk)?;
    if !internal_apple_media(&whole, &whole_disk)
        || !field::<CFBoolean>(&whole, "WholeDisk").is_some_and(bool::from)
        || !string_field(&whole, "DeviceTreePath")
            .is_some_and(|path| path.starts_with("IODeviceTree:/arm-io"))
        || !string_field(&whole, "MediaName").is_some_and(|name| name.starts_with("APPLE SSD "))
        || data_mount(&directory)? != identity
    {
        return None;
    }
    Some(VerifiedMount {
        _directory: directory,
        identity,
    })
}

fn sole_physical_store(volume: &CFDictionary, device: &str) -> Option<String> {
    if string_field(volume, "DeviceIdentifier")? != device
        || string_field(volume, "FilesystemType")? != "apfs"
    {
        return None;
    }
    let stores = field::<CFArray>(volume, "APFSPhysicalStores")?;
    if stores.len() != 1 {
        return None;
    }
    let store = property_dictionary(*stores.get(0)?)?;
    let device = string_field(&store, "APFSPhysicalStore")?;
    is_disk_identifier(&device).then_some(device)
}

fn internal_physical_disk(inventory: &CFDictionary, partition: &str) -> Option<String> {
    let whole_disks = field::<CFArray>(inventory, "WholeDisks")?;
    if whole_disks.len() != 1 {
        return None;
    }
    // SAFETY: The value belongs to the retained property-list array.
    let disk = unsafe { CFType::wrap_under_get_rule(*whole_disks.get(0)?) };
    let whole = disk.downcast::<CFString>()?.to_string();
    if !whole.strip_prefix("disk").is_some_and(is_digits) {
        return None;
    }
    let disks = field::<CFArray>(inventory, "AllDisksAndPartitions")?;
    let listed = disks
        .iter()
        .filter_map(|disk| property_dictionary(*disk))
        .any(|disk| {
            string_field(&disk, "DeviceIdentifier").as_deref() == Some(whole.as_str())
                && field::<CFArray>(&disk, "Partitions").is_some_and(|partitions| {
                    partitions
                        .iter()
                        .filter_map(|entry| property_dictionary(*entry))
                        .any(|entry| {
                            string_field(&entry, "DeviceIdentifier").as_deref() == Some(partition)
                        })
                })
        });
    listed.then_some(whole)
}

fn property_dictionary(value: *const c_void) -> Option<CFDictionary> {
    // SAFETY: Callers obtain the value from a retained property-list array.
    unsafe { CFType::wrap_under_get_rule(value) }.downcast()
}

fn internal_apple_media(properties: &CFDictionary, device: &str) -> bool {
    string_field(properties, "DeviceIdentifier").as_deref() == Some(device)
        && string_field(properties, "BusProtocol").as_deref() == Some("Apple Fabric")
        && field::<CFBoolean>(properties, "Internal").is_some_and(bool::from)
        && field::<CFBoolean>(properties, "SolidState").is_some_and(bool::from)
}

fn is_disk_identifier(device: &str) -> bool {
    device
        .strip_prefix("disk")
        .is_some_and(|parts| parts.split('s').all(is_digits))
}

fn is_digits(value: &str) -> bool {
    !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit())
}

fn string_field(dict: &CFDictionary, key: &str) -> Option<String> {
    Some(field::<CFString>(dict, key)?.to_string())
}

fn field<T: ConcreteCFType>(dict: &CFDictionary, key: &str) -> Option<T> {
    let key = CFString::new(key);
    let value = *dict.find(key.as_CFTypeRef())?;
    // SAFETY: The value belongs to the retained property-list dictionary.
    unsafe { CFType::wrap_under_get_rule(value) }.downcast()
}

fn disk_info(device: &str) -> Option<CFDictionary> {
    diskutil_properties(&["info", "-plist", device])
}

fn diskutil_properties(arguments: &[&str]) -> Option<CFDictionary> {
    let mut child = Command::new("/usr/sbin/diskutil")
        .args(arguments)
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    let started = Instant::now();
    loop {
        match child.try_wait() {
            Ok(Some(status)) if status.success() => break,
            Ok(Some(_)) => return None,
            Ok(None) if started.elapsed() < QUERY_TIMEOUT => {
                std::thread::sleep(Duration::from_millis(5));
            }
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
        }
    }
    let mut bytes = Vec::new();
    let stdout = child.stdout.take()?;
    // SAFETY: stdout owns the pipe descriptor. The read must still be bounded
    // if another process inherited the pipe after diskutil exited.
    if unsafe { libc::fcntl(stdout.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK) } != 0 {
        return None;
    }
    stdout
        .take(MAX_PROPERTIES_BYTES + 1)
        .read_to_end(&mut bytes)
        .ok()?;
    if bytes.len() as u64 > MAX_PROPERTIES_BYTES {
        return None;
    }
    parse_properties(&bytes)
}

fn parse_properties(bytes: &[u8]) -> Option<CFDictionary> {
    let (data, _) = create_with_data(CFData::from_buffer(bytes), kCFPropertyListImmutable).ok()?;
    // SAFETY: A successful property-list creation transfers ownership.
    unsafe { CFPropertyList::wrap_under_create_rule(data) }.downcast_into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn volume_with_stores(stores: &str) -> CFDictionary {
        parse_properties(
            format!(
                "<plist version=\"1.0\"><dict>\
                <key>DeviceIdentifier</key><string>disk3s5</string>\
                <key>FilesystemType</key><string>apfs</string>\
                <key>APFSPhysicalStores</key><array>{stores}</array>\
            </dict></plist>"
            )
            .as_bytes(),
        )
        .unwrap()
    }

    #[test]
    fn should_reject_ordering_when_an_apfs_volume_has_multiple_stores() {
        // Arrange
        let first = "<dict><key>APFSPhysicalStore</key><string>disk0s2</string></dict>";
        let second = "<dict><key>APFSPhysicalStore</key><string>disk1s2</string></dict>";
        let single = volume_with_stores(first);
        let fusion = volume_with_stores(&format!("{first}{second}"));

        // Act
        let supported = sole_physical_store(&single, "disk3s5");
        let unsupported = sole_physical_store(&fusion, "disk3s5");

        // Assert
        assert_eq!(supported.as_deref(), Some("disk0s2"));
        assert_eq!(unsupported, None);
    }

    #[test]
    fn should_reject_backing_absent_from_the_internal_physical_inventory() {
        // Arrange
        let inventory = parse_properties(
            br#"<plist version="1.0"><dict>
                <key>WholeDisks</key><array><string>disk0</string></array>
                <key>AllDisksAndPartitions</key><array><dict>
                <key>DeviceIdentifier</key><string>disk0</string>
                <key>Partitions</key><array><dict>
                    <key>DeviceIdentifier</key><string>disk0s2</string>
                </dict></array>
            </dict></array></dict></plist>"#,
        )
        .unwrap();

        // Act
        let listed = internal_physical_disk(&inventory, "disk0s2");
        let unlisted = internal_physical_disk(&inventory, "disk3s2");

        // Assert
        assert_eq!(listed.as_deref(), Some("disk0"));
        assert_eq!(unlisted, None);
    }
}
