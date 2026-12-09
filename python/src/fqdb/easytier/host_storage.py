"""Private files used by an EasyTier host and its native process."""

import base64
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import stat
import subprocess

from fqdb.layout import runtime_path
from fqdb.util import FQDBError


_WINDOWS_PRIVATE_DIRECTORY = r"""
$ErrorActionPreference = 'Stop'
$path = $env:FQDB_EASYTIER_HOST_DIRECTORY
$owner = [System.Security.Principal.WindowsIdentity]::GetCurrent().User
$sidType = [System.Security.Principal.SecurityIdentifier]
$allowed = @($owner.Value, 'S-1-5-18') | Select-Object -Unique
$inherit = (
    [System.Security.AccessControl.InheritanceFlags]::ContainerInherit -bor
    [System.Security.AccessControl.InheritanceFlags]::ObjectInherit
)
$full = [System.Security.AccessControl.FileSystemRights]::FullControl
$propagation = [System.Security.AccessControl.PropagationFlags]::None
$allow = [System.Security.AccessControl.AccessControlType]::Allow
if (-not [System.IO.Directory]::Exists($path)) {
    $acl = [System.Security.AccessControl.DirectorySecurity]::new()
    $acl.SetOwner($owner)
    $acl.SetAccessRuleProtection($true, $false)
    foreach ($sid in $allowed) {
        $identity = [System.Security.Principal.SecurityIdentifier]::new($sid)
        $rule = [System.Security.AccessControl.FileSystemAccessRule]::new($identity, $full, $inherit, $propagation, $allow)
        $acl.AddAccessRule($rule)
    }
    [System.IO.Directory]::CreateDirectory($path, $acl) | Out-Null
}
$current = [System.IO.Directory]::GetAccessControl($path)
$rules = @($current.GetAccessRules($true, $true, $sidType))
if (-not $current.AreAccessRulesProtected -or $current.GetOwner($sidType).Value -ne $owner.Value -or
    $rules.Count -ne @($allowed).Count) { throw 'Unexpected EasyTier host directory permissions' }
foreach ($sid in $allowed) {
    $match = @($rules | Where-Object { $_.IdentityReference.Value -eq $sid -and
        $_.FileSystemRights -eq $full -and $_.InheritanceFlags -eq $inherit -and
        $_.PropagationFlags -eq $propagation -and $_.AccessControlType -eq $allow -and -not $_.IsInherited })
    if ($match.Count -ne 1) { throw 'Unexpected EasyTier host directory access rule' }
}
"""


def _regular_directory(path):
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT:
        raise FQDBError("组网凭据目录需要是本机常规目录。")
    return info


def _windows_private_directory(path):
    from ctypes import WinDLL

    if not path.is_absolute() or path.anchor.startswith("\\\\") or ".." in path.parts:
        raise FQDBError("组网凭据必须保存在本机应用数据目录。")
    if WinDLL("kernel32").GetDriveTypeW(path.anchor) == 4:  # DRIVE_REMOTE
        raise FQDBError("组网凭据必须保存在本机应用数据目录。")
    for directory in (*reversed(path.parents), path):
        try:
            _regular_directory(directory)
        except FileNotFoundError:
            continue
    script = base64.b64encode(_WINDOWS_PRIVATE_DIRECTORY.encode("utf-16-le")).decode("ascii")
    powershell = Path(os.environ["SystemRoot"]) / "System32/WindowsPowerShell/v1.0/powershell.exe"
    try:
        subprocess.run(
            [str(powershell), "-NoLogo", "-NoProfile", "-NonInteractive", "-EncodedCommand", script],
            check=True, timeout=15, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            creationflags=subprocess.CREATE_NO_WINDOW, env=os.environ | {"FQDB_EASYTIER_HOST_DIRECTORY": str(path)},
        )
    except (OSError, subprocess.SubprocessError):
        raise FQDBError("无法创建或验证本机组网凭据目录的访问权限。") from None
    for directory in (*reversed(path.parents), path):
        _regular_directory(directory)


def host_directory_path(config, identity, *, kind="hosts"):
    if (
        kind not in ("hosts", "connections") or not isinstance(identity, str)
        or not re.fullmatch(r"legacy|[0-9a-f]{32}", identity)
    ):
        raise FQDBError("无效的组网凭据目录标识。")
    config.check_available()
    if os.name != "nt":
        return runtime_path(config.root, "state") / f"easytier-{kind}" / identity
    local = Path(os.environ.get("LOCALAPPDATA", Path.home() / "AppData/Local"))
    marker = config.root / ".state/root-id.json"
    token = json.loads(marker.read_text(encoding="utf-8"))
    root_key = sha256(f"{token}\0{os.path.normcase(str(config.root))}".encode("utf-8")).hexdigest()
    return local / "FQDB" / f"easytier-{kind}" / root_key / identity


def secure_host_directory(config, identity, *, kind="hosts"):
    with config.pin():
        path = host_directory_path(config, identity, kind=kind)
        if os.name == "nt":
            _windows_private_directory(path)
        else:
            _regular_directory(path.parent.parent)
            for directory in (path.parent, path):
                directory.mkdir(mode=0o700, exist_ok=True)
                info = _regular_directory(directory)
                if info.st_uid != os.geteuid() or info.st_mode & 0o077:
                    raise FQDBError("组网凭据目录必须为当前用户私有目录。")
        config.check_available()
        return path
