"""Journal local package removal alongside publication file switches."""

import os
import re
import stat
from uuid import uuid4

from fqdb.util import FQDBError, atomic_json, now, safe_path


def checked_path(root, relative):
    path = root / relative
    if safe_path(root, relative) != path:
        raise FQDBError("不能删除经过符号链接的本地文件。")
    for part in (*path.parents, path):
        if part == root or not part.is_relative_to(root):
            continue
        try:
            info = part.lstat()
        except FileNotFoundError:
            continue
        if stat.S_ISLNK(info.st_mode) or getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT:
            raise FQDBError("不能删除链接或重解析点中的本地文件。")
    return path


def file_stamp(path):
    try:
        info = path.lstat()
    except FileNotFoundError:
        return None
    if not stat.S_ISREG(info.st_mode) or getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT:
        raise FQDBError("本地删除只支持普通文件。")
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _destination(path, operation, number):
    return path.with_name(f".fqdb-delete-{operation}-{number}")


def recover_local_deletion(store, journal, body):
    operation = journal.stem.removeprefix("local-delete-")
    if not re.fullmatch(r"[a-f0-9]{32}", operation):
        raise FQDBError("无效的本地删除记录。")
    with store.db() as connection:
        committed = connection.execute("SELECT 1 FROM local_removals WHERE id=?", (operation,)).fetchone()
    pending = False
    for number, (relative, expected) in enumerate(body["files"]):
        path = checked_path(store.root, relative)
        staged = _destination(path, operation, number)
        current = file_stamp(staged)
        if current is None:
            continue
        if current[:4] != tuple(expected[:4]):
            raise FQDBError("待清理的文件已变化，请检查本地数据目录。")
        if committed:
            try:
                staged.unlink()
            except PermissionError:
                pending = True
        elif file_stamp(path) is None:
            os.replace(staged, path)
        else:
            raise FQDBError("原文件位置已被占用，无法恢复本地数据。")
    if pending:
        return False
    journal.unlink()
    if committed:
        with store.db() as connection:
            connection.execute("DELETE FROM local_removals WHERE id=?", (operation,))
    return True


def remove_local_files(store, files, keys, identities):
    """Stage exact paths, commit visibility and verification once, then unlink."""
    for relative, expected in files.items():
        if file_stamp(checked_path(store.root, relative)) != expected:
            raise FQDBError("本地文件已变化，请重新预览后再删除。")
    operation = uuid4().hex
    journal = checked_path(store.root, f".state/commits/local-delete-{operation}.json")
    body = {"kind": "local_delete", "files": list(files.items())}
    atomic_json(journal, body, immutable=True)
    try:
        for number, (relative, expected) in enumerate(files.items()):
            path = checked_path(store.root, relative)
            current = file_stamp(path)
            # Moving one name changes ctime for the other links to that inode.
            if current is None or current[:4] != expected[:4]:
                raise FQDBError("本地文件已变化，请重新预览后再删除。")
            os.replace(path, _destination(path, operation, number))
        with store.db() as connection:
            connection.execute("BEGIN IMMEDIATE")
            connection.executemany("DELETE FROM active WHERE dataset=? AND frequency=? AND day=?", keys)
            records = [(identity,) for identity in identities]
            connection.executemany("DELETE FROM verified_versions WHERE hash=?", records)
            connection.executemany("DELETE FROM bt_verified_versions WHERE hash=?", records)
            connection.executemany(
                "UPDATE tasks SET status='cancelled',reason='local_data_deleted',progress=0,"
                "attempts=0,next_retry=0,metrics='{}',updated_at=? WHERE id=?",
                [(now(), identity) for identity in identities],
            )
            connection.execute("INSERT INTO local_removals VALUES(?)", (operation,))
    except BaseException:
        recover_local_deletion(store, journal, body)
        raise
    return recover_local_deletion(store, journal, body)
