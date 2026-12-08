"""Win32 layouts for a kill-on-close native child job."""

from ctypes import Structure, c_size_t
from ctypes.wintypes import DWORD, LARGE_INTEGER, ULARGE_INTEGER


class BasicLimitInformation(Structure):
    _fields_ = [
        ("per_process_user_time_limit", LARGE_INTEGER),
        ("per_job_user_time_limit", LARGE_INTEGER),
        ("limit_flags", DWORD),
        ("minimum_working_set_size", c_size_t),
        ("maximum_working_set_size", c_size_t),
        ("active_process_limit", DWORD),
        ("affinity", c_size_t),
        ("priority_class", DWORD),
        ("scheduling_class", DWORD),
    ]


class IOCounters(Structure):
    _fields_ = [
        ("read_operation_count", ULARGE_INTEGER),
        ("write_operation_count", ULARGE_INTEGER),
        ("other_operation_count", ULARGE_INTEGER),
        ("read_transfer_count", ULARGE_INTEGER),
        ("write_transfer_count", ULARGE_INTEGER),
        ("other_transfer_count", ULARGE_INTEGER),
    ]


class ExtendedLimitInformation(Structure):
    _fields_ = [
        ("basic", BasicLimitInformation),
        ("io_counters", IOCounters),
        ("process_memory_limit", c_size_t),
        ("job_memory_limit", c_size_t),
        ("peak_process_memory_used", c_size_t),
        ("peak_job_memory_used", c_size_t),
    ]
