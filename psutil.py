def cpu_percent(interval=None):
    return 0

def virtual_memory():
    class VM:
        percent = 0
        available = 0
        used = 0
        total = 0
    return VM()

def disk_usage(path="/"):
    class DU:
        percent = 0
        free = 0
        used = 0
        total = 0
    return DU()

def boot_time():
    return 0

