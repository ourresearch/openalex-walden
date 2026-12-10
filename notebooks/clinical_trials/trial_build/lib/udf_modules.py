"""Ship pure-Python modules to Spark workers by value (oxjob #3257).

Serverless workers can't be counted on to see the job's git checkout, so the driver reads each module file (and the
data files they open) into a dict, and the UDF writes them to a temp folder on first use and imports from there.
"""
import hashlib
import os
import sys
import tempfile


def bundle(folder, names):
    return {n: open(os.path.join(folder, n), encoding="utf-8").read() for n in names}


def ensure(files):
    """Write the bundle once per worker process and put it first on sys.path; returns the folder."""
    key = hashlib.sha256("".join(k + v for k, v in sorted(files.items())).encode()).hexdigest()[:16]
    folder = os.path.join(tempfile.gettempdir(), f"ct_modules_{key}")
    if folder not in sys.path:
        os.makedirs(folder, exist_ok=True)
        for name, text in files.items():
            path = os.path.join(folder, name)
            if not os.path.exists(path):
                tmp = path + f".{os.getpid()}"
                with open(tmp, "w", encoding="utf-8") as f:
                    f.write(text)
                os.replace(tmp, path)
        sys.path.insert(0, folder)
    return folder


def make_ensure():
    """`ensure` as a closure, so cloudpickle ships it by value to workers that can't import this module."""
    def ensure_on_worker(files):
        import hashlib as _h, os as _o, sys as _s, tempfile as _t
        key = _h.sha256("".join(k + v for k, v in sorted(files.items())).encode()).hexdigest()[:16]
        folder = _o.path.join(_t.gettempdir(), f"ct_modules_{key}")
        if folder not in _s.path:
            _o.makedirs(folder, exist_ok=True)
            for name, text in files.items():
                path = _o.path.join(folder, name)
                if not _o.path.exists(path):
                    tmp = path + f".{_o.getpid()}"
                    with open(tmp, "w", encoding="utf-8") as f:
                        f.write(text)
                    _o.replace(tmp, path)
            _s.path.insert(0, folder)
        return folder
    return ensure_on_worker
