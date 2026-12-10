# Per-platform compile flags that pyproject.toml's [tool.setuptools] ext-modules
# cannot express. MSVC needs /std:c11 + /experimental:c11atomics for <stdatomic.h>
# (VS2022 17.5+); GCC/Clang need nothing extra.

import sys

from setuptools import Extension, setup

win_args = ["/std:c11", "/experimental:c11atomics"] if sys.platform == "win32" else []

setup(
    ext_modules=[
        Extension(
            "spsc_ring_threadsafe",
            sources=["src/spsc_ring_threadsafe.c"],
            extra_compile_args=win_args,
        )
    ],
)
