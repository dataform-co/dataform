""" 
A no-op test that always passes, forcing certain things to build when using --build_tests_only.
"""

load("@bazel_skylib//rules:build_test.bzl", _build_test = "build_test")

def build_test(name, deps):
    _build_test(name = name, targets = deps)
