# Local test-only target appended to the already patched V8 repository.
# No runtime source or test assertion is replaced by this harness.
v8_binary(
    name = "coworkerd_array_buffer_unit",
    testonly = True,
    srcs = [
        "test/unittests/api/v8-array-buffer-unittest.cc",
        "test/unittests/test-utils.cc",
        "test/unittests/heap/heap-utils.cc",
        "test/unittests/run-all-unittests.cc",
    ] + glob([
        "src/**/*.h",
        "src/**/*.inc",
        "include/**/*.h",
        "test/unittests/**/*.h",
        "test/common/**/*.h",
        "testing/**/*.h",
        "third_party/googletest/src/googletest/include/**/*.h",
        "third_party/googletest/src/googlemock/include/**/*.h",
    ]),
    copts = ["-Wno-implicit-fallthrough"],
    defines = ["V8_INTL_SUPPORT"],
    deps = [
        ":icu/v8",
        ":icu/v8_libshared",
        ":icu/generated_torque_definitions_headers",
        ":v8_libbase",
        "@@googletest+//:gtest",
    ],
)
