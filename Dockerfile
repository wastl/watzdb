# Minimal runtime image for WatzDB assuming statically linked binaries
# Build the binaries with CMake enabling static linking (default via WATZDB_STATIC_LINK=ON)
# Then build the image providing the compiled artifacts in the build context.
# Example:
#   cmake -S . -B cmake-build-release -DCMAKE_BUILD_TYPE=Release -DWATZDB_STATIC_LINK=ON
#   cmake --build cmake-build-release --target watzmann watzlet watzup -j
#   cp cmake-build-release/watzmann . && cp cmake-build-release/watzlet . && cp cmake-build-release/watzup .
#   docker build -t watzdb/watzdb:latest .

FROM gcr.io/distroless/static:nonroot
COPY watzmann /watzmann
COPY watzlet /watzlet
COPY watzup /watzup
USER 65532:65532
ENTRYPOINT ["/bin/sh","-c"]
CMD ["echo Provide either /watzmann, /watzlet or /watzup as container command in your workload"]
