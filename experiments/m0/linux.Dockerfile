FROM python:3.15-slim-bookworm@sha256:d774b04182cb28e408cc2857045ca7de23fcd4e813e901ea7c7038c0f43c8017 AS py
RUN python -m pip install --no-cache-dir maturin==1.17.3
FROM rust:1.95-slim-bookworm@sha256:d7482085ff5b415f84dba5647ae71606650bdef00db7aeb69f4b3d170c3e4082
COPY --from=py /usr/local/ /usr/local/
ENV LD_LIBRARY_PATH=/usr/local/lib CARGO_BUILD_JOBS=2
WORKDIR /input
COPY . .
RUN python3.15 -m venv /tmp/m0-env && rustc -V && \
    maturin build --release --locked --offline -m binding/Cargo.toml -i /tmp/m0-env/bin/python -o /tmp/wheels && \
    /tmp/m0-env/bin/pip install --no-index /tmp/wheels/*.whl && /tmp/m0-env/bin/python -I binding/check.py
RUN cargo build --release --offline --locked && ./target/release/m0-comparison check
