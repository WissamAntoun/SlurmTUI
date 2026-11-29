FROM python:3.12-slim-bookworm

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential ca-certificates curl bzip2 munge libmunge-dev \
    libjson-c-dev libyaml-dev libhwloc-dev libhttp-parser-dev \
    libssl-dev libdbus-1-dev bison flex procps \
    && rm -rf /var/lib/apt/lists/*

ARG SLURM_VERSION
ARG SLURM_SHA256
ARG BUILD_JOBS=4
# 23.02's JSON parser requires accounting/QOS metadata even for squeue.
RUN case "${SLURM_VERSION}" in 23.02.*) \
      apt-get update && apt-get install -y --no-install-recommends \
        mariadb-server libmariadb-dev-compat \
      && rm -rf /var/lib/apt/lists/* ;; esac
RUN curl --fail --location --retry 3 \
      "https://download.schedmd.com/slurm/slurm-${SLURM_VERSION}.tar.bz2" -o /tmp/slurm.tar.bz2 \
    && echo "${SLURM_SHA256}  /tmp/slurm.tar.bz2" | sha256sum --check - \
    && mkdir /tmp/slurm-src \
    && tar -xjf /tmp/slurm.tar.bz2 -C /tmp/slurm-src --strip-components=1 \
    && cd /tmp/slurm-src \
    && ./configure --prefix=/opt/slurm --sysconfdir=/etc/slurm --disable-slurmrestd \
    && make -j"${BUILD_JOBS}" > /tmp/slurm-build.log 2>&1 \
    && make install > /tmp/slurm-install.log 2>&1 \
    || { cat /tmp/slurm-build.log /tmp/slurm-install.log 2>/dev/null; exit 1; }

ENV PATH="/opt/slurm/bin:/opt/slurm/sbin:${PATH}" \
    LD_LIBRARY_PATH="/opt/slurm/lib" \
    SLURM_CONF="/etc/slurm/slurm.conf" \
    SLURMTUI_SETTINGS="/tmp/slurmtui-tests/settings.json" \
    SLURMTUI_LIVE_SLURM=1 \
    USER=root
ENV SLURM_TEST_VERSION=${SLURM_VERSION}

WORKDIR /app
COPY tests/requirements.txt /tmp/test-requirements.txt
COPY setup.py README.md ./
COPY src ./src
RUN python -m pip install --no-cache-dir -e . -r /tmp/test-requirements.txt
COPY pytest.ini ./
COPY tests ./tests
RUN chmod +x tests/slurm/entrypoint.sh
ENTRYPOINT ["/app/tests/slurm/entrypoint.sh"]
CMD ["python", "-m", "pytest", "-q"]
