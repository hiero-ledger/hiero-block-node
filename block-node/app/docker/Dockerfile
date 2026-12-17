########################################################################################################################
#
# Define Global Build Arguments
#
########################################################################################################################
ARG SOURCE_DATE_EPOCH="0"

########################################################################################################################
#
# Setup Builder Image
#
########################################################################################################################
FROM eclipse-temurin:25.0.5.1_2-jre-ubi10-minimal@sha256:f0805a891c26729551234c2e14ee72875bbb43219667d05835b70ab1cb598dad AS base-image
# Define Build Arguments
ARG SOURCE_DATE_EPOCH
ARG UID=2000
ARG GID=2000
ARG BN_WORKDIR="/opt/hiero/block-node"

# Define Standard Environment Variables
ENV DEBIAN_FRONTEND=noninteractive
ENV LANG=C.UTF-8
ENV LC_ALL=C.UTF-8

RUN groupadd --gid ${GID} hedera && \
    useradd --no-user-group --create-home --uid ${UID} --gid ${GID} --shell /bin/bash hedera

# Define version
ARG VERSION

# Set the working directory inside the container
WORKDIR ${BN_WORKDIR}

# Copy pre-extracted distribution directory (extracted in Gradle because
# UBI-minimal's tar fails under QEMU emulation on linux/arm64).
# The `distributions` build context is set on the command line (see docker-build.sh).
COPY --from=distributions app-${VERSION}/ app-${VERSION}/

# Create a log directory
RUN mkdir -p ${BN_WORKDIR}/logs/config

# Copy the logging properties file
COPY logging.properties ${BN_WORKDIR}/logs/config/logging.properties

WORKDIR /

# Ensure proper file permissions
RUN chown -R $UID:$GID ${BN_WORKDIR}

########################################
####    Deterministic Build Hack    ####
########################################

# === Workarounds below will not be needed when https://github.com/moby/buildkit/pull/4057 is merged ===
# NOTE: PR #4057 has been merged but will not be available until the v0.13.x series of releases.
# Limit the timestamp upper bound to SOURCE_DATE_EPOCH.
# Workaround for https://github.com/moby/buildkit/issues/3180
RUN find $( ls / | grep -E -v "^(dev|mnt|proc|sys)$" ) \
  -newermt "@${SOURCE_DATE_EPOCH}" -writable -xdev \
  | xargs touch --date="@${SOURCE_DATE_EPOCH}" --no-dereference

########################################################################################################################
#
# Build Final Image
#
########################################################################################################################

# Define Build Arguments
ARG SOURCE_DATE_EPOCH

# Define Standard Environment Variables
ENV LANG=C.UTF-8
ENV LC_ALL=C.UTF-8
ENV DEBIAN_FRONTEND=noninteractive

ENV JAVA_VERSION="jdk-25.0.5.1+2"
ENV BN_WORKDIR=/opt/hiero/block-node

# Document the ports the application runs on: the default gRPC/server port and the default health web server port
# This is documentation, not function, and the actual ports may be different
EXPOSE 40840/tcp
EXPOSE 40983/tcp

USER hedera
WORKDIR ${BN_WORKDIR}

# HEALTHCHECK for liveness and readiness.
# The health endpoints run on their own web server; target the configured HEALTH_PORT
# (env, same value the app reads for health.port), falling back to the app default.
HEALTHCHECK --interval=30s --timeout=10s --start-period=3s --retries=3 \
  CMD curl -f http://localhost:${HEALTH_PORT:-40983}/healthz/livez || exit 1 && \
      curl -f http://localhost:${HEALTH_PORT:-40983}/healthz/readyz || exit 1

# RUN the bin script for starting the server
ENTRYPOINT ["/bin/bash", "-c", "${BN_WORKDIR}/app-${VERSION}/bin/app || sleep 30d"]

# create a second image solo-dev image with all the plugins and dev tools
FROM base-image AS solo-dev
# Copy the plugins from the docker plugin mount directory to the image
# The `distributions` build context is set on the command line (see docker-build.sh).
COPY ./plugins app-${VERSION}/plugins

# Install sudo, yum (which includes dnf), and basic binary tools
USER root

RUN microdnf install -y sudo yum binutils findutils procps-ng && \
    microdnf clean all

# Configure SUDO support
RUN echo >> /etc/sudoers && \
    echo "%hedera ALL=(ALL) NOPASSWD:ALL" >> /etc/sudoers

USER hedera

FROM base-image AS full
ENV VERSION=${VERSION}
ENV BN_PLUGINS=all
# single COPY keeps the catalog hardlinks
COPY --from=catalog --chown=2000:2000 . app-${VERSION}/plugin-catalog/
# no "|| sleep 30d" so a bad BN_PLUGINS crash-loops
ENTRYPOINT ["/bin/bash", "-c", "${BN_WORKDIR}/app-${VERSION}/bin/app"]

FROM busybox:1.37@sha256:5b0da975d434fb4475a57a353c505122dffbe8b066b7414a3a4391e20bc41028 AS plugins
ARG VERSION
ARG PLUGINS
ENV PLUGIN_CATALOG_DIR=/plugin-catalog
LABEL org.opencontainers.image.version="${VERSION}" \
      org.hiero.block-node.plugins="${PLUGINS}"
COPY --from=catalog --chown=2000:2000 . /plugin-catalog/
