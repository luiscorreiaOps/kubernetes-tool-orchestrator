# Supply an independently reviewed base by digest. It contains the executables
# approved for this workspace profile, not the API/controller credentials.
ARG WORKSPACE_BASE_IMAGE=registry.invalid/workspace-base@sha256:0000000000000000000000000000000000000000000000000000000000000000
FROM ${WORKSPACE_BASE_IMAGE}
COPY bin/workspace-runtime /workspace-runtime
COPY bin/licenses/ /licenses/
USER 65532:65532
WORKDIR /workspace
HEALTHCHECK --interval=30s --timeout=2s CMD ["/workspace-runtime", "--healthcheck"]
ENTRYPOINT ["/workspace-runtime"]
