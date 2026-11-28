FROM scratch
LABEL org.opencontainers.image.title="kto-session-runtime" \
      org.opencontainers.image.source="https://github.com/luiscorreiaOps/kubernetes-tool-orchestrator" \
      org.opencontainers.image.authors="https://github.com/luiscorreiaOps" \
      org.opencontainers.image.licenses="Apache-2.0"
COPY bin/tool-orchestrator-session-runtime /tool-orchestrator-session-runtime
COPY bin/licenses/ /licenses/
USER 65532:65532
HEALTHCHECK --interval=30s --timeout=2s --retries=1 CMD ["/tool-orchestrator-session-runtime", "--healthcheck"]
ENTRYPOINT ["/tool-orchestrator-session-runtime"]
