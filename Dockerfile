FROM scratch
LABEL org.opencontainers.image.title="kto" \
      org.opencontainers.image.source="https://github.com/luiscorreiaOps/kubernetes-tool-orchestrator" \
      org.opencontainers.image.authors="https://github.com/luiscorreiaOps" \
      org.opencontainers.image.licenses="Apache-2.0"
COPY bin/tool-orchestrator /tool-orchestrator
COPY bin/licenses/ /licenses/
USER 65532:65532
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=2s --retries=3 CMD ["/tool-orchestrator", "--healthcheck"]
ENTRYPOINT ["/tool-orchestrator"]
