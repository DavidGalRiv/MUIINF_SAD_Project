# A worker that consumes nothing. The tests run pools with this image so that the backlog
# changes only when the test publishes or purges: scaling then becomes deterministic.
FROM alpine:3.20
USER 65532:65532
ENTRYPOINT ["sleep", "infinity"]
