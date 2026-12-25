# Inherit corporate package mirrors from TOOLS_BASE for approved builds.
ARG TOOLS_BASE=alpine:3.23
FROM ${TOOLS_BASE}
RUN apk --no-cache upgrade && apk --no-cache add ca-certificates curl bind-tools mtr iproute2 iproute2-ss iproute2-tc openssl jq ethtool conntrack-tools iputils tcpdump \
    && addgroup -g 10001 snoop \
    && adduser -D -u 10001 -G snoop snoop
COPY images/network-tools/test.sh /usr/local/bin/test-tools
RUN chmod 0555 /usr/local/bin/test-tools
USER 10001:10001
RUN /usr/local/bin/test-tools
# No execution server; client-go pods/exec invokes allowlisted tools.
ENTRYPOINT ["/bin/sleep"]
CMD ["infinity"]
