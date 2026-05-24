FROM busybox:1.36-musl
RUN mkdir -p /data /static
COPY server /server
COPY static /static
EXPOSE 8080
ENTRYPOINT ["/server"]
