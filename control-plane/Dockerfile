FROM golang:1.22 AS b
WORKDIR /b
COPY control-plane ./
RUN go vet ./... && go build -o /ctrl .
FROM gcr.io/distroless/base
COPY --from=b /ctrl /ctrl
CMD ["/ctrl"]
