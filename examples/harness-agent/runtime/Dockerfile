FROM golang:1.26 AS build
ARG GOPROXY=https://goproxy.cn,direct
ENV GOPROXY=${GOPROXY}
WORKDIR /src
COPY go.mod go.sum ./
COPY pkg/apis/go.mod pkg/apis/go.sum ./pkg/apis/
COPY pkg/client/go.mod pkg/client/go.sum ./pkg/client/
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /harness-runtime ./examples/harness-agent/runtime

FROM gcr.io/distroless/static:nonroot
COPY --from=build /harness-runtime /harness-runtime
USER nonroot:nonroot
ENTRYPOINT ["/harness-runtime"]
