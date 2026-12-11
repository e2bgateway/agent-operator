FROM golang:1.26 AS build
ARG GOPROXY=https://goproxy.cn,direct
ENV GOPROXY=${GOPROXY}
WORKDIR /src
COPY go.mod go.sum ./
COPY pkg/apis/go.mod pkg/apis/go.sum ./pkg/apis/
COPY pkg/client/go.mod pkg/client/go.sum ./pkg/client/
COPY pkg/sdk/go.mod pkg/sdk/go.sum ./pkg/sdk/
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /agent-operator ./cmd/operator

FROM gcr.io/distroless/static:nonroot
COPY --from=build /agent-operator /agent-operator
USER nonroot:nonroot
ENTRYPOINT ["/agent-operator"]
