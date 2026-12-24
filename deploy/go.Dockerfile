FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY broker/lua/ broker/lua/
COPY cmd/eqworker/ cmd/eqworker/
RUN CGO_ENABLED=0 go build -trimpath -o /eqworker ./cmd/eqworker
FROM scratch
COPY --from=build /eqworker /eqworker
USER 65532:65532
ENTRYPOINT ["/eqworker"]
