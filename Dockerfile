FROM golang:1.25 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /agent-gates ./cmd/agent-gates

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /agent-gates /agent-gates
EXPOSE 8080
ENTRYPOINT ["/agent-gates", "serve", "-addr", ":8080"]
