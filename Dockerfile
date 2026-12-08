FROM golang:1.23-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY main.go .
RUN CGO_ENABLED=0 go build -o /out/redis-demo .

FROM alpine:3.20
COPY --from=build /out/redis-demo /redis-demo
EXPOSE 8080
ENV PORT=8080
ENTRYPOINT ["/redis-demo"]
